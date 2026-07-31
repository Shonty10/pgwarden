# PGWarden

[![CI](https://github.com/Shonty10/pgwarden/actions/workflows/ci.yml/badge.svg)](https://github.com/Shonty10/pgwarden/actions/workflows/ci.yml)

A self-healing PostgreSQL high-availability proxy written in Go. It sits
between clients and a primary/replica Postgres pair, continuously health
checks the primary, and on failure automatically promotes the replica and
reroutes traffic to it — no operator in the loop.

Everything below was verified against a real docker-compose Postgres
cluster and a real built binary, not mocked. `make chaos` runs the same
checks on demand.

## Architecture

```mermaid
flowchart LR
    Client -->|:6432 postgres wire protocol| Proxy

    subgraph pgwarden
        Proxy[TCP Proxy]
        Health[Health Checker]
        Failover[Failover Manager]
        Metrics[/metrics endpoint/]
    end

    Health -->|polls every ~1s| Primary[(Primary)]
    Health -->|Unhealthy event| Failover
    Failover -->|SELECT pg_promote| Replica[(Replica)]
    Failover -->|SetTarget once promoted| Proxy
    Proxy -->|routes to current target| Primary
    Proxy -.->|after failover| Replica
    Primary -.->|streaming replication| Replica

    Metrics -->|scraped by| Prometheus[(Prometheus)]
```

- **Health Checker** (`internal/health`) polls the primary on an interval
  and only flips to unhealthy after a run of consecutive failures, so a
  single blip doesn't trigger a failover.
- **Failover Manager** (`internal/failover`) reacts to an unhealthy
  primary by calling `pg_promote()` on the replica, polling
  `pg_is_in_recovery()` until it confirms, then repointing the proxy.
  There's no automatic fail-back by design — a resurrected old primary is
  an operator decision, not something pgwarden handles for you.
- **TCP Proxy** (`internal/proxy`) is an L4 proxy: it forwards raw bytes
  without parsing the protocol (beyond recognizing the client-speaks-first
  convention and one special Postgres message, see below), so the target
  can be swapped at runtime without dropping the listener.
- **Metrics** (`internal/metrics`) exposes a pull-based Prometheus
  collector at `/metrics`.

## What "zero dropped connections" actually means here

The proxy does two things to keep *new* connection attempts alive across a
failover:

1. A connection that dials a target which never answers (because it just
   died) is retried against whatever the current target is, up to a grace
   period — by the time it gives up, failover has usually already
   repointed it.
2. It buffers the client's first message and only commits to a backend
   once that backend has actually responded, replaying the same bytes at
   the next target if the first one goes silent mid-handshake. This
   specifically fixes the more common race: a connection reaches the
   primary microseconds before it dies, not after.

A live 75-concurrent-client load test with the primary killed mid-run
(`test/chaos`, scenario "load survives failover") lands at **~0.2% failed
connection attempts**, and building this out surfaced two real bugs along
the way — worth stating plainly rather than claiming a flat "zero":

- Postgres never responds to a `CancelRequest` (it just acts on it and
  closes) — pgx issues one on its own fresh connection whenever a query is
  aborted. Waiting for a reply before treating any connection as
  established meant every cancel request blocked for the full dial
  timeout on every retry, producing a connection storm during failover.
  Fixed by recognizing the fixed 16-byte `CancelRequest` wire format and
  handing it off immediately.
- What *can't* be saved: a session that's already authenticated and
  mid-query the instant the primary is killed. Its backend just
  disappeared — no L4 proxy without full protocol-level session replay
  can do anything about that. This is the remaining ~0.2%.

## Known limitations

- **Async replication by default.** The docker-compose cluster and
  failover logic don't require `synchronous_commit`/
  `synchronous_standby_names`, so an unplanned failover can lose the last
  few writes the primary acknowledged but hadn't yet streamed to the
  replica. `test/chaos`'s "data loss window" scenario measures this
  directly instead of assuming it away — true zero-loss would need
  synchronous replication, trading write latency for the guarantee.
- **No automatic fail-back / split-brain is possible.** If a killed
  primary comes back online, it comes back with its own unmodified,
  diverged data directory and is fully writable *directly* — pgwarden
  guarantees it won't route pgwarden's own traffic there again, but does
  nothing to stop someone from connecting to it directly. Reconciling or
  demoting it is a manual operator step.
- **Single replica.** `PGWARDEN_REPLICA_DSNS` accepts a comma-separated
  list, but only the first entry is ever used as the failover target.
- **L4, not L7.** The proxy never parses SQL or query state, so it can't
  replay an in-flight query against a new backend — see above.

## Getting started

Requires Go 1.25+ and Docker (or an OrbStack/Docker-compatible engine).

```bash
make up      # start a primary + streaming replica via docker compose
make build   # build the pgwarden binary
make run     # run it (needs env vars below, or export them first)
make test    # unit tests
make chaos   # bring up a cluster, run pgwarden, run all 4 failure scenarios, tear down
```

### Configuration

All via environment variables; only the DSNs are required.

| Variable | Default | Meaning |
|---|---|---|
| `PGWARDEN_LISTEN_ADDR` | `:6432` | Where clients connect |
| `PGWARDEN_METRICS_ADDR` | `:9090` | `/metrics` listen address |
| `PGWARDEN_PRIMARY_DSN` | *(required)* | `postgres://...` DSN for the primary |
| `PGWARDEN_REPLICA_DSNS` | *(required)* | Comma-separated; only the first is used as failover target |
| `PGWARDEN_HEALTH_INTERVAL` | `1s` | How often to ping the primary |
| `PGWARDEN_HEALTH_TIMEOUT` | `500ms` | Per-ping timeout |
| `PGWARDEN_FAILURE_THRESHOLD` | `3` | Consecutive failures before declaring unhealthy |
| `PGWARDEN_PROMOTE_POLL_INTERVAL` | `200ms` | How often to check if promotion finished |
| `PGWARDEN_PROMOTE_TIMEOUT` | `15s` | Give up on a failover attempt after this long |
| `PGWARDEN_PROXY_DIAL_TIMEOUT` | `750ms` | Per-attempt dial timeout for the proxy's retry loop |

Example, matching the docker-compose ports:

```bash
export PGWARDEN_PRIMARY_DSN="postgres://pgwarden:pgwarden@localhost:5433/pgwarden"
export PGWARDEN_REPLICA_DSNS="postgres://pgwarden:pgwarden@localhost:5434/pgwarden"
make run
```

### Running pgwarden itself in Docker

```bash
docker build -t pgwarden .

# on the same docker-compose network as the cluster, using its service DNS names:
docker run -d --network deploy_default -p 6432:6432 -p 9090:9090 \
  -e PGWARDEN_PRIMARY_DSN="postgres://pgwarden:pgwarden@primary:5432/pgwarden" \
  -e PGWARDEN_REPLICA_DSNS="postgres://pgwarden:pgwarden@replica:5432/pgwarden" \
  pgwarden
```

Multi-stage build onto `distroless/static` — no shell, no package manager,
just the binary. Verified by running the built image against the
docker-compose cluster and confirming `/metrics` and real Postgres traffic
both work through it.

## Chaos testing

`test/chaos` (`make chaos`) is a standalone Go program — not a mocked
test suite — that builds pgwarden, brings up a real docker-compose
cluster, and runs it through four scenarios, each against a fresh
cluster:

1. **Load survives failover** — 75 concurrent clients, primary killed 2s
   into an 8s run.
2. **Transient pause doesn't trigger failover** — `docker pause` (not
   kill) the primary briefly; confirms `failover_count_total` stays 0.
3. **Data loss window under async replication** — measures acknowledged
   writes vs. what's actually present on the promoted node after an
   unplanned failover.
4. **Resurrected primary never receives routed traffic** — kills, lets
   failover complete, brings the old primary back, and confirms both that
   it's directly writable (the split-brain hazard) and that pgwarden's
   own routing never touches it again.

A representative run:

| Scenario | Result |
|---|---|
| Load survives failover | 7/3267 failed (0.21%), all sessions in-flight at the exact kill instant |
| Transient pause | 0 failovers triggered, 0 request failures |
| Data loss window | 0 rows lost in this run (not a guarantee — see limitations) |
| Resurrected primary | Directly writable (confirmed hazard); 0 requests through pgwarden ever misrouted |

## Project layout

```
cmd/pgwarden/       entrypoint, wires everything together
internal/config/     env-based configuration
internal/health/     primary health checking
internal/proxy/      the L4 TCP proxy
internal/failover/   promotion + rerouting on primary failure
internal/metrics/    Prometheus collector
deploy/              docker-compose cluster (primary + streaming replica)
test/chaos/          chaos-testing harness (make chaos)
Dockerfile           multi-stage build for pgwarden itself
.github/workflows/   CI: build, vet, gofmt check, race-detector tests, docker build, chaos harness
```

## License

MIT
