# PGWarden

Self-healing PostgreSQL high-availability proxy written in Go. Detects primary
node failure via continuous health checks, promotes a replica automatically,
and transparently reroutes client traffic with graceful connection draining.

## Status

Work in progress — see task list for current milestone.

## Architecture

(diagram + write-up coming in later milestone)

## Development

```bash
make up      # start primary + replica Postgres via docker compose
make build   # build the pgwarden binary
make run     # run pgwarden
make test    # run unit tests
```
