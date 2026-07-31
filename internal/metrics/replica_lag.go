package metrics

import (
	"context"
	"math"
	"sync/atomic"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
)

// ReplicaLagPoller periodically measures streaming replication lag on a
// replica. pg_last_xact_replay_timestamp() returns NULL once the target is
// no longer a standby (e.g. after it's promoted during failover), which
// LagSeconds surfaces as ok=false rather than a fabricated value.
type ReplicaLagPoller struct {
	pool     *pgxpool.Pool
	interval time.Duration
	bits     atomic.Uint64 // math.Float64bits of the last known lag in seconds, or NaN
}

func NewReplicaLagPoller(pool *pgxpool.Pool, interval time.Duration) *ReplicaLagPoller {
	p := &ReplicaLagPoller{pool: pool, interval: interval}
	p.bits.Store(math.Float64bits(math.NaN()))
	return p
}

func (p *ReplicaLagPoller) Run(ctx context.Context) {
	ticker := time.NewTicker(p.interval)
	defer ticker.Stop()

	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			p.poll(ctx)
		}
	}
}

// lagQuery reports 0 whenever the replica has replayed everything it has
// received, and only falls back to timestamp-based estimation when there's
// WAL sitting unreplayed. A plain
// extract(epoch FROM now() - pg_last_xact_replay_timestamp()) grows
// unboundedly on an idle primary — it measures time since the last real
// transaction, not actual replication delay — which would misreport a
// perfectly caught-up replica as falling further behind by the second.
//
// The NOT pg_is_in_recovery() branch has to come first and be explicit:
// pg_last_wal_receive_lsn()/pg_last_wal_replay_lsn() were expected to go
// NULL once a replica is promoted, but empirically (PG16) they keep
// returning their last pre-promotion value instead, which would otherwise
// make an ex-replica that's now primary read as "lag 0" forever.
const lagQuery = `
	SELECT CASE
		WHEN NOT pg_is_in_recovery() THEN NULL
		WHEN pg_last_wal_receive_lsn() = pg_last_wal_replay_lsn() THEN 0
		ELSE extract(epoch FROM clock_timestamp() - pg_last_xact_replay_timestamp())
	END
`

func (p *ReplicaLagPoller) poll(ctx context.Context) {
	var lagSeconds *float64
	err := p.pool.QueryRow(ctx, lagQuery).Scan(&lagSeconds)
	if err != nil || lagSeconds == nil {
		p.bits.Store(math.Float64bits(math.NaN()))
		return
	}
	p.bits.Store(math.Float64bits(*lagSeconds))
}

// LagSeconds returns the most recently measured lag. ok is false if the
// target isn't currently a standby or no successful measurement has been
// taken yet.
func (p *ReplicaLagPoller) LagSeconds() (seconds float64, ok bool) {
	v := math.Float64frombits(p.bits.Load())
	if math.IsNaN(v) {
		return 0, false
	}
	return v, true
}
