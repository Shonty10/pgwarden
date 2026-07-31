package metrics

import (
	"strings"
	"testing"
	"time"

	"github.com/prometheus/client_golang/prometheus/testutil"
)

type fakeConns struct{ n int }

func (f fakeConns) ActiveConns() int { return f.n }

type fakeFailovers struct{ n int64 }

func (f fakeFailovers) FailoverCount() int64 { return f.n }

type fakeLatency struct{ d time.Duration }

func (f fakeLatency) LastLatency() time.Duration { return f.d }

type fakeLag struct {
	seconds float64
	ok      bool
}

func (f fakeLag) LagSeconds() (float64, bool) { return f.seconds, f.ok }

func TestCollectorExposesAllMetrics(t *testing.T) {
	c := NewCollector(
		fakeConns{n: 5},
		fakeFailovers{n: 2},
		fakeLatency{d: 15 * time.Millisecond},
		fakeLag{seconds: 0.25, ok: true},
	)

	expected := `
# HELP pgwarden_active_connections Number of client connections currently proxied.
# TYPE pgwarden_active_connections gauge
pgwarden_active_connections 5
# HELP pgwarden_failover_count_total Total number of completed failovers.
# TYPE pgwarden_failover_count_total counter
pgwarden_failover_count_total 2
# HELP pgwarden_health_check_latency_seconds Duration of the most recent primary health check.
# TYPE pgwarden_health_check_latency_seconds gauge
pgwarden_health_check_latency_seconds 0.015
# HELP pgwarden_replica_lag_seconds Streaming replication lag of the standby replica. Absent once the target is no longer a standby (e.g. after promotion).
# TYPE pgwarden_replica_lag_seconds gauge
pgwarden_replica_lag_seconds 0.25
`
	if err := testutil.CollectAndCompare(c, strings.NewReader(expected)); err != nil {
		t.Fatal(err)
	}
}

func TestReplicaLagIsOmittedWhenNotAStandby(t *testing.T) {
	c := NewCollector(
		fakeConns{n: 0},
		fakeFailovers{n: 1},
		fakeLatency{d: time.Millisecond},
		fakeLag{ok: false},
	)

	if n := testutil.CollectAndCount(c); n != 3 {
		t.Fatalf("expected 3 metric samples when replica lag is unavailable, got %d", n)
	}
}
