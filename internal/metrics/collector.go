// Package metrics exposes pgwarden's internal state as Prometheus metrics.
// Collector is pull-based: it reads live values straight from the proxy,
// failover manager, and health checker on every scrape rather than
// syncing them on a timer, so /metrics is never stale.
package metrics

import (
	"time"

	"github.com/prometheus/client_golang/prometheus"
)

type ConnCounter interface {
	ActiveConns() int
}

type FailoverCounter interface {
	FailoverCount() int64
}

type LatencyReporter interface {
	LastLatency() time.Duration
}

type LagReporter interface {
	LagSeconds() (seconds float64, ok bool)
}

type Collector struct {
	conns     ConnCounter
	failovers FailoverCounter
	latency   LatencyReporter
	lag       LagReporter

	activeConnections  *prometheus.Desc
	failoverCount      *prometheus.Desc
	healthCheckLatency *prometheus.Desc
	replicaLag         *prometheus.Desc
}

func NewCollector(conns ConnCounter, failovers FailoverCounter, latency LatencyReporter, lag LagReporter) *Collector {
	return &Collector{
		conns:     conns,
		failovers: failovers,
		latency:   latency,
		lag:       lag,

		activeConnections: prometheus.NewDesc(
			"pgwarden_active_connections",
			"Number of client connections currently proxied.",
			nil, nil,
		),
		failoverCount: prometheus.NewDesc(
			"pgwarden_failover_count_total",
			"Total number of completed failovers.",
			nil, nil,
		),
		healthCheckLatency: prometheus.NewDesc(
			"pgwarden_health_check_latency_seconds",
			"Duration of the most recent primary health check.",
			nil, nil,
		),
		replicaLag: prometheus.NewDesc(
			"pgwarden_replica_lag_seconds",
			"Streaming replication lag of the standby replica. Absent once the target is no longer a standby (e.g. after promotion).",
			nil, nil,
		),
	}
}

func (c *Collector) Describe(ch chan<- *prometheus.Desc) {
	ch <- c.activeConnections
	ch <- c.failoverCount
	ch <- c.healthCheckLatency
	ch <- c.replicaLag
}

func (c *Collector) Collect(ch chan<- prometheus.Metric) {
	ch <- prometheus.MustNewConstMetric(c.activeConnections, prometheus.GaugeValue, float64(c.conns.ActiveConns()))
	ch <- prometheus.MustNewConstMetric(c.failoverCount, prometheus.CounterValue, float64(c.failovers.FailoverCount()))
	ch <- prometheus.MustNewConstMetric(c.healthCheckLatency, prometheus.GaugeValue, c.latency.LastLatency().Seconds())

	if lag, ok := c.lag.LagSeconds(); ok {
		ch <- prometheus.MustNewConstMetric(c.replicaLag, prometheus.GaugeValue, lag)
	}
}
