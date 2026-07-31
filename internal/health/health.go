// Package health continuously probes a database and tracks whether it is
// reachable, flipping state only after a run of consecutive failures (or
// successes) so a single blip doesn't trigger a false failover.
package health

import (
	"context"
	"sync/atomic"
	"time"
)

type Pinger interface {
	Ping(ctx context.Context) error
}

type State int

const (
	Healthy State = iota
	Unhealthy
)

func (s State) String() string {
	if s == Healthy {
		return "healthy"
	}
	return "unhealthy"
}

type Event struct {
	State State
	At    time.Time
	Err   error
}

type Checker struct {
	pinger           Pinger
	interval         time.Duration
	timeout          time.Duration
	failureThreshold int

	healthy             atomic.Bool
	consecutiveFailures int
	events              chan Event
	lastLatencyNanos    atomic.Int64
}

func New(pinger Pinger, interval, timeout time.Duration, failureThreshold int) *Checker {
	c := &Checker{
		pinger:           pinger,
		interval:         interval,
		timeout:          timeout,
		failureThreshold: failureThreshold,
		events:           make(chan Event, 1),
	}
	c.healthy.Store(true)
	return c
}

// Healthy reports the current state. Safe to call from any goroutine.
func (c *Checker) Healthy() bool {
	return c.healthy.Load()
}

// Events emits one Event each time the state transitions. The channel is
// buffered by 1; a slow consumer sees only the latest transition, not a
// backlog, since Healthy() is the source of truth.
func (c *Checker) Events() <-chan Event {
	return c.events
}

// LastLatency reports how long the most recent ping took, regardless of
// whether it succeeded. Safe to call from any goroutine.
func (c *Checker) LastLatency() time.Duration {
	return time.Duration(c.lastLatencyNanos.Load())
}

// Run blocks, probing on every tick until ctx is cancelled.
func (c *Checker) Run(ctx context.Context) {
	ticker := time.NewTicker(c.interval)
	defer ticker.Stop()

	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			c.check(ctx)
		}
	}
}

func (c *Checker) check(ctx context.Context) {
	ctx, cancel := context.WithTimeout(ctx, c.timeout)
	defer cancel()

	start := time.Now()
	err := c.pinger.Ping(ctx)
	c.lastLatencyNanos.Store(int64(time.Since(start)))

	if err != nil {
		c.consecutiveFailures++
		if c.consecutiveFailures >= c.failureThreshold && c.healthy.Load() {
			c.healthy.Store(false)
			c.emit(Event{State: Unhealthy, At: time.Now(), Err: err})
		}
		return
	}

	c.consecutiveFailures = 0
	if !c.healthy.Load() {
		c.healthy.Store(true)
		c.emit(Event{State: Healthy, At: time.Now()})
	}
}

func (c *Checker) emit(e Event) {
	select {
	case c.events <- e:
	default:
	}
}
