// Package failover reacts to a primary going unhealthy by promoting a
// replica to standalone primary and swapping the proxy's routing target
// to it. It does not attempt automatic fail-back: once a replica has been
// promoted, the old primary rejoining the cluster is an operator decision,
// not something this package handles.
package failover

import (
	"context"
	"fmt"
	"log"
	"sync/atomic"
	"time"

	"github.com/Shonty10/pgwarden/internal/health"
)

// Promoter issues the promotion command against a specific replica and
// reports whether it has finished leaving recovery mode.
type Promoter interface {
	Promote(ctx context.Context) error
	IsPrimary(ctx context.Context) (bool, error)
}

// Router is the subset of the proxy's API the manager needs to redirect
// new connections once a replica has been promoted.
type Router interface {
	SetTarget(addr string)
}

type State int32

const (
	Idle State = iota
	Promoting
	Promoted
)

func (s State) String() string {
	switch s {
	case Promoting:
		return "promoting"
	case Promoted:
		return "promoted"
	default:
		return "idle"
	}
}

type Manager struct {
	promoter       Promoter
	router         Router
	replicaAddr    string
	pollInterval   time.Duration
	promoteTimeout time.Duration

	state     atomic.Int32
	failovers atomic.Int64
}

func New(promoter Promoter, router Router, replicaAddr string, pollInterval, promoteTimeout time.Duration) *Manager {
	return &Manager{
		promoter:       promoter,
		router:         router,
		replicaAddr:    replicaAddr,
		pollInterval:   pollInterval,
		promoteTimeout: promoteTimeout,
	}
}

func (m *Manager) State() State         { return State(m.state.Load()) }
func (m *Manager) FailoverCount() int64 { return m.failovers.Load() }

// HandleEvent triggers a failover on an Unhealthy transition. It is a
// no-op if a failover is already in progress or has already completed,
// so it's safe to call from every health event without extra guarding.
func (m *Manager) HandleEvent(ctx context.Context, ev health.Event) {
	if ev.State != health.Unhealthy {
		return
	}
	if !m.state.CompareAndSwap(int32(Idle), int32(Promoting)) {
		return
	}
	go m.runFailover(ctx)
}

func (m *Manager) runFailover(ctx context.Context) {
	ctx, cancel := context.WithTimeout(ctx, m.promoteTimeout)
	defer cancel()
	start := time.Now()

	if err := m.retryPromote(ctx); err != nil {
		log.Printf("failover: could not promote %s: %v", m.replicaAddr, err)
		m.state.Store(int32(Idle))
		return
	}

	if err := m.waitUntilPrimary(ctx); err != nil {
		log.Printf("failover: %s did not become primary in time: %v", m.replicaAddr, err)
		m.state.Store(int32(Idle))
		return
	}

	m.router.SetTarget(m.replicaAddr)
	n := m.failovers.Add(1)
	m.state.Store(int32(Promoted))
	log.Printf("failover: promoted %s to primary in %s (failover #%d)", m.replicaAddr, time.Since(start), n)
}

func (m *Manager) retryPromote(ctx context.Context) error {
	var lastErr error
	for {
		err := m.promoter.Promote(ctx)
		if err == nil {
			return nil
		}
		lastErr = err
		select {
		case <-ctx.Done():
			return fmt.Errorf("timed out issuing promote: %w", lastErr)
		case <-time.After(m.pollInterval):
		}
	}
}

func (m *Manager) waitUntilPrimary(ctx context.Context) error {
	ticker := time.NewTicker(m.pollInterval)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-ticker.C:
			if ok, err := m.promoter.IsPrimary(ctx); err == nil && ok {
				return nil
			}
		}
	}
}
