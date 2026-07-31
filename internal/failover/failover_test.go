package failover

import (
	"context"
	"errors"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/Shonty10/pgwarden/internal/health"
)

type fakePromoter struct {
	promoteCalls        atomic.Int32
	promoteErr          error
	becomesPrimaryAfter int32 // IsPrimary returns true once this many IsPrimary calls have happened
	isPrimaryCalls      atomic.Int32
}

func (f *fakePromoter) Promote(ctx context.Context) error {
	f.promoteCalls.Add(1)
	return f.promoteErr
}

func (f *fakePromoter) IsPrimary(ctx context.Context) (bool, error) {
	n := f.isPrimaryCalls.Add(1)
	return n >= f.becomesPrimaryAfter, nil
}

type fakeRouter struct {
	mu   sync.Mutex
	addr string
}

func (r *fakeRouter) SetTarget(addr string) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.addr = addr
}

func (r *fakeRouter) Target() string {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.addr
}

func waitFor(t *testing.T, timeout time.Duration, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		if cond() {
			return
		}
		time.Sleep(5 * time.Millisecond)
	}
	t.Fatal("condition not met before timeout")
}

func TestUnhealthyEventTriggersPromotionAndReroute(t *testing.T) {
	promoter := &fakePromoter{becomesPrimaryAfter: 2}
	router := &fakeRouter{}
	m := New(promoter, router, "replica:5432", 10*time.Millisecond, time.Second)

	m.HandleEvent(context.Background(), health.Event{State: health.Unhealthy})

	waitFor(t, time.Second, func() bool { return m.State() == Promoted })

	if router.Target() != "replica:5432" {
		t.Fatalf("router target = %q, want %q", router.Target(), "replica:5432")
	}
	if m.FailoverCount() != 1 {
		t.Fatalf("FailoverCount() = %d, want 1", m.FailoverCount())
	}
}

func TestHealthyEventIsIgnored(t *testing.T) {
	promoter := &fakePromoter{becomesPrimaryAfter: 1}
	router := &fakeRouter{}
	m := New(promoter, router, "replica:5432", 10*time.Millisecond, time.Second)

	m.HandleEvent(context.Background(), health.Event{State: health.Healthy})

	time.Sleep(50 * time.Millisecond)
	if m.State() != Idle {
		t.Fatalf("state = %v, want Idle", m.State())
	}
	if promoter.promoteCalls.Load() != 0 {
		t.Fatalf("Promote called %d times, want 0", promoter.promoteCalls.Load())
	}
}

func TestConcurrentUnhealthyEventsOnlyPromoteOnce(t *testing.T) {
	promoter := &fakePromoter{becomesPrimaryAfter: 3}
	router := &fakeRouter{}
	m := New(promoter, router, "replica:5432", 10*time.Millisecond, time.Second)

	for i := 0; i < 5; i++ {
		m.HandleEvent(context.Background(), health.Event{State: health.Unhealthy})
	}

	waitFor(t, time.Second, func() bool { return m.State() == Promoted })

	if calls := promoter.promoteCalls.Load(); calls != 1 {
		t.Fatalf("Promote called %d times, want exactly 1", calls)
	}
	if m.FailoverCount() != 1 {
		t.Fatalf("FailoverCount() = %d, want 1", m.FailoverCount())
	}
}

func TestGivesUpAndResetsToIdleIfPromotionNeverConfirms(t *testing.T) {
	promoter := &fakePromoter{becomesPrimaryAfter: 1_000_000} // never, within the test timeout
	router := &fakeRouter{}
	m := New(promoter, router, "replica:5432", 5*time.Millisecond, 50*time.Millisecond)

	m.HandleEvent(context.Background(), health.Event{State: health.Unhealthy})

	waitFor(t, time.Second, func() bool { return m.State() == Idle })

	if router.Target() != "" {
		t.Fatalf("router target = %q, want unset", router.Target())
	}
	if m.FailoverCount() != 0 {
		t.Fatalf("FailoverCount() = %d, want 0", m.FailoverCount())
	}
}

func TestRetriesPromoteOnError(t *testing.T) {
	promoter := &fakePromoter{promoteErr: errors.New("connection refused"), becomesPrimaryAfter: 1}
	router := &fakeRouter{}
	m := New(promoter, router, "replica:5432", 5*time.Millisecond, 40*time.Millisecond)

	m.HandleEvent(context.Background(), health.Event{State: health.Unhealthy})

	waitFor(t, time.Second, func() bool { return m.State() == Idle })

	if promoter.promoteCalls.Load() < 2 {
		t.Fatalf("expected Promote to be retried, only called %d times", promoter.promoteCalls.Load())
	}
}
