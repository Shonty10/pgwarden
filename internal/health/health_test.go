package health

import (
	"context"
	"errors"
	"testing"
	"time"
)

type fakePinger struct {
	fail bool
}

func (f *fakePinger) Ping(ctx context.Context) error {
	if f.fail {
		return errors.New("connection refused")
	}
	return nil
}

func newTestChecker(p Pinger, failureThreshold int) *Checker {
	return New(p, time.Second, time.Second, failureThreshold)
}

func TestStaysHealthyWhilePingsSucceed(t *testing.T) {
	p := &fakePinger{}
	c := newTestChecker(p, 3)

	for i := 0; i < 5; i++ {
		c.check(context.Background())
	}

	if !c.Healthy() {
		t.Fatal("expected checker to remain healthy")
	}
}

func TestStaysHealthyBelowFailureThreshold(t *testing.T) {
	p := &fakePinger{fail: true}
	c := newTestChecker(p, 3)

	c.check(context.Background())
	c.check(context.Background())

	if !c.Healthy() {
		t.Fatal("expected checker to still be healthy below the failure threshold")
	}
}

func TestFlipsUnhealthyAtFailureThreshold(t *testing.T) {
	p := &fakePinger{fail: true}
	c := newTestChecker(p, 3)

	c.check(context.Background())
	c.check(context.Background())
	c.check(context.Background())

	if c.Healthy() {
		t.Fatal("expected checker to be unhealthy after reaching the failure threshold")
	}

	select {
	case ev := <-c.Events():
		if ev.State != Unhealthy {
			t.Fatalf("expected Unhealthy event, got %v", ev.State)
		}
	default:
		t.Fatal("expected an event to be emitted on transition to unhealthy")
	}
}

func TestSingleSuccessResetsFailureCount(t *testing.T) {
	p := &fakePinger{fail: true}
	c := newTestChecker(p, 3)

	c.check(context.Background())
	c.check(context.Background())
	p.fail = false
	c.check(context.Background())

	p.fail = true
	c.check(context.Background())
	c.check(context.Background())

	if !c.Healthy() {
		t.Fatal("expected checker to remain healthy: the intervening success should reset the failure count")
	}
}

func TestRecoversToHealthyAfterSuccess(t *testing.T) {
	p := &fakePinger{fail: true}
	c := newTestChecker(p, 2)

	c.check(context.Background())
	c.check(context.Background())
	if c.Healthy() {
		t.Fatal("expected checker to be unhealthy")
	}
	<-c.Events()

	p.fail = false
	c.check(context.Background())

	if !c.Healthy() {
		t.Fatal("expected checker to recover to healthy after a successful ping")
	}

	select {
	case ev := <-c.Events():
		if ev.State != Healthy {
			t.Fatalf("expected Healthy event, got %v", ev.State)
		}
	default:
		t.Fatal("expected an event to be emitted on transition back to healthy")
	}
}
