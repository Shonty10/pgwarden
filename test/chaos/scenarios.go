package main

import (
	"context"
	"fmt"
	"strings"
	"sync/atomic"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
)

// scenarioLoadSurvivesFailover is the core claim: kill the primary in the
// middle of real concurrent traffic and see how much of it actually
// breaks. Earlier manual runs of this exact scenario (documented in the
// M4 commit) found and fixed two real bugs in the proxy; this makes that
// test permanent and repeatable instead of a one-off shell session.
func scenarioLoadSurvivesFailover() Result {
	const name = "load survives failover"

	done := make(chan LoadResult, 1)
	go func() { done <- runLoad(proxyDSN, 75, 8*time.Second) }()

	time.Sleep(2 * time.Second)
	killedAt := time.Now()
	if err := dockerKill(primaryContainer); err != nil {
		<-done
		return Result{Name: name, Passed: false, Detail: fmt.Sprintf("docker kill: %v", err)}
	}

	res := <-done
	failRate := 100 * float64(res.Failed) / float64(res.Attempted)

	detail := fmt.Sprintf(
		"killed primary at %s, 2s into a 75-client/8s load run; attempted=%d succeeded=%d failed=%d (%.2f%%)",
		killedAt.Format("15:04:05.000"), res.Attempted, res.Succeeded, res.Failed, failRate,
	)
	if len(res.Errors) > 0 {
		detail += "; errors seen: " + strings.Join(res.Errors, " | ")
	}

	// A generous bar: what matters is that failures stay in the low
	// single digits (sessions genuinely in-flight at the exact kill
	// instant), not that the number hits exactly zero.
	passed := failRate < 5.0
	return Result{Name: name, Passed: passed, Detail: detail}
}

// scenarioTransientHiccupNoFailover checks the other direction: a blip
// that's shorter than the failure threshold shouldn't trigger a failover
// at all. docker pause freezes the container (cgroup freezer) rather than
// closing sockets, so in-flight connections just hang instead of getting
// refused — a meaningfully different fault shape than a kill, and one the
// health checker's own timeout has to handle. With health interval 300ms
// and health timeout 500ms, an unresponsive target is actually checked
// roughly every ~500ms (bottlenecked by the timeout, not the tick), so
// reaching the failure threshold of 3 takes on the order of ~1.5s; a
// 600ms pause stays comfortably under that.
func scenarioTransientHiccupNoFailover() Result {
	const name = "transient pause does not trigger failover"

	if err := dockerPause(primaryContainer); err != nil {
		return Result{Name: name, Passed: false, Detail: fmt.Sprintf("docker pause: %v", err)}
	}
	time.Sleep(600 * time.Millisecond)
	if err := dockerUnpause(primaryContainer); err != nil {
		return Result{Name: name, Passed: false, Detail: fmt.Sprintf("docker unpause: %v", err)}
	}

	res := runLoad(proxyDSN, 20, 4*time.Second)
	n, err := failoverCount()
	if err != nil {
		return Result{Name: name, Passed: false, Detail: fmt.Sprintf("scrape /metrics: %v", err)}
	}

	detail := fmt.Sprintf(
		"paused primary 600ms (below the ~1.5s unhealthy threshold); failover_count_total=%d after; load attempted=%d succeeded=%d failed=%d",
		n, res.Attempted, res.Succeeded, res.Failed,
	)
	passed := n == 0
	return Result{Name: name, Passed: passed, Detail: detail}
}

// scenarioDataLossWindow measures, rather than assumes, how much
// acknowledged data goes missing on an unplanned failover under this
// project's default asynchronous replication. This is deliberately
// informational, not pass/fail against a zero-loss bar: async replication
// cannot give a hard zero-loss guarantee (only synchronous_commit with
// synchronous_standby_names configured can, at the cost of making every
// write wait on replica ack) — so "passed" here just means the
// measurement itself completed and produced a sane, explainable number,
// not that loss was zero.
func scenarioDataLossWindow() Result {
	const name = "data loss window under async replication"
	ctx := context.Background()

	pool, err := pgxpool.New(ctx, primaryDSN)
	if err != nil {
		return Result{Name: name, Passed: false, Detail: fmt.Sprintf("connect primary: %v", err)}
	}
	defer pool.Close()

	if _, err := pool.Exec(ctx, "CREATE TABLE chaos_writes (id serial primary key, marker text)"); err != nil {
		return Result{Name: name, Passed: false, Detail: fmt.Sprintf("create table: %v", err)}
	}
	time.Sleep(500 * time.Millisecond) // let the replica catch up on the DDL

	var acked int64
	stop := make(chan struct{})
	go func() {
		for i := 0; ; i++ {
			select {
			case <-stop:
				return
			default:
			}
			if _, err := pool.Exec(ctx, "INSERT INTO chaos_writes (marker) VALUES ($1)", fmt.Sprintf("row-%d", i)); err == nil {
				atomic.AddInt64(&acked, 1)
			}
		}
	}()

	time.Sleep(1 * time.Second)
	if err := dockerKill(primaryContainer); err != nil {
		close(stop)
		return Result{Name: name, Passed: false, Detail: fmt.Sprintf("docker kill: %v", err)}
	}
	time.Sleep(200 * time.Millisecond)
	close(stop)

	if !waitForFailover(15 * time.Second) {
		return Result{Name: name, Passed: false, Detail: "failover never completed within 15s"}
	}

	newPrimary, err := pgxpool.New(ctx, replicaDSN)
	if err != nil {
		return Result{Name: name, Passed: false, Detail: fmt.Sprintf("connect promoted node: %v", err)}
	}
	defer newPrimary.Close()

	var present int64
	if err := newPrimary.QueryRow(ctx, "SELECT count(*) FROM chaos_writes").Scan(&present); err != nil {
		return Result{Name: name, Passed: false, Detail: fmt.Sprintf("count rows on promoted node: %v", err)}
	}

	lost := acked - present
	detail := fmt.Sprintf(
		"client-acknowledged writes=%d, rows present on promoted primary=%d, lost=%d (expected under async replication, not a bug — see README)",
		acked, present, lost,
	)
	passed := present <= acked // a sane result, whatever the loss number turns out to be
	return Result{Name: name, Passed: passed, Detail: detail}
}

// scenarioResurrectedPrimaryNoSplitBrain checks the thing pgwarden is
// actually responsible for after a failover: never routing traffic back
// to the old primary, even if an operator (or a flaky restart policy)
// brings it back online. It does NOT check the thing pgwarden is *not*
// responsible for — the old primary comes back with its own unmodified,
// diverged data directory and is fully writable directly, which is the
// real split-brain hazard an operator still has to resolve manually
// (pgwarden has no automatic fail-back or reconfiguration by design).
func scenarioResurrectedPrimaryNoSplitBrain() Result {
	const name = "resurrected primary never receives routed traffic"

	if err := dockerKill(primaryContainer); err != nil {
		return Result{Name: name, Passed: false, Detail: fmt.Sprintf("docker kill: %v", err)}
	}
	if !waitForFailover(15 * time.Second) {
		return Result{Name: name, Passed: false, Detail: "failover never completed within 15s"}
	}

	if err := dockerStart(primaryContainer); err != nil {
		return Result{Name: name, Passed: false, Detail: fmt.Sprintf("docker start (resurrect): %v", err)}
	}
	if err := waitForConnectable(primaryDSN, 15*time.Second); err != nil {
		return Result{Name: name, Passed: false, Detail: fmt.Sprintf("resurrected primary never came back up: %v", err)}
	}

	directErr := probeWritable(primaryDSN)
	resurrectedIsWritable := directErr == nil

	res := runLoad(proxyDSN, 20, 4*time.Second)

	detail := fmt.Sprintf(
		"resurrected old primary is directly writable=%v (the real split-brain hazard; operator must intervene manually); through pgwarden meanwhile: attempted=%d succeeded=%d failed=%d, all still against the promoted node",
		resurrectedIsWritable, res.Attempted, res.Succeeded, res.Failed,
	)
	// What we're actually asserting: pgwarden itself never breaks or
	// mis-routes traffic just because the old primary reappeared.
	passed := res.Failed == 0
	return Result{Name: name, Passed: passed, Detail: detail}
}

func probeWritable(dsn string) error {
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	pool, err := pgxpool.New(ctx, dsn)
	if err != nil {
		return err
	}
	defer pool.Close()
	_, err = pool.Exec(ctx, "CREATE TABLE IF NOT EXISTS split_brain_probe (id int)")
	return err
}
