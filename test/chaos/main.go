// Command chaos drives pgwarden through a set of failure scenarios against
// a real docker-compose cluster and a real pgwarden binary — no mocks —
// and reports what actually happened. Run with:
//
//	go run ./test/chaos
//
// from the repo root. Requires Docker/OrbStack running.
package main

import (
	"context"
	"fmt"
	"os"
	"os/exec"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
)

const (
	primaryContainer = "deploy-primary-1"

	primaryDSN = "postgres://pgwarden:pgwarden@localhost:5433/pgwarden"
	replicaDSN = "postgres://pgwarden:pgwarden@localhost:5434/pgwarden"
	proxyDSN   = "postgres://pgwarden:pgwarden@localhost:6432/pgwarden"

	metricsURL = "http://localhost:9091/metrics"

	pgwardenBinPath = "/tmp/pgwarden-chaos"
)

type Result struct {
	Name   string
	Passed bool
	Detail string
}

func main() {
	if err := run(); err != nil {
		fmt.Fprintln(os.Stderr, "chaos harness:", err)
		os.Exit(1)
	}
}

func run() error {
	if err := buildPgwarden(); err != nil {
		return fmt.Errorf("build pgwarden: %w", err)
	}

	scenarios := []struct {
		name string
		fn   func() Result
	}{
		{"load survives failover", scenarioLoadSurvivesFailover},
		{"transient pause does not trigger failover", scenarioTransientHiccupNoFailover},
		{"data loss window under async replication", scenarioDataLossWindow},
		{"resurrected primary never receives routed traffic", scenarioResurrectedPrimaryNoSplitBrain},
	}

	var results []Result
	for _, s := range scenarios {
		fmt.Printf("\n=== %s ===\n", s.name)
		if err := reset(); err != nil {
			results = append(results, Result{Name: s.name, Passed: false, Detail: fmt.Sprintf("setup failed: %v", err)})
			teardown()
			continue
		}
		results = append(results, s.fn())
		teardown()
	}

	printReport(results)

	for _, r := range results {
		if !r.Passed {
			return fmt.Errorf("one or more scenarios failed")
		}
	}
	return nil
}

func buildPgwarden() error {
	cmd := exec.Command("go", "build", "-o", pgwardenBinPath, "./cmd/pgwarden")
	cmd.Stdout = os.Stdout
	cmd.Stderr = os.Stderr
	return cmd.Run()
}

var currentPgwarden *exec.Cmd

// reset brings up a fresh docker-compose cluster and a fresh pgwarden
// process, and blocks until both are actually serving traffic. Each
// scenario gets a clean slate so one scenario's aftermath (a promoted
// replica, a resurrected primary, extra rows) can't bleed into the next.
func reset() error {
	stopPgwarden()

	compose("down", "-v") // best effort; nothing to tear down on the first run

	if err := composeUp(); err != nil {
		return fmt.Errorf("docker compose up: %w", err)
	}
	if err := waitForConnectable(primaryDSN, 20*time.Second); err != nil {
		return fmt.Errorf("primary never came up: %w", err)
	}
	if err := waitForConnectable(replicaDSN, 20*time.Second); err != nil {
		return fmt.Errorf("replica never came up: %w", err)
	}

	if err := startPgwarden(); err != nil {
		return fmt.Errorf("start pgwarden: %w", err)
	}
	if err := waitForConnectable(proxyDSN, 10*time.Second); err != nil {
		return fmt.Errorf("pgwarden proxy never came up: %w", err)
	}
	return nil
}

func teardown() {
	stopPgwarden()
	composeDown()
}

func startPgwarden() error {
	cmd := exec.Command(pgwardenBinPath)
	cmd.Env = append(os.Environ(),
		"PGWARDEN_LISTEN_ADDR=:6432",
		"PGWARDEN_METRICS_ADDR=:9091",
		"PGWARDEN_PRIMARY_DSN="+primaryDSN,
		"PGWARDEN_REPLICA_DSNS="+replicaDSN,
		"PGWARDEN_HEALTH_INTERVAL=300ms",
		"PGWARDEN_HEALTH_TIMEOUT=500ms",
		"PGWARDEN_FAILURE_THRESHOLD=3",
		"PGWARDEN_PROMOTE_POLL_INTERVAL=100ms",
		"PGWARDEN_PROMOTE_TIMEOUT=15s",
	)
	logFile, err := os.Create("/tmp/pgwarden-chaos.log")
	if err != nil {
		return err
	}
	cmd.Stdout = logFile
	cmd.Stderr = logFile
	if err := cmd.Start(); err != nil {
		return err
	}
	currentPgwarden = cmd
	return nil
}

func stopPgwarden() {
	if currentPgwarden == nil {
		return
	}
	currentPgwarden.Process.Kill()
	currentPgwarden.Wait()
	currentPgwarden = nil
}

func waitForConnectable(dsn string, timeout time.Duration) error {
	deadline := time.Now().Add(timeout)
	var lastErr error
	for time.Now().Before(deadline) {
		ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
		pool, err := pgxpool.New(ctx, dsn)
		if err == nil {
			err = pool.Ping(ctx)
			pool.Close()
		}
		cancel()
		if err == nil {
			return nil
		}
		lastErr = err
		time.Sleep(200 * time.Millisecond)
	}
	return fmt.Errorf("still unreachable after %s: %w", timeout, lastErr)
}
