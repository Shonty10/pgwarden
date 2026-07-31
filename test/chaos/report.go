package main

import (
	"fmt"
	"io"
	"net/http"
	"regexp"
	"strconv"
	"time"
)

var failoverCountRe = regexp.MustCompile(`(?m)^pgwarden_failover_count_total (\d+)`)

func failoverCount() (int, error) {
	resp, err := http.Get(metricsURL)
	if err != nil {
		return 0, err
	}
	defer resp.Body.Close()
	body, err := io.ReadAll(resp.Body)
	if err != nil {
		return 0, err
	}
	m := failoverCountRe.FindSubmatch(body)
	if m == nil {
		return 0, fmt.Errorf("pgwarden_failover_count_total not found in /metrics output")
	}
	return strconv.Atoi(string(m[1]))
}

// waitForFailover polls /metrics until pgwarden reports at least one
// completed failover or timeout elapses.
func waitForFailover(timeout time.Duration) bool {
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		if n, err := failoverCount(); err == nil && n >= 1 {
			return true
		}
		time.Sleep(100 * time.Millisecond)
	}
	return false
}

func printReport(results []Result) {
	fmt.Println("\n=== chaos harness report ===")
	failures := 0
	for _, r := range results {
		status := "PASS"
		if !r.Passed {
			status = "FAIL"
			failures++
		}
		fmt.Printf("[%s] %s\n      %s\n", status, r.Name, r.Detail)
	}
	fmt.Printf("\n%d/%d scenarios passed\n", len(results)-failures, len(results))
}
