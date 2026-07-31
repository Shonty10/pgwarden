package main

import (
	"context"
	"fmt"
	"sync"
	"sync/atomic"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
)

type LoadResult struct {
	Attempted int64
	Succeeded int64
	Failed    int64
	Errors    []string // distinct error messages seen, with counts
}

// runLoad opens `clients` concurrent loops against dsn, each repeatedly
// connecting, running a trivial query, and disconnecting, until duration
// elapses. It's deliberately dumb — connect, query, close, repeat — so it
// stresses exactly the connection-churn pattern a failover has to survive,
// the same way a pool of short-lived application connections would.
func runLoad(dsn string, clients int, duration time.Duration) LoadResult {
	var attempted, succeeded, failed int64
	var mu sync.Mutex
	errSeen := map[string]int{}

	var wg sync.WaitGroup
	stop := time.Now().Add(duration)

	for i := 0; i < clients; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for time.Now().Before(stop) {
				atomic.AddInt64(&attempted, 1)

				ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
				pool, err := pgxpool.New(ctx, dsn)
				if err == nil {
					var one int
					err = pool.QueryRow(ctx, "SELECT 1").Scan(&one)
					pool.Close()
				}
				cancel()

				if err != nil {
					atomic.AddInt64(&failed, 1)
					mu.Lock()
					errSeen[err.Error()]++
					mu.Unlock()
					continue
				}
				atomic.AddInt64(&succeeded, 1)
			}
		}()
	}
	wg.Wait()

	mu.Lock()
	defer mu.Unlock()
	var errs []string
	for msg, n := range errSeen {
		errs = append(errs, fmt.Sprintf("%dx %s", n, msg))
	}
	return LoadResult{Attempted: attempted, Succeeded: succeeded, Failed: failed, Errors: errs}
}
