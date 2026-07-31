package main

import (
	"context"
	"log"
	"os/signal"
	"syscall"

	"github.com/Shonty10/pgwarden/internal/config"
	"github.com/Shonty10/pgwarden/internal/health"
)

func main() {
	cfg, err := config.Load()
	if err != nil {
		log.Fatalf("config: %v", err)
	}

	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()

	pinger, err := health.NewPgPinger(ctx, cfg.PrimaryDSN)
	if err != nil {
		log.Fatalf("connect to primary: %v", err)
	}
	defer pinger.Close()

	checker := health.New(pinger, cfg.HealthInterval, cfg.HealthTimeout, cfg.FailureThreshold)

	go func() {
		for ev := range checker.Events() {
			if ev.Err != nil {
				log.Printf("primary state -> %s (%v)", ev.State, ev.Err)
			} else {
				log.Printf("primary state -> %s", ev.State)
			}
		}
	}()

	log.Printf("pgwarden: watching primary every %s (fail after %d misses)", cfg.HealthInterval, cfg.FailureThreshold)
	checker.Run(ctx)
	log.Println("pgwarden: shutting down")
}
