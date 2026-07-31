package main

import (
	"context"
	"log"
	"os/signal"
	"syscall"

	"github.com/Shonty10/pgwarden/internal/config"
	"github.com/Shonty10/pgwarden/internal/health"
	"github.com/Shonty10/pgwarden/internal/proxy"
)

func main() {
	cfg, err := config.Load()
	if err != nil {
		log.Fatalf("config: %v", err)
	}

	primaryAddr, err := config.AddrFromDSN(cfg.PrimaryDSN)
	if err != nil {
		log.Fatalf("primary dsn: %v", err)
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
	go checker.Run(ctx)

	p := proxy.New(cfg.ListenAddr, primaryAddr)
	if err := p.Listen(); err != nil {
		log.Fatalf("proxy listen on %s: %v", cfg.ListenAddr, err)
	}
	log.Printf("pgwarden: routing %s -> %s (health check every %s, fail after %d misses)",
		p.Addr(), primaryAddr, cfg.HealthInterval, cfg.FailureThreshold)

	if err := p.Serve(ctx); err != nil {
		log.Fatalf("proxy serve: %v", err)
	}
	log.Println("pgwarden: shutting down")
}
