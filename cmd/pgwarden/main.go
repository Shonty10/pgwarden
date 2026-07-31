package main

import (
	"context"
	"log"
	"os/signal"
	"syscall"

	"github.com/Shonty10/pgwarden/internal/config"
	"github.com/Shonty10/pgwarden/internal/failover"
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
	// MVP: a single replica is the failover target.
	replicaAddr, err := config.AddrFromDSN(cfg.ReplicaDSNs[0])
	if err != nil {
		log.Fatalf("replica dsn: %v", err)
	}

	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()

	pinger, err := health.NewPgPinger(ctx, cfg.PrimaryDSN)
	if err != nil {
		log.Fatalf("connect to primary: %v", err)
	}
	defer pinger.Close()

	promoter, err := failover.NewPgPromoter(ctx, cfg.ReplicaDSNs[0])
	if err != nil {
		log.Fatalf("connect to replica: %v", err)
	}
	defer promoter.Close()

	p := proxy.New(cfg.ListenAddr, primaryAddr,
		proxy.WithConnectGrace(cfg.PromoteTimeout),
		proxy.WithDialTimeout(cfg.ProxyDialTimeout),
	)
	if err := p.Listen(); err != nil {
		log.Fatalf("proxy listen on %s: %v", cfg.ListenAddr, err)
	}

	manager := failover.New(promoter, p, replicaAddr, cfg.PromotePollInterval, cfg.PromoteTimeout)
	checker := health.New(pinger, cfg.HealthInterval, cfg.HealthTimeout, cfg.FailureThreshold)

	go func() {
		for ev := range checker.Events() {
			if ev.Err != nil {
				log.Printf("primary state -> %s (%v)", ev.State, ev.Err)
			} else {
				log.Printf("primary state -> %s", ev.State)
			}
			manager.HandleEvent(ctx, ev)
		}
	}()
	go checker.Run(ctx)

	log.Printf("pgwarden: routing %s -> %s (health check every %s, fail after %d misses, replica %s on standby)",
		p.Addr(), primaryAddr, cfg.HealthInterval, cfg.FailureThreshold, replicaAddr)

	if err := p.Serve(ctx); err != nil {
		log.Fatalf("proxy serve: %v", err)
	}
	log.Println("pgwarden: shutting down")
}
