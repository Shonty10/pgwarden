package main

import (
	"context"
	"log"
	"net/http"
	"os/signal"
	"syscall"

	"github.com/Shonty10/pgwarden/internal/config"
	"github.com/Shonty10/pgwarden/internal/failover"
	"github.com/Shonty10/pgwarden/internal/health"
	"github.com/Shonty10/pgwarden/internal/metrics"
	"github.com/Shonty10/pgwarden/internal/proxy"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promhttp"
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

	lagPool, err := pgxpool.New(ctx, cfg.ReplicaDSNs[0])
	if err != nil {
		log.Fatalf("connect to replica for lag polling: %v", err)
	}
	defer lagPool.Close()
	lagPoller := metrics.NewReplicaLagPoller(lagPool, cfg.HealthInterval)
	go lagPoller.Run(ctx)

	p := proxy.New(cfg.ListenAddr, primaryAddr,
		proxy.WithConnectGrace(cfg.PromoteTimeout),
		proxy.WithDialTimeout(cfg.ProxyDialTimeout),
	)
	if err := p.Listen(); err != nil {
		log.Fatalf("proxy listen on %s: %v", cfg.ListenAddr, err)
	}

	manager := failover.New(promoter, p, replicaAddr, cfg.PromotePollInterval, cfg.PromoteTimeout)
	checker := health.New(pinger, cfg.HealthInterval, cfg.HealthTimeout, cfg.FailureThreshold)

	collector := metrics.NewCollector(p, manager, checker, lagPoller)
	registry := prometheus.NewRegistry()
	registry.MustRegister(collector)

	go func() {
		mux := http.NewServeMux()
		mux.Handle("/metrics", promhttp.HandlerFor(registry, promhttp.HandlerOpts{}))
		log.Printf("pgwarden: metrics on %s/metrics", cfg.MetricsAddr)
		if err := http.ListenAndServe(cfg.MetricsAddr, mux); err != nil {
			log.Printf("metrics server: %v", err)
		}
	}()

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
