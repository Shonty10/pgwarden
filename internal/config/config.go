package config

import (
	"fmt"
	"net/url"
	"os"
	"strconv"
	"strings"
	"time"
)

type Config struct {
	ListenAddr       string
	MetricsAddr      string
	PrimaryDSN       string
	ReplicaDSNs      []string
	HealthInterval   time.Duration
	HealthTimeout    time.Duration
	FailureThreshold int

	PromotePollInterval time.Duration
	PromoteTimeout      time.Duration

	ProxyDialTimeout time.Duration
}

func Load() (Config, error) {
	cfg := Config{
		ListenAddr:       getEnv("PGWARDEN_LISTEN_ADDR", ":6432"),
		MetricsAddr:      getEnv("PGWARDEN_METRICS_ADDR", ":9090"),
		PrimaryDSN:       os.Getenv("PGWARDEN_PRIMARY_DSN"),
		HealthInterval:   getDuration("PGWARDEN_HEALTH_INTERVAL", time.Second),
		HealthTimeout:    getDuration("PGWARDEN_HEALTH_TIMEOUT", 500*time.Millisecond),
		FailureThreshold: getInt("PGWARDEN_FAILURE_THRESHOLD", 3),

		PromotePollInterval: getDuration("PGWARDEN_PROMOTE_POLL_INTERVAL", 200*time.Millisecond),
		PromoteTimeout:      getDuration("PGWARDEN_PROMOTE_TIMEOUT", 15*time.Second),

		ProxyDialTimeout: getDuration("PGWARDEN_PROXY_DIAL_TIMEOUT", 750*time.Millisecond),
	}

	if cfg.PrimaryDSN == "" {
		return Config{}, fmt.Errorf("PGWARDEN_PRIMARY_DSN is required")
	}

	if raw := os.Getenv("PGWARDEN_REPLICA_DSNS"); raw != "" {
		for _, dsn := range strings.Split(raw, ",") {
			if dsn = strings.TrimSpace(dsn); dsn != "" {
				cfg.ReplicaDSNs = append(cfg.ReplicaDSNs, dsn)
			}
		}
	}
	if len(cfg.ReplicaDSNs) == 0 {
		return Config{}, fmt.Errorf("PGWARDEN_REPLICA_DSNS is required (comma-separated)")
	}

	return cfg, nil
}

// AddrFromDSN extracts the host:port the proxy should dial from a
// postgres:// DSN. The proxy forwards raw bytes and never authenticates
// itself, so it only needs the address, not the credentials.
func AddrFromDSN(dsn string) (string, error) {
	u, err := url.Parse(dsn)
	if err != nil {
		return "", fmt.Errorf("parse dsn: %w", err)
	}
	if u.Host == "" {
		return "", fmt.Errorf("dsn %q has no host", dsn)
	}
	return u.Host, nil
}

func getEnv(key, fallback string) string {
	if v := os.Getenv(key); v != "" {
		return v
	}
	return fallback
}

func getDuration(key string, fallback time.Duration) time.Duration {
	v := os.Getenv(key)
	if v == "" {
		return fallback
	}
	d, err := time.ParseDuration(v)
	if err != nil {
		return fallback
	}
	return d
}

func getInt(key string, fallback int) int {
	v := os.Getenv(key)
	if v == "" {
		return fallback
	}
	n, err := strconv.Atoi(v)
	if err != nil {
		return fallback
	}
	return n
}
