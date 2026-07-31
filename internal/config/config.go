package config

import (
	"fmt"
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
}

func Load() (Config, error) {
	cfg := Config{
		ListenAddr:       getEnv("PGWARDEN_LISTEN_ADDR", ":6432"),
		MetricsAddr:      getEnv("PGWARDEN_METRICS_ADDR", ":9090"),
		PrimaryDSN:       os.Getenv("PGWARDEN_PRIMARY_DSN"),
		HealthInterval:   getDuration("PGWARDEN_HEALTH_INTERVAL", time.Second),
		HealthTimeout:    getDuration("PGWARDEN_HEALTH_TIMEOUT", 500*time.Millisecond),
		FailureThreshold: getInt("PGWARDEN_FAILURE_THRESHOLD", 3),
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
