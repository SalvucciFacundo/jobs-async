// Package config loads and validates the jobs-async runtime configuration
// from the environment, failing fast on invalid or missing values.
package config

import (
	"fmt"
	"os"
	"strconv"
	"time"
)

const (
	// DefaultJobWorkers is the worker pool size used when JOB_WORKERS is unset.
	DefaultJobWorkers = 4
	// MinJobWorkers is the lower bound for the worker pool size.
	MinJobWorkers = 1
	// MaxJobWorkers is the upper bound for the worker pool size.
	MaxJobWorkers = 64

	// DefaultMaxRetries is the retry budget used when MAX_RETRIES is unset.
	DefaultMaxRetries = 5

	// DefaultPublishGapThreshold is the publish-gap reconciliation threshold.
	DefaultPublishGapThreshold = 5 * time.Second
	// DefaultJobTimeout bounds a single job's processing time.
	DefaultJobTimeout = 30 * time.Second
	// DefaultXAutoclaimVisibility is the visibility window for XAUTOCLAIM and
	// stale-lease recovery (3x the default job timeout).
	DefaultXAutoclaimVisibility = 90 * time.Second

	// DefaultHTTPAddr is the HTTP listen address when HTTP_ADDR is unset.
	DefaultHTTPAddr = ":8080"
)

// Config holds the validated runtime configuration for the service.
type Config struct {
	// RedisURL is the connection string for Redis (transport). Required.
	RedisURL string
	// DatabaseURL is the PostgreSQL connection string (source of truth). Required.
	DatabaseURL string
	// JobWorkers is the initial worker pool size (1..64).
	JobWorkers int
	// MaxRetries is the default retry budget for new jobs (>= 0).
	MaxRetries int
	// PublishGapThreshold is how long a pending job may stay unpublished before
	// the reconciliation loop republishes it.
	PublishGapThreshold time.Duration
	// JobTimeout bounds a single job's processing time.
	JobTimeout time.Duration
	// XAutoclaimVisibility is the visibility window for XAUTOCLAIM and stale-lease
	// recovery.
	XAutoclaimVisibility time.Duration
	// HTTPAddr is the address the HTTP server listens on.
	HTTPAddr string
}

// Load reads configuration from the environment and validates it.
func Load() (Config, error) {
	redisURL := os.Getenv("REDIS_URL")
	if redisURL == "" {
		return Config{}, fmt.Errorf("REDIS_URL is required")
	}
	databaseURL := os.Getenv("DATABASE_URL")
	if databaseURL == "" {
		return Config{}, fmt.Errorf("DATABASE_URL is required")
	}

	workers, err := loadBoundedInt("JOB_WORKERS", DefaultJobWorkers, MinJobWorkers, MaxJobWorkers)
	if err != nil {
		return Config{}, err
	}
	maxRetries, err := loadNonNegativeInt("MAX_RETRIES", DefaultMaxRetries)
	if err != nil {
		return Config{}, err
	}
	gap, err := loadDuration("PUBLISH_GAP_THRESHOLD", DefaultPublishGapThreshold)
	if err != nil {
		return Config{}, err
	}
	timeout, err := loadDuration("JOB_TIMEOUT", DefaultJobTimeout)
	if err != nil {
		return Config{}, err
	}
	visibility, err := loadDuration("XAUTOCLAIM_VISIBILITY", DefaultXAutoclaimVisibility)
	if err != nil {
		return Config{}, err
	}
	httpAddr := loadString("HTTP_ADDR", DefaultHTTPAddr)

	return Config{
		RedisURL:             redisURL,
		DatabaseURL:          databaseURL,
		JobWorkers:           workers,
		MaxRetries:           maxRetries,
		PublishGapThreshold:  gap,
		JobTimeout:           timeout,
		XAutoclaimVisibility: visibility,
		HTTPAddr:             httpAddr,
	}, nil
}

func loadBoundedInt(name string, def, min, max int) (int, error) {
	raw := os.Getenv(name)
	if raw == "" {
		return def, nil
	}
	v, err := strconv.Atoi(raw)
	if err != nil {
		return 0, fmt.Errorf("%s must be an integer, got %q", name, raw)
	}
	if v < min || v > max {
		return 0, fmt.Errorf("%s must be within [%d, %d], got %d", name, min, max, v)
	}
	return v, nil
}

func loadNonNegativeInt(name string, def int) (int, error) {
	raw := os.Getenv(name)
	if raw == "" {
		return def, nil
	}
	v, err := strconv.Atoi(raw)
	if err != nil {
		return 0, fmt.Errorf("%s must be an integer, got %q", name, raw)
	}
	if v < 0 {
		return 0, fmt.Errorf("%s must be >= 0, got %d", name, v)
	}
	return v, nil
}

func loadDuration(name string, def time.Duration) (time.Duration, error) {
	raw := os.Getenv(name)
	if raw == "" {
		return def, nil
	}
	v, err := time.ParseDuration(raw)
	if err != nil {
		return 0, fmt.Errorf("%s must be a duration, got %q", name, raw)
	}
	if v < 0 {
		return 0, fmt.Errorf("%s must be >= 0, got %v", name, v)
	}
	return v, nil
}

func loadString(name, def string) string {
	if raw := os.Getenv(name); raw != "" {
		return raw
	}
	return def
}
