package config

import (
	"strings"
	"testing"
	"time"
)

func TestLoadDefaults(t *testing.T) {
	t.Setenv("REDIS_URL", "redis://localhost:6379")
	t.Setenv("DATABASE_URL", "postgres://localhost/jobs")
	unset := []string{
		"JOB_WORKERS", "MAX_RETRIES", "PUBLISH_GAP_THRESHOLD",
		"JOB_TIMEOUT", "XAUTOCLAIM_VISIBILITY", "HTTP_ADDR",
	}
	for _, k := range unset {
		t.Setenv(k, "")
	}
	c, err := Load()
	if err != nil {
		t.Fatalf("Load() error: %v", err)
	}
	if c.RedisURL != "redis://localhost:6379" {
		t.Errorf("RedisURL = %q", c.RedisURL)
	}
	if c.DatabaseURL != "postgres://localhost/jobs" {
		t.Errorf("DatabaseURL = %q", c.DatabaseURL)
	}
	if c.JobWorkers != 4 {
		t.Errorf("JobWorkers = %d, want 4", c.JobWorkers)
	}
	if c.MaxRetries != 5 {
		t.Errorf("MaxRetries = %d, want 5", c.MaxRetries)
	}
	if c.PublishGapThreshold != 5*time.Second {
		t.Errorf("PublishGapThreshold = %v, want 5s", c.PublishGapThreshold)
	}
	if c.JobTimeout != 30*time.Second {
		t.Errorf("JobTimeout = %v, want 30s", c.JobTimeout)
	}
	if c.XAutoclaimVisibility != 90*time.Second {
		t.Errorf("XAutoclaimVisibility = %v, want 90s", c.XAutoclaimVisibility)
	}
	if c.HTTPAddr != ":8080" {
		t.Errorf("HTTPAddr = %q, want :8080", c.HTTPAddr)
	}
}

func TestLoadOverrides(t *testing.T) {
	t.Setenv("REDIS_URL", "redis://x:1")
	t.Setenv("DATABASE_URL", "postgres://x/y")
	t.Setenv("JOB_WORKERS", "16")
	t.Setenv("MAX_RETRIES", "3")
	t.Setenv("PUBLISH_GAP_THRESHOLD", "10s")
	t.Setenv("JOB_TIMEOUT", "1m")
	t.Setenv("XAUTOCLAIM_VISIBILITY", "2m")
	t.Setenv("HTTP_ADDR", ":9090")
	c, err := Load()
	if err != nil {
		t.Fatalf("Load() error: %v", err)
	}
	if c.JobWorkers != 16 {
		t.Errorf("JobWorkers = %d, want 16", c.JobWorkers)
	}
	if c.MaxRetries != 3 {
		t.Errorf("MaxRetries = %d, want 3", c.MaxRetries)
	}
	if c.PublishGapThreshold != 10*time.Second {
		t.Errorf("PublishGapThreshold = %v, want 10s", c.PublishGapThreshold)
	}
	if c.JobTimeout != time.Minute {
		t.Errorf("JobTimeout = %v, want 1m", c.JobTimeout)
	}
	if c.XAutoclaimVisibility != 2*time.Minute {
		t.Errorf("XAutoclaimVisibility = %v, want 2m", c.XAutoclaimVisibility)
	}
	if c.HTTPAddr != ":9090" {
		t.Errorf("HTTPAddr = %q, want :9090", c.HTTPAddr)
	}
}

func TestLoadValidationErrors(t *testing.T) {
	tests := []struct {
		name string
		env  map[string]string
		want string
	}{
		{
			name: "missing redis url",
			env:  map[string]string{"DATABASE_URL": "postgres://x/y"},
			want: "REDIS_URL",
		},
		{
			name: "missing database url",
			env:  map[string]string{"REDIS_URL": "redis://x:1"},
			want: "DATABASE_URL",
		},
		{
			name: "invalid workers",
			env: map[string]string{
				"REDIS_URL": "redis://x:1", "DATABASE_URL": "postgres://x/y",
				"JOB_WORKERS": "0",
			},
			want: "JOB_WORKERS",
		},
		{
			name: "invalid retries",
			env: map[string]string{
				"REDIS_URL": "redis://x:1", "DATABASE_URL": "postgres://x/y",
				"MAX_RETRIES": "-1",
			},
			want: "MAX_RETRIES",
		},
		{
			name: "invalid gap threshold",
			env: map[string]string{
				"REDIS_URL": "redis://x:1", "DATABASE_URL": "postgres://x/y",
				"PUBLISH_GAP_THRESHOLD": "banana",
			},
			want: "PUBLISH_GAP_THRESHOLD",
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Setenv("REDIS_URL", "")
			t.Setenv("DATABASE_URL", "")
			for _, k := range []string{"JOB_WORKERS", "MAX_RETRIES", "PUBLISH_GAP_THRESHOLD", "JOB_TIMEOUT", "XAUTOCLAIM_VISIBILITY", "HTTP_ADDR"} {
				t.Setenv(k, "")
			}
			for k, v := range tt.env {
				t.Setenv(k, v)
			}
			_, err := Load()
			if err == nil {
				t.Fatalf("Load() expected error for %s", tt.name)
			}
			if !strings.Contains(err.Error(), tt.want) {
				t.Errorf("error %q does not mention %q", err.Error(), tt.want)
			}
		})
	}
}
