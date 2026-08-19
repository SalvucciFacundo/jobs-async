package jobs

import (
	"strings"
	"testing"
	"time"
)

func TestCanTransition(t *testing.T) {
	tests := []struct {
		name string
		from Status
		to   Status
		want bool
	}{
		{name: "pending to running", from: Pending, to: Running, want: true},
		{name: "pending to succeeded", from: Pending, to: Succeeded, want: true},
		{name: "pending to failed", from: Pending, to: Failed, want: true},
		{name: "pending to dlq", from: Pending, to: DLQ, want: true},
		{name: "running to succeeded", from: Running, to: Succeeded, want: true},
		{name: "running to failed", from: Running, to: Failed, want: true},
		{name: "running to dlq", from: Running, to: DLQ, want: true},
		{name: "running to running", from: Running, to: Running, want: false},
		{name: "succeeded to running", from: Succeeded, to: Running, want: false},
		{name: "dlq to pending", from: DLQ, to: Pending, want: false},
		{name: "succeeded to dlq", from: Succeeded, to: DLQ, want: false},
		{name: "failed to running", from: Failed, to: Running, want: false},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if got := CanTransition(tt.from, tt.to); got != tt.want {
				t.Errorf("CanTransition(%q, %q) = %v, want %v", tt.from, tt.to, got, tt.want)
			}
		})
	}
}

func TestValidateTransition(t *testing.T) {
	if err := ValidateTransition(Pending, Running); err != nil {
		t.Errorf("valid transition errored: %v", err)
	}
	err := ValidateTransition(Succeeded, Running)
	if err == nil {
		t.Fatal("invalid transition should error")
	}
	if !strings.Contains(err.Error(), "succeeded") || !strings.Contains(err.Error(), "running") {
		t.Errorf("error should name both statuses, got %q", err)
	}
}

func TestRetryDelay(t *testing.T) {
	start := time.Now()
	d := RetryDelay(1)
	if d != time.Second {
		t.Fatalf("attempt 1 delay = %v, want 1s", d)
	}
	if time.Since(start) > 10*time.Millisecond {
		t.Fatalf("attempt 1 delay must not include jitter, got %v", time.Since(start))
	}
}

func TestRetryDelayCap(t *testing.T) {
	for _, attempt := range []int{5, 6, 7, 10, 100} {
		if d := RetryDelay(attempt); d > 30*time.Second {
			t.Errorf("attempt %d delay %v exceeds 30s cap", attempt, d)
		}
	}
}

func TestRetryDelaySequence(t *testing.T) {
	expected := []time.Duration{time.Second, 2 * time.Second, 4 * time.Second, 8 * time.Second, 16 * time.Second}
	for i, want := range expected {
		attempt := i + 1
		d := RetryDelay(attempt)
		if d < want || d > want+200*time.Millisecond {
			t.Errorf("attempt %d delay = %v, want in [%v, %v]", attempt, d, want, want+200*time.Millisecond)
		}
	}
}
