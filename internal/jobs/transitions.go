package jobs

import (
	"fmt"
	"math"
	"math/rand/v2"
	"time"
)

const (
	// retryBase is the base delay in seconds for the first retry attempt.
	retryBase = 1 * time.Second
	// maxRetryDelay caps the exponential backoff delay.
	maxRetryDelay = 30 * time.Second
	// jitterUpperBound is the maximum additional randomized delay in
	// milliseconds added to each retry.
	jitterUpperBound = 100 * time.Millisecond
)

// transitions maps each source status to the set of statuses it may move to.
var transitions = map[Status]map[Status]bool{
	Pending: {
		Running:   true,
		Succeeded: true,
		Failed:    true,
		DLQ:       true,
	},
	Running: {
		Succeeded: true,
		Failed:    true,
		DLQ:       true,
	},
}

// CanTransition reports whether a job may move from `from` to `to`.
func CanTransition(from, to Status) bool {
	allowed, ok := transitions[from]
	return ok && allowed[to]
}

// ValidateTransition returns an error when a job may not move from `from` to
// `to`. The error names both statuses so callers can surface it in logs.
func ValidateTransition(from, to Status) error {
	if !from.Valid() {
		return fmt.Errorf("invalid source status %q", from)
	}
	if !to.Valid() {
		return fmt.Errorf("invalid target status %q", to)
	}
	if !CanTransition(from, to) {
		return fmt.Errorf("invalid transition from %q to %q", from, to)
	}
	return nil
}

// RetryDelay returns the exponential backoff delay for the given attempt
// number: base * 2^(attempt-1), plus up to 100ms of jitter, capped at 30s.
// Attempt 1 returns exactly the base delay with no jitter.
func RetryDelay(attempt int) time.Duration {
	if attempt <= 1 {
		return retryBase
	}
	exponent := attempt - 1
	if exponent > 20 {
		exponent = 20
	}
	base := time.Duration(float64(retryBase) * math.Pow(2, float64(exponent)))
	delay := base + time.Duration(rand.Int64N(int64(jitterUpperBound)))
	if delay > maxRetryDelay {
		delay = maxRetryDelay
	}
	return delay
}
