package jobs

import (
	"testing"
)

func TestStatusValid(t *testing.T) {
	for _, s := range []Status{Pending, Running, Succeeded, Failed, DLQ} {
		if !s.Valid() {
			t.Errorf("Status %q should be valid", s)
		}
	}
}

func TestStatusInvalid(t *testing.T) {
	for _, s := range []Status{Status(""), Status("queued"), Status("PENDING"), Status("done")} {
		if s.Valid() {
			t.Errorf("Status %q should be invalid", s)
		}
	}
}

func TestJobSetAttemptsNoPanic(t *testing.T) {
	var j Job
	j.SetAttempts(3)
	if j.Attempts != 3 {
		t.Fatalf("attempts = %d, want 3", j.Attempts)
	}
}
