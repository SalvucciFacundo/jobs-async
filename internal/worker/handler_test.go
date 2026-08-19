package worker

import (
	"context"
	"errors"
	"log/slog"
	"testing"
	"time"

	"github.com/google/uuid"

	"jobs-async/internal/jobs"
)

func newTestHandler(t *testing.T) *DemoHandler {
	t.Helper()
	return NewDemoHandler(slog.New(slog.DiscardHandler), DemoOptions{
		MinDelay: time.Millisecond,
		MaxDelay: time.Millisecond,
	})
}

func testJob(payload string) *jobs.Job {
	return &jobs.Job{
		ID:      uuid.New(),
		Payload: []byte(payload),
	}
}

func TestProcessSuccess(t *testing.T) {
	h := newTestHandler(t)
	if err := h.Process(context.Background(), testJob(`{"kind":"demo"}`)); err != nil {
		t.Fatalf("Process error: %v", err)
	}
}

func TestProcessForceFail(t *testing.T) {
	h := newTestHandler(t)
	j := testJob(`{}`)
	j.ForceFail = true
	if err := h.Process(context.Background(), j); err == nil {
		t.Fatal("Process must fail for a force_fail job")
	}
}

func TestProcessPayloadFail(t *testing.T) {
	h := newTestHandler(t)
	if err := h.Process(context.Background(), testJob(`{"fail": true}`)); err == nil {
		t.Fatal("Process must fail when payload requests failure")
	}
}

func TestProcessPayloadNoFail(t *testing.T) {
	h := newTestHandler(t)
	if err := h.Process(context.Background(), testJob(`{"fail": false, "kind": "demo"}`)); err != nil {
		t.Fatalf("Process error: %v", err)
	}
}

func TestProcessMalformedPayload(t *testing.T) {
	h := newTestHandler(t)
	if err := h.Process(context.Background(), testJob(`not json`)); err != nil {
		t.Fatalf("malformed payload must not fail the job, got: %v", err)
	}
}

func TestProcessCancellation(t *testing.T) {
	h := NewDemoHandler(slog.New(slog.DiscardHandler), DemoOptions{
		MinDelay: 500 * time.Millisecond,
		MaxDelay: 500 * time.Millisecond,
	})
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() {
		done <- h.Process(ctx, testJob(`{}`))
	}()

	time.Sleep(10 * time.Millisecond)
	cancel()

	select {
	case err := <-done:
		if err == nil {
			t.Fatal("expected a cancellation error")
		}
		if !errors.Is(err, context.Canceled) {
			t.Fatalf("error = %v, want context.Canceled", err)
		}
	case <-time.After(time.Second):
		t.Fatal("Process did not return after cancellation")
	}
}
