package sse

import (
	"context"
	"encoding/json"
	"sync"
	"testing"
	"time"

	"github.com/google/uuid"
	"go.uber.org/goleak"

	"jobs-async/internal/jobs"
	"jobs-async/internal/store"
)

func TestMain(m *testing.M) {
	goleak.VerifyTestMain(m)
}

func newTestHub(t *testing.T, st *store.Fake, buffer, replay int) *Hub {
	t.Helper()
	return NewHub(st, Options{ClientBuffer: buffer, ReplayLimit: replay})
}

// seededStore returns a fake store with two jobs whose updated_at times are
// deterministic: jb is one second newer than ja. The jobs are returned newest
// first, matching RecentJobs ordering.
func seededStore(t *testing.T) (*store.Fake, []*jobs.Job) {
	t.Helper()
	now := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	st := store.NewFake()
	st.SetNow(func() time.Time { return now })

	ja := &jobs.Job{ID: uuid.New(), Status: jobs.Pending, MaxRetries: 5, Payload: []byte(`{}`)}
	if _, created, err := st.CreateJob(context.Background(), ja); err != nil || !created {
		t.Fatalf("seed job a: created=%v err=%v", created, err)
	}
	now = now.Add(time.Second)
	jb := &jobs.Job{ID: uuid.New(), Status: jobs.Pending, MaxRetries: 5, Payload: []byte(`{}`)}
	if _, created, err := st.CreateJob(context.Background(), jb); err != nil || !created {
		t.Fatalf("seed job b: created=%v err=%v", created, err)
	}

	gotA, err := st.Get(context.Background(), ja.ID)
	if err != nil {
		t.Fatalf("get a: %v", err)
	}
	gotB, err := st.Get(context.Background(), jb.ID)
	if err != nil {
		t.Fatalf("get b: %v", err)
	}
	return st, []*jobs.Job{gotB, gotA}
}

func nextEvent(t *testing.T, c *Client, timeout time.Duration) Event {
	t.Helper()
	select {
	case ev := <-c.Events():
		return ev
	case <-time.After(timeout):
		t.Fatal("timed out waiting for event")
		return Event{}
	}
}

func TestHubReplayFromStore(t *testing.T) {
	st, want := seededStore(t)
	hub := newTestHub(t, st, 16, 10)

	c, err := hub.Subscribe(context.Background(), "")
	if err != nil {
		t.Fatalf("Subscribe: %v", err)
	}
	defer hub.Unsubscribe(c)

	for i, w := range want {
		ev := nextEvent(t, c, time.Second)
		if ev.Kind != "snapshot" {
			t.Errorf("replay[%d] kind = %q, want snapshot", i, ev.Kind)
		}
		var job jobs.Job
		if err := json.Unmarshal([]byte(ev.Data), &job); err != nil {
			t.Fatalf("replay[%d] data is not a job: %v", i, err)
		}
		if job.ID != w.ID {
			t.Errorf("replay[%d] id = %s, want %s (newest first)", i, job.ID, w.ID)
		}
	}
}

func TestHubReplayRespectsCursor(t *testing.T) {
	st, want := seededStore(t)
	hub := newTestHub(t, st, 16, 10)

	// Cursor at the older job's updated_at: only the newer job replays.
	older := want[1]
	c, err := hub.Subscribe(context.Background(), older.UpdatedAt.Format(time.RFC3339Nano))
	if err != nil {
		t.Fatalf("Subscribe: %v", err)
	}
	defer hub.Unsubscribe(c)

	ev := nextEvent(t, c, time.Second)
	var job jobs.Job
	if err := json.Unmarshal([]byte(ev.Data), &job); err != nil {
		t.Fatalf("data is not a job: %v", err)
	}
	if job.ID != want[0].ID {
		t.Errorf("id = %s, want %s (only the job newer than the cursor)", job.ID, want[0].ID)
	}

	select {
	case ev := <-c.Events():
		t.Fatalf("unexpected extra event: %+v", ev)
	case <-time.After(50 * time.Millisecond):
	}
}

func TestHubLivePublishAfterReplay(t *testing.T) {
	st, want := seededStore(t)
	hub := newTestHub(t, st, 16, 10)

	c, err := hub.Subscribe(context.Background(), "")
	if err != nil {
		t.Fatalf("Subscribe: %v", err)
	}
	defer hub.Unsubscribe(c)

	// Drain replay.
	for range want {
		nextEvent(t, c, time.Second)
	}

	live := want[0]
	live.Status = jobs.Running
	data, err := json.Marshal(live)
	if err != nil {
		t.Fatal(err)
	}
	hub.Publish(Event{Kind: "job", Data: string(data)})

	ev := nextEvent(t, c, time.Second)
	if ev.Kind != "job" {
		t.Errorf("live kind = %q, want job", ev.Kind)
	}
	var job jobs.Job
	if err := json.Unmarshal([]byte(ev.Data), &job); err != nil {
		t.Fatalf("live data is not a job: %v", err)
	}
	if job.Status != jobs.Running {
		t.Errorf("live status = %s, want running", job.Status)
	}
}

func TestHubSlowClientDisconnected(t *testing.T) {
	st := store.NewFake()
	hub := newTestHub(t, st, 2, 10)

	c, err := hub.Subscribe(context.Background(), "")
	if err != nil {
		t.Fatalf("Subscribe: %v", err)
	}
	if got := hub.ClientCount(); got != 1 {
		t.Fatalf("ClientCount = %d, want 1", got)
	}

	// Overflow the bounded queue: the hub must disconnect the client.
	for i := 0; i < 5; i++ {
		hub.Publish(Event{Kind: "job", Data: "{}"})
	}

	deadline := time.After(time.Second)
	for {
		select {
		case _, ok := <-c.Events():
			if !ok {
				goto disconnected
			}
		case <-deadline:
			t.Fatal("client channel was not closed after slow-client disconnect")
		}
	}
disconnected:

	if got := hub.ClientCount(); got != 0 {
		t.Errorf("ClientCount after disconnect = %d, want 0", got)
	}
}

func TestHubReplayOverflowDisconnects(t *testing.T) {
	st := store.NewFake()
	now := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	st.SetNow(func() time.Time { return now })
	ctx := context.Background()
	for i := 0; i < 3; i++ {
		j := &jobs.Job{ID: uuid.New(), Status: jobs.Pending, MaxRetries: 5, Payload: []byte(`{}`)}
		if _, created, err := st.CreateJob(ctx, j); err != nil || !created {
			t.Fatalf("seed %d: created=%v err=%v", i, created, err)
		}
		now = now.Add(time.Second)
	}

	// Buffer of 1 cannot hold a 3-job replay.
	hub := newTestHub(t, st, 1, 10)
	if _, err := hub.Subscribe(ctx, ""); err == nil {
		t.Fatal("Subscribe succeeded, want overflow error")
	}
	if got := hub.ClientCount(); got != 0 {
		t.Errorf("ClientCount after failed subscribe = %d, want 0", got)
	}
}

func TestHubCloseDisconnectsAll(t *testing.T) {
	st := store.NewFake()
	hub := newTestHub(t, st, 16, 10)

	var clients []*Client
	for i := 0; i < 3; i++ {
		c, err := hub.Subscribe(context.Background(), "")
		if err != nil {
			t.Fatalf("Subscribe %d: %v", i, err)
		}
		clients = append(clients, c)
	}

	hub.Close()

	if got := hub.ClientCount(); got != 0 {
		t.Errorf("ClientCount after Close = %d, want 0", got)
	}
	for i, c := range clients {
		if _, ok := <-c.Events(); ok {
			t.Errorf("client %d channel still open after Close", i)
		}
	}
}

func TestHubUnsubscribeClosesChannel(t *testing.T) {
	st := store.NewFake()
	hub := newTestHub(t, st, 16, 10)

	c, err := hub.Subscribe(context.Background(), "")
	if err != nil {
		t.Fatalf("Subscribe: %v", err)
	}
	hub.Unsubscribe(c)
	if _, ok := <-c.Events(); ok {
		t.Error("channel still open after Unsubscribe")
	}
	// Idempotent: a second unsubscribe must not panic.
	hub.Unsubscribe(c)
}

func TestHubConcurrentPublish(t *testing.T) {
	st := store.NewFake()
	hub := newTestHub(t, st, 256, 10)

	const clients = 5
	var subs []*Client
	for i := 0; i < clients; i++ {
		c, err := hub.Subscribe(context.Background(), "")
		if err != nil {
			t.Fatalf("Subscribe %d: %v", i, err)
		}
		subs = append(subs, c)
		defer hub.Unsubscribe(c)
	}

	var wg sync.WaitGroup
	for i := 0; i < 4; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for j := 0; j < 50; j++ {
				hub.Publish(Event{Kind: "job", Data: "{}"})
			}
		}()
	}
	wg.Wait()

	for _, c := range subs {
		deadline := time.After(time.Second)
		for {
			select {
			case _, ok := <-c.Events():
				if !ok {
					t.Fatal("client disconnected unexpectedly")
				}
				if len(c.Events()) == 0 {
					goto next
				}
			case <-deadline:
				t.Fatal("timed out draining client events")
			}
		}
	next:
	}
}
