// Package sse implements the SSE fan-out hub for live job events. Each client
// gets a bounded queue; replay is sourced from the store's recent jobs
// (PostgreSQL), and slow consumers are disconnected on overflow.
package sse

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"sync"
	"time"

	"jobs-async/internal/jobs"
)

// Event is the SSE envelope. Kind is the SSE event type ("job" for live state
// changes, "snapshot" for replay); Data is the JSON-encoded *jobs.Job.
type Event struct {
	Kind string
	Data string
}

// Options configures the hub.
type Options struct {
	// ClientBuffer is the bounded per-client queue size; defaults to 256.
	ClientBuffer int
	// ReplayLimit bounds how many recent jobs a connecting client replays;
	// defaults to 100.
	ReplayLimit int
}

// RecentJobsProvider returns the most recently updated jobs, newest first.
type RecentJobsProvider interface {
	RecentJobs(ctx context.Context, limit int) ([]*jobs.Job, error)
}

// Client is one connected SSE subscriber. The hub owns the queue; the HTTP
// handler reads from Events().
type Client struct {
	id        string
	ch        chan Event
	sendMu    sync.Mutex
	closeOnce sync.Once
}

// ID returns the client identifier.
func (c *Client) ID() string { return c.id }

// Events returns the bounded queue the handler reads from.
func (c *Client) Events() <-chan Event { return c.ch }

// send enqueues an event without blocking. It returns false when the queue is
// full (slow client). Sends and close are serialized so no send happens on a
// closed channel.
func (c *Client) send(ev Event) bool {
	c.sendMu.Lock()
	defer c.sendMu.Unlock()
	select {
	case c.ch <- ev:
		return true
	default:
		return false
	}
}

func (c *Client) close() {
	c.sendMu.Lock()
	defer c.sendMu.Unlock()
	c.closeOnce.Do(func() { close(c.ch) })
}

// Hub fans job events out to all subscribed clients and owns their lifecycle.
type Hub struct {
	mu      sync.Mutex
	clients map[string]*Client
	recent  RecentJobsProvider
	opts    Options
}

// NewHub creates a hub whose replay is sourced from the store's recent jobs.
func NewHub(recent RecentJobsProvider, opts Options) *Hub {
	if opts.ClientBuffer <= 0 {
		opts.ClientBuffer = 256
	}
	if opts.ReplayLimit <= 0 {
		opts.ReplayLimit = 100
	}
	return &Hub{
		clients: map[string]*Client{},
		recent:  recent,
		opts:    opts,
	}
}

// Subscribe registers a client and enqueues the recent job snapshots into its
// bounded queue before any live event can be delivered (replay-before-live).
// lastID is an RFC3339 timestamp cursor: when parseable, jobs updated at or
// before it are skipped. The client is registered before replay so broadcasts
// during replay queue behind the snapshot in FIFO order.
func (h *Hub) Subscribe(ctx context.Context, lastID string) (*Client, error) {
	c := &Client{
		id: randHex(8),
		ch: make(chan Event, h.opts.ClientBuffer),
	}

	h.mu.Lock()
	h.clients[c.id] = c
	h.mu.Unlock()

	var after time.Time
	if lastID != "" {
		if t, err := time.Parse(time.RFC3339Nano, lastID); err == nil {
			after = t
		}
	}
	if err := h.Replay(ctx, c, after); err != nil {
		h.Unsubscribe(c)
		return nil, err
	}
	return c, nil
}

// Replay enqueues the most recent job snapshots (newest first) into c,
// skipping jobs updated at or before after. A zero after replays everything.
func (h *Hub) Replay(ctx context.Context, c *Client, after time.Time) error {
	recent, err := h.recent.RecentJobs(ctx, h.opts.ReplayLimit)
	if err != nil {
		return fmt.Errorf("replay recent jobs: %w", err)
	}
	for _, j := range recent {
		if !after.IsZero() && !j.UpdatedAt.After(after) {
			continue
		}
		data, err := json.Marshal(j)
		if err != nil {
			continue
		}
		if !c.send(Event{Kind: "snapshot", Data: string(data)}) {
			return fmt.Errorf("client %s overflowed during replay", c.id)
		}
	}
	return nil
}

// Publish fans one event out to every client. Slow clients (full queue) are
// disconnected; they reconnect and receive the recent snapshot again.
func (h *Hub) Publish(ev Event) {
	h.mu.Lock()
	clients := make([]*Client, 0, len(h.clients))
	for _, c := range h.clients {
		clients = append(clients, c)
	}
	h.mu.Unlock()

	for _, c := range clients {
		if !c.send(ev) {
			h.Unsubscribe(c)
		}
	}
}

// Broadcast is an alias for Publish.
func (h *Hub) Broadcast(ev Event) { h.Publish(ev) }

// Unsubscribe removes the client and closes its queue. Idempotent.
func (h *Hub) Unsubscribe(c *Client) {
	h.mu.Lock()
	if h.clients[c.id] == c {
		delete(h.clients, c.id)
	}
	h.mu.Unlock()
	c.close()
}

// ClientCount reports the number of registered clients.
func (h *Hub) ClientCount() int {
	h.mu.Lock()
	defer h.mu.Unlock()
	return len(h.clients)
}

// Close disconnects every client. Idempotent.
func (h *Hub) Close() {
	h.mu.Lock()
	clients := make([]*Client, 0, len(h.clients))
	for _, c := range h.clients {
		clients = append(clients, c)
	}
	h.mu.Unlock()
	for _, c := range clients {
		h.Unsubscribe(c)
	}
}

func randHex(n int) string {
	buf := make([]byte, n)
	if _, err := rand.Read(buf); err != nil {
		panic(err) // crypto/rand failure is unrecoverable
	}
	return hex.EncodeToString(buf)
}
