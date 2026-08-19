package httpapi

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"time"

	"github.com/google/uuid"

	"jobs-async/internal/jobs"
	"jobs-async/internal/sse"
	"jobs-async/internal/store"
)

const (
	maxCreateBodyBytes = 64 * 1024
	maxTypeLen         = 64
	maxKeyLen          = 200
	maxListLimit       = 200
)

// CreateJobRequest is the POST /jobs body.
type CreateJobRequest struct {
	Type           string          `json:"type"`
	Payload        json.RawMessage `json:"payload"`
	IdempotencyKey *string         `json:"idempotency_key"`
}

func writeJSON(w http.ResponseWriter, status int, v any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(v)
}

func writeError(w http.ResponseWriter, status int, msg string) {
	writeJSON(w, status, map[string]string{"error": msg})
}

func (s *Server) handleCreateJob(w http.ResponseWriter, r *http.Request) {
	body := http.MaxBytesReader(w, r.Body, maxCreateBodyBytes)
	data, err := io.ReadAll(body)
	if err != nil {
		var maxErr *http.MaxBytesError
		if errors.As(err, &maxErr) {
			writeError(w, http.StatusRequestEntityTooLarge, "request body too large")
			return
		}
		writeError(w, http.StatusBadRequest, "read body: "+err.Error())
		return
	}

	var req CreateJobRequest
	if err := json.Unmarshal(data, &req); err != nil {
		writeError(w, http.StatusBadRequest, "invalid json: "+err.Error())
		return
	}
	if err := validateCreateJob(&req); err != nil {
		writeError(w, http.StatusBadRequest, err.Error())
		return
	}

	payload, err := mergeType(req.Type, req.Payload)
	if err != nil {
		writeError(w, http.StatusBadRequest, err.Error())
		return
	}

	job := &jobs.Job{
		ID:             uuid.New(),
		Status:         jobs.Pending,
		MaxRetries:     s.defaultMaxRetries,
		Payload:        payload,
		IdempotencyKey: req.IdempotencyKey,
	}

	createdJob, created, err := s.store.CreateJob(r.Context(), job)
	if err != nil {
		s.logger.Error("create job failed", "error", err)
		writeError(w, http.StatusInternalServerError, "create job failed")
		return
	}

	if created {
		if err := s.queue.Publish(r.Context(), createdJob.ID); err != nil {
			s.logger.Error("publish job failed", "job_id", createdJob.ID, "error", err)
			writeError(w, http.StatusInternalServerError, "publish job failed")
			return
		}
		if err := s.store.MarkPublished(r.Context(), createdJob.ID); err != nil {
			// The job exists and is published; reconciliation covers the gap.
			s.logger.Error("mark published failed", "job_id", createdJob.ID, "error", err)
		}
	}

	if s.metrics != nil {
		s.metrics.JobStatus(string(createdJob.Status))
	}

	status := http.StatusCreated
	if !created {
		status = http.StatusOK
	}
	writeJSON(w, status, createdJob)
}

func validateCreateJob(req *CreateJobRequest) error {
	if req.Type == "" {
		return errors.New("type is required")
	}
	if len(req.Type) > maxTypeLen {
		return fmt.Errorf("type exceeds %d bytes", maxTypeLen)
	}
	if len(req.Payload) == 0 {
		return errors.New("payload is required")
	}
	if !isJSONObject(req.Payload) {
		return errors.New("payload must be a JSON object")
	}
	if req.IdempotencyKey != nil && len(*req.IdempotencyKey) > maxKeyLen {
		return fmt.Errorf("idempotency_key exceeds %d bytes", maxKeyLen)
	}
	return nil
}

func isJSONObject(raw json.RawMessage) bool {
	trimmed := bytes.TrimSpace(raw)
	return len(trimmed) > 0 && trimmed[0] == '{'
}

// mergeType stores the job type alongside the payload by injecting it as a
// top-level "type" key. The stored payload keeps the caller's fields so the
// worker's demo handler can still honor a root-level {"fail": true}.
func mergeType(typeName string, raw json.RawMessage) ([]byte, error) {
	obj := map[string]any{}
	if err := json.Unmarshal(raw, &obj); err != nil {
		return nil, fmt.Errorf("payload must be a valid JSON object: %w", err)
	}
	obj["type"] = typeName
	return json.Marshal(obj)
}

func (s *Server) handleGetJob(w http.ResponseWriter, r *http.Request) {
	id, err := uuid.Parse(r.PathValue("id"))
	if err != nil {
		writeError(w, http.StatusBadRequest, "invalid job id")
		return
	}

	job, err := s.store.Get(r.Context(), id)
	if errors.Is(err, store.ErrNotFound) {
		writeError(w, http.StatusNotFound, "job not found")
		return
	}
	if err != nil {
		s.logger.Error("get job failed", "job_id", id, "error", err)
		writeError(w, http.StatusInternalServerError, "get job failed")
		return
	}
	writeJSON(w, http.StatusOK, job)
}

func (s *Server) handleListJobs(w http.ResponseWriter, r *http.Request) {
	status := jobs.Status(r.URL.Query().Get("status"))
	if status != "" && !status.Valid() {
		writeError(w, http.StatusBadRequest, "invalid status")
		return
	}

	result, err := s.store.List(r.Context(), store.ListFilter{
		Status: status,
		Limit:  maxListLimit,
	})
	if err != nil {
		s.logger.Error("list jobs failed", "error", err)
		writeError(w, http.StatusInternalServerError, "list jobs failed")
		return
	}
	if result == nil {
		result = []*jobs.Job{}
	}
	writeJSON(w, http.StatusOK, result)
}

func (s *Server) handleFailJob(w http.ResponseWriter, r *http.Request) {
	id, err := uuid.Parse(r.PathValue("id"))
	if err != nil {
		writeError(w, http.StatusBadRequest, "invalid job id")
		return
	}

	ok, err := s.store.ForceFail(r.Context(), id)
	if err != nil {
		s.logger.Error("force fail failed", "job_id", id, "error", err)
		writeError(w, http.StatusInternalServerError, "force fail failed")
		return
	}
	if !ok {
		writeError(w, http.StatusNotFound, "job not found")
		return
	}

	job, err := s.store.Get(r.Context(), id)
	if err != nil {
		s.logger.Error("get job after force fail", "job_id", id, "error", err)
		writeError(w, http.StatusInternalServerError, "get job failed")
		return
	}

	switch job.Status {
	case jobs.Succeeded, jobs.Failed, jobs.DLQ:
		writeError(w, http.StatusConflict, "job is in a terminal state")
		return
	case jobs.Pending:
		// Re-enqueue so the forced failure is processed in the demo.
		if err := s.queue.Publish(r.Context(), id); err != nil {
			s.logger.Error("republish failed", "job_id", id, "error", err)
		} else if err := s.store.MarkPublished(r.Context(), id); err != nil {
			s.logger.Error("mark republished failed", "job_id", id, "error", err)
		}
	}

	writeJSON(w, http.StatusOK, job)
}

func (s *Server) handleSSE(w http.ResponseWriter, r *http.Request) {
	if s.hub == nil {
		writeError(w, http.StatusServiceUnavailable, "stream unavailable")
		return
	}
	flusher, ok := w.(http.Flusher)
	if !ok {
		writeError(w, http.StatusInternalServerError, "streaming unsupported")
		return
	}

	client, err := s.hub.Subscribe(r.Context(), r.Header.Get("Last-Event-ID"))
	if err != nil {
		s.logger.Error("sse subscribe failed", "error", err)
		writeError(w, http.StatusInternalServerError, "subscribe failed")
		return
	}
	defer s.hub.Unsubscribe(client)

	w.Header().Set("Content-Type", "text/event-stream")
	w.Header().Set("Cache-Control", "no-cache")
	w.Header().Set("Connection", "keep-alive")
	w.WriteHeader(http.StatusOK)
	flusher.Flush()

	ping := time.NewTicker(ssePingInterval)
	defer ping.Stop()

	for {
		select {
		case <-r.Context().Done():
			return
		case <-ping.C:
			_, _ = io.WriteString(w, ": ping\n\n")
			flusher.Flush()
		case ev, ok := <-client.Events():
			if !ok {
				return
			}
			if err := writeSSEEvent(w, ev); err != nil {
				s.logger.Warn("sse write failed", "error", err)
				return
			}
			flusher.Flush()
		}
	}
}

func writeSSEEvent(w io.Writer, ev sse.Event) error {
	envelope := struct {
		Kind string          `json:"kind"`
		Data json.RawMessage `json:"data"`
	}{Kind: ev.Kind, Data: json.RawMessage(ev.Data)}
	data, err := json.Marshal(envelope)
	if err != nil {
		return err
	}
	_, err = fmt.Fprintf(w, "event: %s\ndata: %s\n\n", ev.Kind, data)
	return err
}

func (s *Server) handleHealth(w http.ResponseWriter, r *http.Request) {
	if s.store != nil {
		if err := s.store.Ping(r.Context()); err != nil {
			s.logger.Warn("store unhealthy", "error", err)
			writeError(w, http.StatusServiceUnavailable, "store unreachable")
			return
		}
	}
	if s.queue != nil {
		if err := s.queue.Ping(r.Context()); err != nil {
			s.logger.Warn("queue unhealthy", "error", err)
			writeError(w, http.StatusServiceUnavailable, "queue unreachable")
			return
		}
	}
	writeJSON(w, http.StatusOK, map[string]string{"status": "ok"})
}
