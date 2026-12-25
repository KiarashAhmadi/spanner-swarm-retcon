package escrow

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"os"
	"sync"
	"time"
)

// DispatchRequest is the payload sent to an external sink when an escrowed
// action is released. ActionID doubles as the external Idempotency-Key (D10).
type DispatchRequest struct {
	ActionID   string          `json:"action_id"`
	ActionType string          `json:"action_type"`
	StepID     string          `json:"step_id"`
	Payload    json.RawMessage `json:"payload"`
}

// Sink delivers an escrowed action to an external system.
type Sink interface {
	Send(ctx context.Context, req DispatchRequest) error
}

// LogSink writes structured JSON lines for each dispatched action.
type LogSink struct {
	mu  sync.Mutex
	out io.Writer
	now func() time.Time
}

// NewLogSink returns a Sink that logs dispatched actions as JSON lines to out
// (defaulting to os.Stdout if out is nil).
func NewLogSink(out io.Writer) *LogSink {
	if out == nil {
		out = os.Stdout
	}
	return &LogSink{
		out: out,
		now: time.Now,
	}
}

type logEntry struct {
	Event          string          `json:"event"`
	IdempotencyKey string          `json:"idempotency_key"`
	ActionID       string          `json:"action_id"`
	ActionType     string          `json:"action_type"`
	StepID         string          `json:"step_id"`
	Payload        json.RawMessage `json:"payload"`
	DispatchedAt   time.Time       `json:"dispatched_at"`
}

// Send formats req as structured JSON and writes one line to the configured writer.
func (s *LogSink) Send(_ context.Context, req DispatchRequest) error {
	payload := req.Payload
	if len(bytes.TrimSpace(payload)) == 0 {
		payload = json.RawMessage(`{}`)
	}
	entry := logEntry{
		Event:          "escrow_action_dispatched",
		IdempotencyKey: req.ActionID,
		ActionID:       req.ActionID,
		ActionType:     req.ActionType,
		StepID:         req.StepID,
		Payload:        payload,
		DispatchedAt:   s.now().UTC(),
	}
	b, err := json.Marshal(entry)
	if err != nil {
		return fmt.Errorf("marshal log sink entry: %w", err)
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if _, err := s.out.Write(append(b, '\n')); err != nil {
		return fmt.Errorf("write log sink entry: %w", err)
	}
	return nil
}

// HTTPSink delivers actions via HTTP POST with an Idempotency-Key header.
type HTTPSink struct {
	url    string
	client *http.Client
}

// NewHTTPSink returns an HTTPSink posting to url. If client is nil, a default
// client with a 15-second timeout is used.
func NewHTTPSink(url string, client *http.Client) (*HTTPSink, error) {
	if url == "" {
		return nil, fmt.Errorf("http sink requires a non-empty target URL")
	}
	if client == nil {
		client = &http.Client{Timeout: 15 * time.Second}
	}
	return &HTTPSink{
		url:    url,
		client: client,
	}, nil
}

// Send posts req as JSON with header Idempotency-Key: <ActionID>.
func (s *HTTPSink) Send(ctx context.Context, req DispatchRequest) error {
	payload := req.Payload
	if len(bytes.TrimSpace(payload)) == 0 {
		payload = json.RawMessage(`{}`)
	}
	bodyReq := DispatchRequest{
		ActionID:   req.ActionID,
		ActionType: req.ActionType,
		StepID:     req.StepID,
		Payload:    payload,
	}
	body, err := json.Marshal(bodyReq)
	if err != nil {
		return fmt.Errorf("marshal dispatch request: %w", err)
	}
	httpReq, err := http.NewRequestWithContext(ctx, http.MethodPost, s.url, bytes.NewReader(body))
	if err != nil {
		return fmt.Errorf("build http request: %w", err)
	}
	httpReq.Header.Set("Content-Type", "application/json")
	httpReq.Header.Set("Idempotency-Key", req.ActionID)

	resp, err := s.client.Do(httpReq)
	if err != nil {
		return fmt.Errorf("http sink post failed: %w", err)
	}
	defer resp.Body.Close()

	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		msg, _ := io.ReadAll(io.LimitReader(resp.Body, 1024))
		return fmt.Errorf("http sink returned status %d: %s", resp.StatusCode, bytes.TrimSpace(msg))
	}
	_, _ = io.Copy(io.Discard, resp.Body)
	return nil
}
