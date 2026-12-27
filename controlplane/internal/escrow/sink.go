package escrow

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"os"
	"sync"
	"time"
)

// DispatchRequest is the payload sent to an external sink when an escrowed
// action is released or compensated. ActionID doubles as the external
// Idempotency-Key for primary dispatch (D10), while compensation deliveries set
// IdempotencyKey to "<ActionId>:compensation" along with IncidentID and SentAt (D23).
type DispatchRequest struct {
	ActionID       string          `json:"action_id"`
	ActionType     string          `json:"action_type"`
	StepID         string          `json:"step_id"`
	IncidentID     string          `json:"incident_id,omitempty"`
	Payload        json.RawMessage `json:"payload"`
	SentAt         *time.Time      `json:"sent_at,omitempty"`
	IdempotencyKey string          `json:"-"`
	IsCompensation bool            `json:"-"`
}

// EffectiveIdempotencyKey returns IdempotencyKey when explicitly populated
// (e.g. "<ActionId>:compensation"), falling back to ActionID.
func (r DispatchRequest) EffectiveIdempotencyKey() string {
	if r.IdempotencyKey != "" {
		return r.IdempotencyKey
	}
	return r.ActionID
}

func (r DispatchRequest) normalizedPayload() json.RawMessage {
	if len(bytes.TrimSpace(r.Payload)) == 0 {
		return json.RawMessage(`{}`)
	}
	return r.Payload
}

func (r DispatchRequest) marshalBody() ([]byte, error) {
	bodyReq := DispatchRequest{
		ActionID:   r.ActionID,
		ActionType: r.ActionType,
		StepID:     r.StepID,
		IncidentID: r.IncidentID,
		Payload:    r.normalizedPayload(),
	}
	if r.SentAt != nil {
		utc := r.SentAt.UTC()
		bodyReq.SentAt = &utc
	}
	return json.Marshal(bodyReq)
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
	IncidentID     string          `json:"incident_id,omitempty"`
	Payload        json.RawMessage `json:"payload"`
	SentAt         *time.Time      `json:"sent_at,omitempty"`
	DispatchedAt   time.Time       `json:"dispatched_at"`
}

// Send formats req as structured JSON and writes one line to the configured writer.
func (s *LogSink) Send(_ context.Context, req DispatchRequest) error {
	event := "escrow_action_dispatched"
	if req.IsCompensation {
		event = "escrow_action_compensated"
	}
	var sentAt *time.Time
	if req.SentAt != nil {
		utc := req.SentAt.UTC()
		sentAt = &utc
	}
	entry := logEntry{
		Event:          event,
		IdempotencyKey: req.EffectiveIdempotencyKey(),
		ActionID:       req.ActionID,
		ActionType:     req.ActionType,
		StepID:         req.StepID,
		IncidentID:     req.IncidentID,
		Payload:        req.normalizedPayload(),
		SentAt:         sentAt,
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
