package escrow

import (
	"context"
	"encoding/json"
	"errors"
	"sync"
	"testing"
	"time"
)

type fakeActionRow struct {
	actionID   string
	stepID     string
	actionType string
	payload    json.RawMessage
	status     string
	holdUntil  time.Time
	sendingAt  time.Time
	sentAt     time.Time
	acked      bool
}

type fakeStore struct {
	mu      sync.Mutex
	now     time.Time
	steps   map[string]string // stepID -> Status
	actions map[string]*fakeActionRow
	queue   []string
}

func newFakeStore(now time.Time) *fakeStore {
	return &fakeStore{
		now:     now,
		steps:   make(map[string]string),
		actions: make(map[string]*fakeActionRow),
	}
}

func (s *fakeStore) Receive(ctx context.Context, _ string, onAction func(ctx context.Context, actionID string) error) error {
	s.mu.Lock()
	ids := append([]string(nil), s.queue...)
	s.queue = nil
	s.mu.Unlock()

	for _, id := range ids {
		if ctx.Err() != nil {
			return ctx.Err()
		}
		if err := onAction(ctx, id); err != nil {
			return err
		}
	}
	<-ctx.Done()
	return ctx.Err()
}

func (s *fakeStore) ClaimAction(_ context.Context, actionID string) (*ClaimedAction, ClaimDecision, error) {
	s.mu.Lock()
	defer s.mu.Unlock()

	row, ok := s.actions[actionID]
	if !ok {
		return nil, ClaimSkipNotPending, nil
	}
	stepStatus := s.steps[row.stepID]
	dec := EvaluateClaim(row.status, stepStatus, row.holdUntil, s.now)
	if dec != ClaimProceed {
		return nil, dec, nil
	}
	row.status = "SENDING"
	row.sendingAt = s.now
	row.acked = true
	return &ClaimedAction{
		ActionID:   row.actionID,
		StepID:     row.stepID,
		ActionType: row.actionType,
		Payload:    row.payload,
		SendingAt:  row.sendingAt,
	}, ClaimProceed, nil
}

func (s *fakeStore) MarkSent(_ context.Context, actionID string) error {
	s.mu.Lock()
	defer s.mu.Unlock()

	row, ok := s.actions[actionID]
	if !ok {
		return errors.New("action not found")
	}
	next, setStatus, setSentAt := CompletionTransition(row.status)
	if setStatus {
		row.status = next
	}
	if setSentAt {
		row.sentAt = s.now
	}
	return nil
}

func (s *fakeStore) ListStuckSending(_ context.Context, olderThan time.Duration) ([]ClaimedAction, error) {
	s.mu.Lock()
	defer s.mu.Unlock()

	var out []ClaimedAction
	for _, row := range s.actions {
		if IsStuckSending(row.status, row.sendingAt, s.now, olderThan) {
			out = append(out, ClaimedAction{
				ActionID:   row.actionID,
				StepID:     row.stepID,
				ActionType: row.actionType,
				Payload:    row.payload,
				SendingAt:  row.sendingAt,
			})
		}
	}
	return out, nil
}

type recordingSink struct {
	mu       sync.Mutex
	requests []DispatchRequest
	hook     func(req DispatchRequest) error
}

func (r *recordingSink) Send(_ context.Context, req DispatchRequest) error {
	r.mu.Lock()
	r.requests = append(r.requests, req)
	hook := r.hook
	r.mu.Unlock()
	if hook != nil {
		return hook(req)
	}
	return nil
}

func TestI9_DispatcherHoldWindowAndCleanDispatch(t *testing.T) {
	now := time.Date(2026, 12, 25, 10, 0, 0, 0, time.UTC)
	st := newFakeStore(now)
	st.steps["step-1"] = "CLEAN"
	st.actions["act-1"] = &fakeActionRow{
		actionID:   "act-1",
		stepID:     "step-1",
		actionType: "dispatch_webhook",
		payload:    json.RawMessage(`{"amount":500}`),
		status:     "PENDING",
		holdUntil:  now.Add(30 * time.Second),
	}

	sink := &recordingSink{}
	d, err := NewDispatcher(st, sink, Config{})
	if err != nil {
		t.Fatalf("NewDispatcher: %v", err)
	}

	// Before hold window expires: must NOT claim or send.
	dec, err := d.ProcessAction(context.Background(), "act-1")
	if err != nil {
		t.Fatalf("ProcessAction early: %v", err)
	}
	if dec != ClaimSkipHoldNotExpired {
		t.Fatalf("early decision = %v, want ClaimSkipHoldNotExpired", dec)
	}
	if len(sink.requests) != 0 || st.actions["act-1"].status != "PENDING" || st.actions["act-1"].acked {
		t.Fatalf("action dispatched before hold window expired: %+v", st.actions["act-1"])
	}

	// Advance clock past hold window: must claim, ack, send, and mark SENT.
	st.now = now.Add(31 * time.Second)
	dec, err = d.ProcessAction(context.Background(), "act-1")
	if err != nil {
		t.Fatalf("ProcessAction ready: %v", err)
	}
	if dec != ClaimProceed {
		t.Fatalf("ready decision = %v, want ClaimProceed", dec)
	}
	if len(sink.requests) != 1 || sink.requests[0].ActionID != "act-1" {
		t.Fatalf("unexpected sink calls: %+v", sink.requests)
	}
	got := st.actions["act-1"]
	if got.status != "SENT" || !got.acked || got.sentAt.IsZero() {
		t.Fatalf("unexpected final action state: %+v", got)
	}
}

func TestI9_DispatcherQuarantinedNeverSent(t *testing.T) {
	now := time.Date(2026, 12, 25, 10, 0, 0, 0, time.UTC)
	st := newFakeStore(now)
	st.steps["step-bad"] = "QUARANTINED"
	st.actions["act-bad"] = &fakeActionRow{
		actionID:   "act-bad",
		stepID:     "step-bad",
		actionType: "dispatch_webhook",
		payload:    json.RawMessage(`{}`),
		status:     "PENDING",
		holdUntil:  now.Add(-time.Minute),
	}

	sink := &recordingSink{}
	d, _ := NewDispatcher(st, sink, Config{})

	dec, err := d.ProcessAction(context.Background(), "act-bad")
	if err != nil {
		t.Fatalf("ProcessAction: %v", err)
	}
	if dec != ClaimSkipQuarantined {
		t.Fatalf("decision = %v, want ClaimSkipQuarantined", dec)
	}
	if len(sink.requests) != 0 {
		t.Fatalf("quarantined action was sent: %+v", sink.requests)
	}
	if st.actions["act-bad"].acked {
		t.Fatal("dispatcher should not ack quarantined PENDING action (containment deletes it)")
	}
}

func TestI9_DispatcherQuarantineDuringSendingPreservesCompensationRequired(t *testing.T) {
	now := time.Date(2026, 12, 25, 10, 0, 0, 0, time.UTC)
	st := newFakeStore(now)
	st.steps["step-race"] = "CLEAN"
	st.actions["act-race"] = &fakeActionRow{
		actionID:   "act-race",
		stepID:     "step-race",
		actionType: "dispatch_webhook",
		payload:    json.RawMessage(`{"webhook":"w1"}`),
		status:     "PENDING",
		holdUntil:  now.Add(-time.Second),
	}

	// Simulate containment landing while the external HTTP call is in flight.
	sink := &recordingSink{
		hook: func(_ DispatchRequest) error {
			st.mu.Lock()
			st.steps["step-race"] = "QUARANTINED"
			st.actions["act-race"].status = "COMPENSATION_REQUIRED"
			st.mu.Unlock()
			return nil
		},
	}

	d, _ := NewDispatcher(st, sink, Config{})
	dec, err := d.ProcessAction(context.Background(), "act-race")
	if err != nil {
		t.Fatalf("ProcessAction: %v", err)
	}
	if dec != ClaimProceed {
		t.Fatalf("decision = %v, want ClaimProceed", dec)
	}
	got := st.actions["act-race"]
	if got.status != "COMPENSATION_REQUIRED" {
		t.Fatalf("status = %q, want COMPENSATION_REQUIRED", got.status)
	}
	if got.sentAt.IsZero() {
		t.Fatal("expected SentAt to be recorded even when status is COMPENSATION_REQUIRED")
	}
}

func TestI9_DispatcherCrashRecoverySweeperResendsWithSameIdempotencyKey(t *testing.T) {
	now := time.Date(2026, 12, 25, 10, 0, 0, 0, time.UTC)
	st := newFakeStore(now)
	st.steps["step-crash"] = "CLEAN"
	st.actions["act-crash"] = &fakeActionRow{
		actionID:   "act-crash",
		stepID:     "step-crash",
		actionType: "dispatch_webhook",
		payload:    json.RawMessage(`{"webhook":"w2"}`),
		status:     "PENDING",
		holdUntil:  now.Add(-time.Second),
	}

	// First attempt fails (simulating crash/network failure between SENDING and sink).
	failFirst := true
	sink := &recordingSink{
		hook: func(_ DispatchRequest) error {
			if failFirst {
				failFirst = false
				return errors.New("simulated crash before response")
			}
			return nil
		},
	}
	d, _ := NewDispatcher(st, sink, Config{StuckThreshold: 30 * time.Second})

	if _, err := d.ProcessAction(context.Background(), "act-crash"); err == nil {
		t.Fatal("expected error from first send failure")
	}
	if st.actions["act-crash"].status != "SENDING" {
		t.Fatalf("status = %q, want SENDING", st.actions["act-crash"].status)
	}

	// Before threshold: sweeper must not re-send yet.
	st.now = now.Add(15 * time.Second)
	n, err := d.SweepStuck(context.Background())
	if err != nil || n != 0 {
		t.Fatalf("SweepStuck early = (%d, %v), want (0, nil)", n, err)
	}

	// After 30s threshold: sweeper re-sends with the exact same ActionID.
	st.now = now.Add(31 * time.Second)
	n, err = d.SweepStuck(context.Background())
	if err != nil || n != 1 {
		t.Fatalf("SweepStuck after threshold = (%d, %v), want (1, nil)", n, err)
	}
	if len(sink.requests) != 2 {
		t.Fatalf("expected 2 sink calls, got %d", len(sink.requests))
	}
	if sink.requests[0].ActionID != "act-crash" || sink.requests[1].ActionID != "act-crash" {
		t.Fatalf("expected identical ActionID (Idempotency-Key) on retry: %+v", sink.requests)
	}
	if st.actions["act-crash"].status != "SENT" || st.actions["act-crash"].sentAt.IsZero() {
		t.Fatalf("unexpected final state after sweep: %+v", st.actions["act-crash"])
	}
}
