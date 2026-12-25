package escrow

import (
	"bytes"
	"context"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"
)

func TestI9_EvaluateClaimGate(t *testing.T) {
	now := time.Date(2026, 12, 25, 10, 0, 0, 0, time.UTC)

	tests := []struct {
		name         string
		actionStatus string
		stepStatus   string
		holdUntil    time.Time
		want         ClaimDecision
	}{
		{
			name:         "clean pending action after hold window proceeds",
			actionStatus: "PENDING",
			stepStatus:   "CLEAN",
			holdUntil:    now.Add(-time.Second),
			want:         ClaimProceed,
		},
		{
			name:         "exact hold window boundary proceeds",
			actionStatus: "PENDING",
			stepStatus:   "CLEAN",
			holdUntil:    now,
			want:         ClaimProceed,
		},
		{
			name:         "hold window still active is skipped",
			actionStatus: "PENDING",
			stepStatus:   "CLEAN",
			holdUntil:    now.Add(time.Second),
			want:         ClaimSkipHoldNotExpired,
		},
		{
			name:         "quarantined source step is never sent",
			actionStatus: "PENDING",
			stepStatus:   "QUARANTINED",
			holdUntil:    now.Add(-time.Minute),
			want:         ClaimSkipQuarantined,
		},
		{
			name:         "already cancelled action is skipped",
			actionStatus: "CANCELLED",
			stepStatus:   "CLEAN",
			holdUntil:    now.Add(-time.Minute),
			want:         ClaimSkipNotPending,
		},
		{
			name:         "already sending action is skipped",
			actionStatus: "SENDING",
			stepStatus:   "CLEAN",
			holdUntil:    now.Add(-time.Minute),
			want:         ClaimSkipNotPending,
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			got := EvaluateClaim(tc.actionStatus, tc.stepStatus, tc.holdUntil, now)
			if got != tc.want {
				t.Fatalf("EvaluateClaim(%q, %q, %v, %v) = %v, want %v",
					tc.actionStatus, tc.stepStatus, tc.holdUntil, now, got, tc.want)
			}
		})
	}
}

func TestI9_CompletionTransition(t *testing.T) {
	next, setStatus, setSentAt := CompletionTransition("SENDING")
	if next != "SENT" || !setStatus || !setSentAt {
		t.Fatalf("SENDING transition = (%q, %v, %v), want (SENT, true, true)", next, setStatus, setSentAt)
	}

	next, setStatus, setSentAt = CompletionTransition("COMPENSATION_REQUIRED")
	if next != "COMPENSATION_REQUIRED" || setStatus || !setSentAt {
		t.Fatalf("COMPENSATION_REQUIRED transition = (%q, %v, %v), want (COMPENSATION_REQUIRED, false, true)", next, setStatus, setSentAt)
	}

	next, setStatus, setSentAt = CompletionTransition("SENT")
	if next != "SENT" || setStatus || setSentAt {
		t.Fatalf("SENT transition = (%q, %v, %v), want (SENT, false, false)", next, setStatus, setSentAt)
	}
}

func TestI9_IsStuckSending(t *testing.T) {
	now := time.Date(2026, 12, 25, 10, 0, 30, 0, time.UTC)

	if !IsStuckSending("SENDING", now.Add(-30*time.Second), now, DefaultStuckThreshold) {
		t.Fatal("expected action at exact 30s threshold to be stuck")
	}
	if IsStuckSending("SENDING", now.Add(-29*time.Second), now, DefaultStuckThreshold) {
		t.Fatal("expected action under threshold not to be stuck")
	}
	if IsStuckSending("SENT", now.Add(-time.Minute), now, DefaultStuckThreshold) {
		t.Fatal("expected SENT action not to be stuck")
	}
	if IsStuckSending("SENDING", time.Time{}, now, DefaultStuckThreshold) {
		t.Fatal("expected zero SendingAt not to be stuck")
	}
}

func TestI9_HTTPSinkIdempotencyKeyAndBody(t *testing.T) {
	var gotHeader string
	var gotContentType string
	var gotBody DispatchRequest

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodPost {
			t.Errorf("method = %s, want POST", r.Method)
		}
		gotHeader = r.Header.Get("Idempotency-Key")
		gotContentType = r.Header.Get("Content-Type")
		raw, err := io.ReadAll(r.Body)
		if err != nil {
			t.Errorf("read body: %v", err)
		}
		if err := json.Unmarshal(raw, &gotBody); err != nil {
			t.Errorf("unmarshal body: %v", err)
		}
		w.WriteHeader(http.StatusAccepted)
	}))
	defer srv.Close()

	sink, err := NewHTTPSink(srv.URL, srv.Client())
	if err != nil {
		t.Fatalf("NewHTTPSink: %v", err)
	}
	req := DispatchRequest{
		ActionID:   "act-123",
		ActionType: "issue_refund",
		StepID:     "step-456",
		Payload:    json.RawMessage(`{"order_id":"o1","amount_cents":5000}`),
	}
	if err := sink.Send(context.Background(), req); err != nil {
		t.Fatalf("Send: %v", err)
	}

	if gotHeader != "act-123" {
		t.Fatalf("Idempotency-Key = %q, want act-123", gotHeader)
	}
	if gotContentType != "application/json" {
		t.Fatalf("Content-Type = %q, want application/json", gotContentType)
	}
	if gotBody.ActionID != "act-123" || gotBody.ActionType != "issue_refund" || gotBody.StepID != "step-456" {
		t.Fatalf("unexpected body: %+v", gotBody)
	}
	if string(gotBody.Payload) != `{"order_id":"o1","amount_cents":5000}` {
		t.Fatalf("unexpected payload: %s", string(gotBody.Payload))
	}
}

func TestI9_HTTPSinkNon2xxReturnsError(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusInternalServerError)
		_, _ = w.Write([]byte("downstream failure"))
	}))
	defer srv.Close()

	sink, err := NewHTTPSink(srv.URL, srv.Client())
	if err != nil {
		t.Fatalf("NewHTTPSink: %v", err)
	}
	if err := sink.Send(context.Background(), DispatchRequest{ActionID: "act-err"}); err == nil {
		t.Fatal("expected error for 500 response")
	}
}

func TestI9_LogSinkStructuredJSON(t *testing.T) {
	var buf bytes.Buffer
	sink := NewLogSink(&buf)
	sink.now = func() time.Time {
		return time.Date(2026, 12, 25, 12, 0, 0, 0, time.UTC)
	}

	err := sink.Send(context.Background(), DispatchRequest{
		ActionID:   "act-log-1",
		ActionType: "send_email",
		StepID:     "step-99",
		Payload:    json.RawMessage(`{"to":"user@example.com"}`),
	})
	if err != nil {
		t.Fatalf("Send: %v", err)
	}

	var parsed map[string]any
	if err := json.Unmarshal(buf.Bytes(), &parsed); err != nil {
		t.Fatalf("invalid json output %q: %v", buf.String(), err)
	}
	if parsed["action_id"] != "act-log-1" || parsed["idempotency_key"] != "act-log-1" {
		t.Fatalf("unexpected action_id / idempotency_key: %+v", parsed)
	}
	if parsed["action_type"] != "send_email" || parsed["step_id"] != "step-99" {
		t.Fatalf("unexpected fields: %+v", parsed)
	}
}
