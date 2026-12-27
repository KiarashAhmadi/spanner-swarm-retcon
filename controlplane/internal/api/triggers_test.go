package api

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/KiarashAhmadi/spanner-swarm-retcon/controlplane/internal/contain"
	"github.com/KiarashAhmadi/spanner-swarm-retcon/controlplane/internal/guard"
	"github.com/KiarashAhmadi/spanner-swarm-retcon/controlplane/internal/resolve"
)

type fakeTriggerService struct {
	lastReq guard.TriggerRequest
	resp    *guard.TriggerResponse
	err     error
}

func (f *fakeTriggerService) Trigger(_ context.Context, req guard.TriggerRequest) (*guard.TriggerResponse, error) {
	f.lastReq = req
	if f.err != nil {
		return nil, f.err
	}
	return f.resp, nil
}

func TestM7_4_I12_TriggersHTTP_AllLocatorsModesAndErrors(t *testing.T) {
	ft := &fakeTriggerService{}
	srv := NewServer(nil, WithTriggerService(ft))

	now := time.Date(2026, 12, 27, 4, 0, 0, 0, time.UTC)

	// 1. Direct step_id locator (contain mode).
	ft.resp = &guard.TriggerResponse{
		Source:    "refund-velocity",
		DedupeKey: "s1",
		StepID:    "s1",
		Mode:      "contain",
		AlertID:   "alert-1",
		FiredAt:   now,
		Incident:  &contain.Incident{IncidentID: "inc-1", Phase: "CONTAINED", Steps: 2},
	}
	rec := httptest.NewRecorder()
	srv.ServeHTTP(rec, httptest.NewRequest(http.MethodPost, "/v1/triggers",
		bytes.NewBufferString(`{"source":"refund-velocity","mode":"contain","step_id":"s1","reason":"spike"}`)))
	if rec.Code != http.StatusOK {
		t.Fatalf("step_id trigger status = %d, want 200: %s", rec.Code, rec.Body.String())
	}
	if ft.lastReq.StepID != "s1" || ft.lastReq.Source != "refund-velocity" || ft.lastReq.Mode != "contain" {
		t.Fatalf("unexpected decoded request: %+v", ft.lastReq)
	}
	var got guard.TriggerResponse
	if err := json.Unmarshal(rec.Body.Bytes(), &got); err != nil {
		t.Fatalf("decode response: %v", err)
	}
	if got.Incident == nil || got.Incident.IncidentID != "inc-1" {
		t.Fatalf("unexpected response body: %+v", got)
	}

	// 2. Conversation locator {agent_id, run_id, turn_seq} (preview mode, I12).
	ft.resp = &guard.TriggerResponse{
		Source:    "model-armor",
		DedupeKey: "ma-1",
		StepID:    "s2",
		Mode:      "preview",
		AlertID:   "alert-2",
		FiredAt:   now,
		Preview:   &resolve.PreviewResult{StepID: "s2", Steps: []string{"s2"}},
	}
	rec = httptest.NewRecorder()
	srv.ServeHTTP(rec, httptest.NewRequest(http.MethodPost, "/v1/triggers",
		bytes.NewBufferString(`{"source":"model-armor","mode":"preview","agent_id":"a1","run_id":"r1","turn_seq":0,"dedupe_key":"ma-1"}`)))
	if rec.Code != http.StatusOK {
		t.Fatalf("conversation trigger status = %d, want 200: %s", rec.Code, rec.Body.String())
	}
	if ft.lastReq.AgentID != "a1" || ft.lastReq.RunID != "r1" || ft.lastReq.TurnSeq == nil || *ft.lastReq.TurnSeq != 0 {
		t.Fatalf("unexpected conversation locator: %+v", ft.lastReq)
	}

	// 3. Row locator {table, row_key}.
	ft.resp = &guard.TriggerResponse{
		Source:    "fraud-detector",
		DedupeKey: "fraud-1",
		StepID:    "s3",
		Mode:      "contain",
		AlertID:   "alert-3",
		FiredAt:   now,
	}
	rec = httptest.NewRecorder()
	srv.ServeHTTP(rec, httptest.NewRequest(http.MethodPost, "/v1/triggers",
		bytes.NewBufferString(`{"source":"fraud-detector","mode":"contain","table":"Orders","row_key":"[\"o1\"]","dedupe_key":"fraud-1"}`)))
	if rec.Code != http.StatusOK {
		t.Fatalf("row locator trigger status = %d, want 200: %s", rec.Code, rec.Body.String())
	}
	if ft.lastReq.Table != "Orders" || ft.lastReq.RowKey != `["o1"]` {
		t.Fatalf("unexpected row locator: %+v", ft.lastReq)
	}

	// 4. Error status mapping.
	errCases := []struct {
		name       string
		body       string
		serviceErr error
		wantStatus int
	}{
		{"malformed json", `{bad`, nil, http.StatusBadRequest},
		{"invalid input", `{"source":""}`, fmt.Errorf("%w: source required", guard.ErrInvalidInput), http.StatusBadRequest},
		{"step not found", `{"source":"s","mode":"contain","step_id":"x"}`, guard.ErrStepNotFound, http.StatusNotFound},
		{"contain step not found", `{"source":"s","mode":"contain","step_id":"x"}`, contain.ErrStepNotFound, http.StatusNotFound},
		{"internal error", `{"source":"s","mode":"contain","step_id":"x"}`, errors.New("spanner boom"), http.StatusInternalServerError},
	}
	for _, tc := range errCases {
		ft.err = tc.serviceErr
		rec = httptest.NewRecorder()
		srv.ServeHTTP(rec, httptest.NewRequest(http.MethodPost, "/v1/triggers", bytes.NewBufferString(tc.body)))
		if rec.Code != tc.wantStatus {
			t.Errorf("%s: status = %d, want %d (body=%s)", tc.name, rec.Code, tc.wantStatus, rec.Body.String())
		}
	}
}
