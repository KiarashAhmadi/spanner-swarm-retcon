package api

import (
	"bytes"
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/KiarashAhmadi/spanner-swarm-retcon/controlplane/internal/escrow"
)

type fakeActionsService struct {
	lastFilter escrow.ActionFilter
	actions    map[string]*escrow.ActionRecord
}

func (f *fakeActionsService) ListActions(_ context.Context, filter escrow.ActionFilter) (*escrow.ActionList, error) {
	f.lastFilter = filter
	out := make([]escrow.ActionRecord, 0, len(f.actions))
	for _, a := range f.actions {
		if filter.ApprovalStatus != "" && a.ApprovalStatus != filter.ApprovalStatus {
			continue
		}
		if filter.Status != "" && a.Status != filter.Status {
			continue
		}
		out = append(out, *a)
	}
	return &escrow.ActionList{
		Actions:    out,
		HasMore:    false,
		NextOffset: filter.Offset + len(out),
	}, nil
}

func (f *fakeActionsService) DecideApproval(_ context.Context, actionID string, req escrow.ApprovalDecisionRequest) (*escrow.ActionRecord, error) {
	if req.Decision != "approve" && req.Decision != "reject" {
		return nil, escrow.ErrInvalidInput
	}
	if req.DecidedBy == "" {
		return nil, escrow.ErrInvalidInput
	}
	rec, ok := f.actions[actionID]
	if !ok {
		return nil, escrow.ErrActionNotFound
	}
	if rec.ApprovalStatus != escrow.ApprovalStatusRequired {
		return nil, escrow.ErrActionConflict
	}
	now := time.Date(2026, 12, 27, 12, 0, 0, 0, time.UTC)
	rec.ApprovedBy = req.DecidedBy
	rec.ApprovedAt = &now
	if req.Decision == "approve" {
		rec.ApprovalStatus = escrow.ApprovalStatusApproved
	} else {
		rec.ApprovalStatus = escrow.ApprovalStatusRejected
		rec.Status = "CANCELLED"
	}
	cp := *rec
	return &cp, nil
}

func TestI9_API_ListActionsAndApproval(t *testing.T) {
	now := time.Date(2026, 12, 27, 10, 0, 0, 0, time.UTC)
	svc := &fakeActionsService{
		actions: map[string]*escrow.ActionRecord{
			"act-1": {
				ActionID:       "act-1",
				StepID:         "step-1",
				ActionType:     "refund.issue",
				Status:         "PENDING",
				ApprovalStatus: escrow.ApprovalStatusRequired,
				HoldUntil:      now.Add(time.Hour),
				CreatedAt:      now,
				Payload:        map[string]any{"amount": 1500},
			},
			"act-2": {
				ActionID:       "act-2",
				StepID:         "step-2",
				ActionType:     "refund.issue",
				Status:         "PENDING",
				ApprovalStatus: escrow.ApprovalStatusRequired,
				HoldUntil:      now.Add(time.Hour),
				CreatedAt:      now,
				Payload:        map[string]any{"amount": 2500},
			},
		},
	}
	srv := newBaseServer(WithActions(svc))

	// GET /v1/actions with valid filter
	rec := httptest.NewRecorder()
	srv.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/v1/actions?approval_status=REQUIRED&status=PENDING&limit=10&offset=0", nil))
	if rec.Code != http.StatusOK {
		t.Fatalf("GET /v1/actions status = %d, want 200: %s", rec.Code, rec.Body.String())
	}
	var list escrow.ActionList
	if err := json.Unmarshal(rec.Body.Bytes(), &list); err != nil {
		t.Fatalf("decode ActionList: %v", err)
	}
	if len(list.Actions) != 2 {
		t.Fatalf("got %d actions, want 2", len(list.Actions))
	}

	// GET /v1/actions invalid query params -> 400
	rec = httptest.NewRecorder()
	srv.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/v1/actions?approval_status=BOGUS", nil))
	if rec.Code != http.StatusBadRequest {
		t.Fatalf("invalid approval_status status = %d, want 400", rec.Code)
	}
	rec = httptest.NewRecorder()
	srv.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/v1/actions?limit=0", nil))
	if rec.Code != http.StatusBadRequest {
		t.Fatalf("invalid limit status = %d, want 400", rec.Code)
	}

	// POST /v1/actions/{id}/approval approve -> 200
	rec = httptest.NewRecorder()
	srv.ServeHTTP(rec, httptest.NewRequest(http.MethodPost, "/v1/actions/act-1/approval", bytes.NewBufferString(`{"decision":"approve","decided_by":"op@example.com"}`)))
	if rec.Code != http.StatusOK {
		t.Fatalf("POST approve status = %d, want 200: %s", rec.Code, rec.Body.String())
	}
	var approved escrow.ActionRecord
	if err := json.Unmarshal(rec.Body.Bytes(), &approved); err != nil {
		t.Fatalf("decode approved action: %v", err)
	}
	if approved.ApprovalStatus != escrow.ApprovalStatusApproved || approved.ApprovedBy != "op@example.com" || approved.Status != "PENDING" {
		t.Fatalf("unexpected approved record: %+v", approved)
	}

	// Second approval on already-approved action -> 409 Conflict
	rec = httptest.NewRecorder()
	srv.ServeHTTP(rec, httptest.NewRequest(http.MethodPost, "/v1/actions/act-1/approval", bytes.NewBufferString(`{"decision":"approve","decided_by":"op@example.com"}`)))
	if rec.Code != http.StatusConflict {
		t.Fatalf("duplicate approval status = %d, want 409", rec.Code)
	}

	// Reject -> 200 with CANCELLED + REJECTED
	rec = httptest.NewRecorder()
	srv.ServeHTTP(rec, httptest.NewRequest(http.MethodPost, "/v1/actions/act-2/approval", bytes.NewBufferString(`{"decision":"reject","decided_by":"op@example.com"}`)))
	if rec.Code != http.StatusOK {
		t.Fatalf("POST reject status = %d, want 200: %s", rec.Code, rec.Body.String())
	}
	var rejected escrow.ActionRecord
	if err := json.Unmarshal(rec.Body.Bytes(), &rejected); err != nil {
		t.Fatalf("decode rejected action: %v", err)
	}
	if rejected.ApprovalStatus != escrow.ApprovalStatusRejected || rejected.Status != "CANCELLED" {
		t.Fatalf("unexpected rejected record: %+v", rejected)
	}

	// Missing action -> 404
	rec = httptest.NewRecorder()
	srv.ServeHTTP(rec, httptest.NewRequest(http.MethodPost, "/v1/actions/missing/approval", bytes.NewBufferString(`{"decision":"approve","decided_by":"op@example.com"}`)))
	if rec.Code != http.StatusNotFound {
		t.Fatalf("missing action status = %d, want 404", rec.Code)
	}

	// Invalid decision -> 400
	rec = httptest.NewRecorder()
	srv.ServeHTTP(rec, httptest.NewRequest(http.MethodPost, "/v1/actions/act-1/approval", bytes.NewBufferString(`{"decision":"maybe","decided_by":"op@example.com"}`)))
	if rec.Code != http.StatusBadRequest {
		t.Fatalf("invalid decision status = %d, want 400", rec.Code)
	}
}
