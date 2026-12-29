package api

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/KiarashAhmadi/spanner-swarm-retcon/controlplane/internal/dashboard"
	"github.com/KiarashAhmadi/spanner-swarm-retcon/controlplane/internal/store"
)

type fakeAlertsService struct {
	lastFilter dashboard.AlertFilter
	resp       *dashboard.AlertList
	err        error
}

func (f *fakeAlertsService) ListAlerts(_ context.Context, filter dashboard.AlertFilter) (*dashboard.AlertList, error) {
	f.lastFilter = filter
	if f.err != nil {
		return nil, f.err
	}
	return f.resp, nil
}

func TestM7_2_I6_I12_AlertsEndpoint_ListFilterPaginationAndValidation(t *testing.T) {
	now := time.Date(2026, 12, 27, 2, 0, 0, 0, time.UTC)
	svc := &fakeAlertsService{
		resp: &dashboard.AlertList{
			Alerts: []dashboard.AlertSummary{{
				AlertID:        "a1",
				Kind:           store.AlertKindQuarantinedRowMutated,
				Severity:       store.AlertSeverityHigh,
				Table:          "Entities",
				RowKey:         `["e1"]`,
				CommitTs:       &now,
				IncidentID:     "inc-1",
				TransactionTag: "erp-sync",
				Source:         "detector",
				Detail:         map[string]any{"trusted_tag": true},
				CreatedAt:      now,
			}},
			HasMore:    true,
			NextOffset: 11,
		},
	}

	srv := NewServer(nil, WithAlerts(svc))

	req := httptest.NewRequest(http.MethodGet, "/v1/alerts?kind=QUARANTINED_ROW_MUTATED_EXTERNALLY&limit=1&offset=10", nil)
	rec := httptest.NewRecorder()
	srv.ServeHTTP(rec, req)

	if rec.Code != http.StatusOK {
		t.Fatalf("GET /v1/alerts status = %d, want 200: %s", rec.Code, rec.Body.String())
	}
	if svc.lastFilter.Kind != store.AlertKindQuarantinedRowMutated || svc.lastFilter.Page.Limit != 1 || svc.lastFilter.Page.Offset != 10 {
		t.Fatalf("unexpected filter forwarded: %+v", svc.lastFilter)
	}
	var got dashboard.AlertList
	if err := json.Unmarshal(rec.Body.Bytes(), &got); err != nil {
		t.Fatalf("decode response: %v", err)
	}
	if len(got.Alerts) != 1 || got.Alerts[0].AlertID != "a1" || got.Alerts[0].TransactionTag != "erp-sync" || !got.HasMore || got.NextOffset != 11 {
		t.Fatalf("unexpected body: %+v", got)
	}

	// GUARD_BREACH kind -> 200
	recGuard := httptest.NewRecorder()
	srv.ServeHTTP(recGuard, httptest.NewRequest(http.MethodGet, "/v1/alerts?kind=GUARD_BREACH", nil))
	if recGuard.Code != http.StatusOK {
		t.Fatalf("GET /v1/alerts?kind=GUARD_BREACH status = %d, want 200: %s", recGuard.Code, recGuard.Body.String())
	}
	if svc.lastFilter.Kind != store.AlertKindGuardBreach {
		t.Fatalf("guard kind filter forwarded = %q, want %q", svc.lastFilter.Kind, store.AlertKindGuardBreach)
	}

	// Invalid kind -> 400
	recBadKind := httptest.NewRecorder()
	srv.ServeHTTP(recBadKind, httptest.NewRequest(http.MethodGet, "/v1/alerts?kind=BOGUS", nil))
	if recBadKind.Code != http.StatusBadRequest {
		t.Fatalf("invalid kind status = %d, want 400", recBadKind.Code)
	}

	// Invalid limit -> 400
	recBadLimit := httptest.NewRecorder()
	srv.ServeHTTP(recBadLimit, httptest.NewRequest(http.MethodGet, "/v1/alerts?limit=-5", nil))
	if recBadLimit.Code != http.StatusBadRequest {
		t.Fatalf("invalid limit status = %d, want 400", recBadLimit.Code)
	}

	// POST /v1/alerts is not allowed (read-only endpoint, I6/I12)
	recPost := httptest.NewRecorder()
	srv.ServeHTTP(recPost, httptest.NewRequest(http.MethodPost, "/v1/alerts", nil))
	if recPost.Code == http.StatusOK {
		t.Fatalf("POST /v1/alerts must not succeed, got %d", recPost.Code)
	}
}
