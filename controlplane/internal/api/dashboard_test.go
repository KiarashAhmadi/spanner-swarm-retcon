package api

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/KiarashAhmadi/spanner-swarm-retcon/controlplane/internal/contain"
	"github.com/KiarashAhmadi/spanner-swarm-retcon/controlplane/internal/dashboard"
	"github.com/KiarashAhmadi/spanner-swarm-retcon/controlplane/internal/store"
)

type fakeDashboard struct {
	overviewErr   error
	lastTable     string
	lastIncFilter dashboard.IncidentFilter
	lastStepFilt  dashboard.StepFilter
	lastLinOpts   dashboard.LineageOptions
	lastRowFilt   dashboard.TableRowFilter
	lastHistoryRK string
	lastDiffRK    string
	lastDiffTs    time.Time
}

func (f *fakeDashboard) GetOverview(_ context.Context) (*dashboard.Overview, error) {
	if f.overviewErr != nil {
		return nil, f.overviewErr
	}
	return &dashboard.Overview{
		AsOf:             time.Date(2026, 12, 26, 12, 0, 0, 0, time.UTC),
		IncidentsByPhase: map[string]int64{store.IncidentPhaseContained: 1},
	}, nil
}

func (f *fakeDashboard) ListIncidents(_ context.Context, filter dashboard.IncidentFilter) (*dashboard.IncidentList, error) {
	f.lastIncFilter = filter
	return &dashboard.IncidentList{
		Incidents: []dashboard.IncidentSummary{{
			Incident:    contain.Incident{IncidentID: "inc-1", Phase: store.IncidentPhaseContained, Steps: 3},
			OpenReviews: 1,
		}},
		HasMore:    false,
		NextOffset: 1,
	}, nil
}

func (f *fakeDashboard) ListSteps(_ context.Context, filter dashboard.StepFilter) (*dashboard.StepList, error) {
	f.lastStepFilt = filter
	return &dashboard.StepList{Steps: []dashboard.StepSummary{}, HasMore: false, NextOffset: filter.Page.Offset}, nil
}

func (f *fakeDashboard) GetStep(_ context.Context, stepID string) (*dashboard.StepDetail, error) {
	if stepID == "missing" {
		return nil, dashboard.ErrStepNotFound
	}
	return &dashboard.StepDetail{
		Step:        dashboard.StepSummary{StepID: stepID, AgentID: "a1", Status: store.StepStatusClean},
		NextStepIDs: []string{},
		Inputs:      []dashboard.StepInput{},
		Scopes:      []dashboard.StepScope{},
		Writes:      []dashboard.StepWrite{},
		Handoffs:    []dashboard.HandoffSummary{},
	}, nil
}

func (f *fakeDashboard) GetLineage(_ context.Context, stepID string, opts dashboard.LineageOptions) (*dashboard.LineageGraph, error) {
	f.lastLinOpts = opts
	if stepID == "missing" {
		return nil, dashboard.ErrStepNotFound
	}
	return &dashboard.LineageGraph{
		RootStepID: stepID,
		Direction:  opts.Direction,
		Nodes:      []dashboard.LineageNode{},
		Edges:      []dashboard.LineageEdge{},
		Rows:       []dashboard.LineageRow{},
		Handoffs:   []dashboard.HandoffSummary{},
	}, nil
}

func (f *fakeDashboard) ListTables(_ context.Context) (*dashboard.TableList, error) {
	return &dashboard.TableList{Tables: []dashboard.TableInfo{}}, nil
}

func (f *fakeDashboard) ListTableRows(_ context.Context, tableName string, filter dashboard.TableRowFilter) (*dashboard.TableRowList, error) {
	f.lastTable = tableName
	f.lastRowFilt = filter
	if tableName == "retcon.AgentSteps" || tableName == "AgentSteps" {
		return nil, dashboard.ErrTableNotFound
	}
	return &dashboard.TableRowList{
		Table:       tableName,
		PrimaryKeys: []string{"EntityId"},
		Columns:     []dashboard.TableColumn{},
		Rows:        []dashboard.TableRow{},
		HasMore:     false,
		NextOffset:  filter.Page.Offset,
	}, nil
}

func (f *fakeDashboard) GetTableRowHistory(_ context.Context, tableName, rowKey string) (*dashboard.RowHistory, error) {
	f.lastHistoryRK = rowKey
	if tableName == "Missing" {
		return nil, dashboard.ErrTableNotFound
	}
	if rowKey == "bad" {
		return nil, dashboard.ErrInvalidInput
	}
	return &dashboard.RowHistory{
		Table:               tableName,
		RowKey:              rowKey,
		QuarantineIntervals: []dashboard.QuarantineInterval{},
		Writes:              []dashboard.RowWriteHistoryEntry{},
	}, nil
}

func (f *fakeDashboard) GetTableRowDiff(_ context.Context, tableName, rowKey string, commitTs time.Time) (*dashboard.RowDiff, error) {
	f.lastDiffRK = rowKey
	f.lastDiffTs = commitTs
	if tableName == "Missing" {
		return nil, dashboard.ErrTableNotFound
	}
	return &dashboard.RowDiff{
		Table:            tableName,
		RowKey:           rowKey,
		CommitTs:         commitTs,
		RetentionExpired: true,
		Before:           nil,
		After:            nil,
		ChangedColumns:   []string{},
	}, nil
}

func TestDashboardAPI_NilClientDoesNotRegisterRoutes(t *testing.T) {
	srv := NewServer(nil)
	rec := httptest.NewRecorder()
	srv.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/v1/overview", nil))
	if rec.Code != http.StatusNotFound {
		t.Fatalf("GET /v1/overview without client or WithDashboard = %d, want 404", rec.Code)
	}
}

func TestI6_I12_DashboardReadOnly_NoMutationRoutesAndAllHandlers(t *testing.T) {
	fd := &fakeDashboard{}
	srv := NewServer(nil, WithDashboard(fd))

	// Existing core route still works alongside GET /v1/incidents.
	rec := httptest.NewRecorder()
	srv.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/health", nil))
	if rec.Code != http.StatusOK {
		t.Fatalf("GET /health = %d, want 200", rec.Code)
	}

	// No mutation methods on new dashboard routes.
	for _, tc := range []struct{ method, path string }{
		{http.MethodPost, "/v1/overview"},
		{http.MethodDelete, "/v1/incidents"},
		{http.MethodPost, "/v1/steps"},
		{http.MethodPut, "/v1/steps/s1"},
		{http.MethodPost, "/v1/lineage/s1"},
		{http.MethodPost, "/v1/tables"},
		{http.MethodPost, "/v1/tables/Entities/rows"},
		{http.MethodDelete, "/v1/tables/Entities/history"},
		{http.MethodPatch, "/v1/tables/Entities/diff"},
	} {
		rec = httptest.NewRecorder()
		srv.ServeHTTP(rec, httptest.NewRequest(tc.method, tc.path, nil))
		if rec.Code != http.StatusMethodNotAllowed && rec.Code != http.StatusNotFound {
			t.Fatalf("%s %s = %d, want 405 or 404", tc.method, tc.path, rec.Code)
		}
	}

	// 1. GET /v1/overview -> 200 with no null values and without removed drift/partition fields.
	rec = httptest.NewRecorder()
	srv.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/v1/overview", nil))
	if rec.Code != http.StatusOK {
		t.Fatalf("GET /v1/overview = %d: %s", rec.Code, rec.Body.String())
	}
	if strings.Contains(rec.Body.String(), "null") {
		t.Fatalf("overview JSON must not contain null values: %s", rec.Body.String())
	}
	var ovRaw map[string]json.RawMessage
	if err := json.Unmarshal(rec.Body.Bytes(), &ovRaw); err != nil {
		t.Fatalf("decode overview JSON: %v", err)
	}
	for _, removed := range []string{"total_drift_events", "recent_drift", "partitions"} {
		if _, exists := ovRaw[removed]; exists {
			t.Fatalf("overview JSON must omit removed field %q: %s", removed, rec.Body.String())
		}
	}

	// 2. GET /v1/incidents (valid + limit clamped + invalid phase/limit/offset).
	rec = httptest.NewRecorder()
	srv.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/v1/incidents?phase=CONTAINED&limit=500&offset=5", nil))
	if rec.Code != http.StatusOK {
		t.Fatalf("GET /v1/incidents = %d: %s", rec.Code, rec.Body.String())
	}
	if fd.lastIncFilter.Phase != "CONTAINED" || fd.lastIncFilter.Page.Limit != 200 || fd.lastIncFilter.Page.Offset != 5 {
		t.Fatalf("unexpected incident filter: %+v", fd.lastIncFilter)
	}
	for _, bad := range []string{"/v1/incidents?phase=NOPE", "/v1/incidents?limit=0", "/v1/incidents?limit=abc", "/v1/incidents?offset=-1"} {
		rec = httptest.NewRecorder()
		srv.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, bad, nil))
		if rec.Code != http.StatusBadRequest {
			t.Fatalf("GET %s = %d, want 400", bad, rec.Code)
		}
	}

	// 3. GET /v1/steps.
	rec = httptest.NewRecorder()
	srv.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/v1/steps?agent_id=a1&run_id=r1&kind=AGENT&status=CLEAN&incident_id=i1", nil))
	if rec.Code != http.StatusOK {
		t.Fatalf("GET /v1/steps = %d: %s", rec.Code, rec.Body.String())
	}
	if fd.lastStepFilt.AgentID != "a1" || fd.lastStepFilt.RunID != "r1" || fd.lastStepFilt.Kind != "AGENT" ||
		fd.lastStepFilt.Status != "CLEAN" || fd.lastStepFilt.IncidentID != "i1" || fd.lastStepFilt.Page.Limit != 50 {
		t.Fatalf("unexpected step filter: %+v", fd.lastStepFilt)
	}
	for _, bad := range []string{"/v1/steps?kind=BAD", "/v1/steps?status=BAD"} {
		rec = httptest.NewRecorder()
		srv.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, bad, nil))
		if rec.Code != http.StatusBadRequest {
			t.Fatalf("GET %s = %d, want 400", bad, rec.Code)
		}
	}

	// 4. GET /v1/steps/{id}.
	rec = httptest.NewRecorder()
	srv.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/v1/steps/s1", nil))
	if rec.Code != http.StatusOK || strings.Contains(rec.Body.String(), "null") {
		t.Fatalf("GET /v1/steps/s1 = %d: %s", rec.Code, rec.Body.String())
	}
	rec = httptest.NewRecorder()
	srv.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/v1/steps/missing", nil))
	if rec.Code != http.StatusNotFound {
		t.Fatalf("GET /v1/steps/missing = %d, want 404", rec.Code)
	}

	// 5. GET /v1/lineage/{step_id}.
	rec = httptest.NewRecorder()
	srv.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/v1/lineage/s1?direction=forward&max_depth=0&max_nodes=999", nil))
	if rec.Code != http.StatusOK {
		t.Fatalf("GET /v1/lineage/s1 = %d: %s", rec.Code, rec.Body.String())
	}
	if fd.lastLinOpts.Direction != "forward" || fd.lastLinOpts.MaxDepth != 0 || !fd.lastLinOpts.HasMaxDepth || fd.lastLinOpts.MaxNodes != 500 {
		t.Fatalf("unexpected lineage opts: %+v", fd.lastLinOpts)
	}
	rec = httptest.NewRecorder()
	srv.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/v1/lineage/missing", nil))
	if rec.Code != http.StatusNotFound {
		t.Fatalf("GET /v1/lineage/missing = %d, want 404", rec.Code)
	}
	for _, bad := range []string{"/v1/lineage/s1?direction=bad", "/v1/lineage/s1?max_depth=-1", "/v1/lineage/s1?max_depth=x", "/v1/lineage/s1?max_nodes=0"} {
		rec = httptest.NewRecorder()
		srv.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, bad, nil))
		if rec.Code != http.StatusBadRequest {
			t.Fatalf("GET %s = %d, want 400", bad, rec.Code)
		}
	}

	// 6. GET /v1/tables.
	rec = httptest.NewRecorder()
	srv.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/v1/tables", nil))
	if rec.Code != http.StatusOK || strings.TrimSpace(rec.Body.String()) != `{"tables":[]}` {
		t.Fatalf("GET /v1/tables = %d: %s", rec.Code, rec.Body.String())
	}

	// 7. GET /v1/tables/{table}/rows (including named-schema table app.Assets).
	rec = httptest.NewRecorder()
	srv.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/v1/tables/Entities/rows?pk=e42&step_id=s1&quarantined=true&limit=10", nil))
	if rec.Code != http.StatusOK {
		t.Fatalf("GET /v1/tables/Entities/rows = %d: %s", rec.Code, rec.Body.String())
	}
	if fd.lastTable != "Entities" || fd.lastRowFilt.PK != "e42" || fd.lastRowFilt.StepID != "s1" || fd.lastRowFilt.Quarantined == nil || !*fd.lastRowFilt.Quarantined {
		t.Fatalf("unexpected row filter: table=%q filter=%+v", fd.lastTable, fd.lastRowFilt)
	}
	rec = httptest.NewRecorder()
	srv.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/v1/tables/app.Assets/rows?pk=a1", nil))
	if rec.Code != http.StatusOK || fd.lastTable != "app.Assets" {
		t.Fatalf("GET /v1/tables/app.Assets/rows = %d table=%q: %s", rec.Code, fd.lastTable, rec.Body.String())
	}
	rec = httptest.NewRecorder()
	srv.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/v1/tables/Entities/rows?quarantined=maybe", nil))
	if rec.Code != http.StatusBadRequest {
		t.Fatalf("invalid quarantined = %d, want 400", rec.Code)
	}
	rec = httptest.NewRecorder()
	srv.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/v1/tables/retcon.AgentSteps/rows", nil))
	if rec.Code != http.StatusNotFound {
		t.Fatalf("internal table retcon.AgentSteps = %d, want 404", rec.Code)
	}

	// 8. GET /v1/tables/{table}/history.
	rec = httptest.NewRecorder()
	srv.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, `/v1/tables/Entities/history?row_key=%5B%22e42%22%5D`, nil))
	if rec.Code != http.StatusOK || fd.lastHistoryRK != `["e42"]` {
		t.Fatalf("GET history = %d rk=%q body=%s", rec.Code, fd.lastHistoryRK, rec.Body.String())
	}
	rec = httptest.NewRecorder()
	srv.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/v1/tables/Entities/history", nil))
	if rec.Code != http.StatusBadRequest {
		t.Fatalf("missing row_key = %d, want 400", rec.Code)
	}
	rec = httptest.NewRecorder()
	srv.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/v1/tables/Entities/history?row_key=bad", nil))
	if rec.Code != http.StatusBadRequest {
		t.Fatalf("bad row_key = %d, want 400", rec.Code)
	}

	// 9. GET /v1/tables/{table}/diff.
	rec = httptest.NewRecorder()
	srv.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, `/v1/tables/Entities/diff?row_key=%5B%22e42%22%5D&commit_ts=2026-12-26T12:00:00.5Z`, nil))
	if rec.Code != http.StatusOK {
		t.Fatalf("GET diff = %d: %s", rec.Code, rec.Body.String())
	}
	var diff map[string]any
	if err := json.Unmarshal(rec.Body.Bytes(), &diff); err != nil {
		t.Fatalf("decode diff: %v", err)
	}
	if _, hasBefore := diff["before"]; !hasBefore || diff["before"] != nil {
		t.Fatalf("expected explicit null before in diff JSON: %s", rec.Body.String())
	}
	if _, hasAfter := diff["after"]; !hasAfter || diff["after"] != nil {
		t.Fatalf("expected explicit null after in diff JSON: %s", rec.Body.String())
	}
	if cc, ok := diff["changed_columns"].([]any); !ok || cc == nil || len(cc) != 0 {
		t.Fatalf("expected empty [] changed_columns in diff JSON: %s", rec.Body.String())
	}
	for _, bad := range []string{
		"/v1/tables/Entities/diff?commit_ts=2026-12-26T12:00:00Z",
		`/v1/tables/Entities/diff?row_key=%5B%22e1%22%5D`,
		`/v1/tables/Entities/diff?row_key=%5B%22e1%22%5D&commit_ts=nope`,
	} {
		rec = httptest.NewRecorder()
		srv.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, bad, nil))
		if rec.Code != http.StatusBadRequest {
			t.Fatalf("GET %s = %d, want 400", bad, rec.Code)
		}
	}

	// Internal errors map to 500.
	fd.overviewErr = errors.New("boom")
	rec = httptest.NewRecorder()
	srv.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/v1/overview", nil))
	if rec.Code != http.StatusInternalServerError {
		t.Fatalf("overview error = %d, want 500", rec.Code)
	}
}
