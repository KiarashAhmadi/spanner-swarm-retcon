package api

import (
	"bytes"
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/KiarashAhmadi/spanner-swarm-retcon/controlplane/internal/contain"
)

type fakeContainment struct {
	incidents map[string]*contain.Incident
	byStep    map[string]string
	resolving []string
}

func (f *fakeContainment) FlagAndContain(_ context.Context, req contain.FlagRequest) (*contain.Incident, error) {
	if req.StepID == "missing" {
		return nil, contain.ErrStepNotFound
	}
	if id, ok := f.byStep[req.StepID]; ok {
		return f.incidents[id], nil
	}
	now := time.Date(2026, 12, 25, 10, 0, 0, 0, time.UTC)
	contained := now.Add(50 * time.Millisecond)
	inc := &contain.Incident{
		IncidentID:    "inc-1",
		FlaggedStepID: req.StepID,
		Reason:        req.Reason,
		FlaggedBy:     req.FlaggedBy,
		Phase:         "CONTAINED",
		Steps:         4,
		Sweeps:        2,
		CreatedAt:     now,
		ContainedAt:   &contained,
	}
	f.incidents[inc.IncidentID] = inc
	f.byStep[req.StepID] = inc.IncidentID
	return inc, nil
}

func (f *fakeContainment) ContainIncident(_ context.Context, incidentID string) (*contain.Incident, error) {
	inc, ok := f.incidents[incidentID]
	if !ok {
		return nil, contain.ErrIncidentNotFound
	}
	return inc, nil
}

func (f *fakeContainment) GetIncident(_ context.Context, incidentID string) (*contain.Incident, error) {
	inc, ok := f.incidents[incidentID]
	if !ok {
		return nil, contain.ErrIncidentNotFound
	}
	return inc, nil
}

func (f *fakeContainment) ResumeAll(ctx context.Context, resolveFn func(context.Context, string) error) (*contain.ResumeResult, error) {
	res := &contain.ResumeResult{
		Resumed:   []string{"inc-contain"},
		Contained: []string{"inc-contain"},
		Resolved:  []string{},
	}
	for _, id := range f.resolving {
		if resolveFn != nil {
			if err := resolveFn(ctx, id); err != nil {
				if res.Errors == nil {
					res.Errors = make(map[string]string)
				}
				res.Errors[id] = err.Error()
				continue
			}
			res.Resumed = append(res.Resumed, id)
			res.Resolved = append(res.Resolved, id)
		}
	}
	return res, nil
}

func TestAPI_HealthIncidentsAndResume(t *testing.T) {
	fc := &fakeContainment{
		incidents: make(map[string]*contain.Incident),
		byStep:    make(map[string]string),
		resolving: []string{"inc-resolve"},
	}
	var resolvedIDs []string
	srv := newBaseServer(
		WithContainment(fc),
		WithResumeResolver(func(_ context.Context, id string) error {
			resolvedIDs = append(resolvedIDs, id)
			return nil
		}),
	)

	// GET /health
	rec := httptest.NewRecorder()
	srv.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/health", nil))
	if rec.Code != http.StatusOK {
		t.Fatalf("GET /health status = %d, want 200", rec.Code)
	}

	// POST /v1/incidents missing fields -> 400
	rec = httptest.NewRecorder()
	srv.ServeHTTP(rec, httptest.NewRequest(http.MethodPost, "/v1/incidents", bytes.NewBufferString(`{"step_id":"s0"}`)))
	if rec.Code != http.StatusBadRequest {
		t.Fatalf("POST /v1/incidents without flagged_by status = %d, want 400", rec.Code)
	}

	// POST /v1/incidents missing step -> 404
	rec = httptest.NewRecorder()
	srv.ServeHTTP(rec, httptest.NewRequest(http.MethodPost, "/v1/incidents", bytes.NewBufferString(`{"step_id":"missing","flagged_by":"op"}`)))
	if rec.Code != http.StatusNotFound {
		t.Fatalf("POST /v1/incidents missing step status = %d, want 404", rec.Code)
	}

	// POST /v1/incidents success -> 200
	rec = httptest.NewRecorder()
	srv.ServeHTTP(rec, httptest.NewRequest(http.MethodPost, "/v1/incidents", bytes.NewBufferString(`{"step_id":"s0","reason":"hallucination","flagged_by":"op"}`)))
	if rec.Code != http.StatusOK {
		t.Fatalf("POST /v1/incidents status = %d, want 200: %s", rec.Code, rec.Body.String())
	}
	var inc contain.Incident
	if err := json.Unmarshal(rec.Body.Bytes(), &inc); err != nil {
		t.Fatalf("decode incident: %v", err)
	}
	if inc.IncidentID != "inc-1" || inc.Phase != "CONTAINED" || inc.Steps != 4 || inc.Sweeps != 2 || inc.ContainedAt == nil {
		t.Fatalf("unexpected incident response: %+v", inc)
	}

	// POST /v1/incidents duplicate step_id returns existing incident -> 200
	rec = httptest.NewRecorder()
	srv.ServeHTTP(rec, httptest.NewRequest(http.MethodPost, "/v1/incidents", bytes.NewBufferString(`{"step_id":"s0","reason":"second","flagged_by":"op"}`)))
	if rec.Code != http.StatusOK {
		t.Fatalf("duplicate POST /v1/incidents status = %d, want 200", rec.Code)
	}
	var dup contain.Incident
	if err := json.Unmarshal(rec.Body.Bytes(), &dup); err != nil {
		t.Fatalf("decode dup incident: %v", err)
	}
	if dup.IncidentID != inc.IncidentID {
		t.Fatalf("duplicate returned %q, want %q", dup.IncidentID, inc.IncidentID)
	}

	// GET /v1/incidents/{id} -> 200
	rec = httptest.NewRecorder()
	srv.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/v1/incidents/inc-1", nil))
	if rec.Code != http.StatusOK {
		t.Fatalf("GET /v1/incidents/inc-1 status = %d, want 200", rec.Code)
	}

	// GET /v1/incidents/{id} not found -> 404
	rec = httptest.NewRecorder()
	srv.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/v1/incidents/nope", nil))
	if rec.Code != http.StatusNotFound {
		t.Fatalf("GET /v1/incidents/nope status = %d, want 404", rec.Code)
	}

	// POST /v1/resume invokes both containment and registered ResumeResolver
	rec = httptest.NewRecorder()
	srv.ServeHTTP(rec, httptest.NewRequest(http.MethodPost, "/v1/resume", nil))
	if rec.Code != http.StatusOK {
		t.Fatalf("POST /v1/resume status = %d, want 200: %s", rec.Code, rec.Body.String())
	}
	if len(resolvedIDs) != 1 || resolvedIDs[0] != "inc-resolve" {
		t.Fatalf("resolvedIDs = %v, want [inc-resolve]", resolvedIDs)
	}
}

func TestM11_4_RemovedActionRoutesReturn404(t *testing.T) {
	srv := NewServer(nil)
	multi, err := NewMultiServer([]DatabaseServer{
		{ID: "db1", Server: NewServer(nil)},
	})
	if err != nil {
		t.Fatalf("NewMultiServer: %v", err)
	}

	routes := []struct {
		method string
		path   string
		body   string
	}{
		{http.MethodGet, "/v1/actions", ""},
		{http.MethodPost, "/v1/actions/a1/approval", `{"decision":"approve","decided_by":"op@example.com"}`},
		{http.MethodGet, "/v1/db/db1/actions", ""},
		{http.MethodPost, "/v1/db/db1/actions/a1/approval", `{"decision":"approve","decided_by":"op@example.com"}`},
	}

	handlers := []struct {
		name string
		h    http.Handler
	}{
		{"Server", srv},
		{"MultiServer", multi},
	}

	for _, hd := range handlers {
		for _, tc := range routes {
			var body *bytes.Reader
			if tc.body != "" {
				body = bytes.NewReader([]byte(tc.body))
			} else {
				body = bytes.NewReader(nil)
			}
			req := httptest.NewRequest(tc.method, tc.path, body)
			rec := httptest.NewRecorder()
			hd.h.ServeHTTP(rec, req)
			if rec.Code != http.StatusNotFound {
				t.Errorf("%s %s %s = %d, want 404 (body=%s)", hd.name, tc.method, tc.path, rec.Code, rec.Body.String())
			}
		}
	}
}
