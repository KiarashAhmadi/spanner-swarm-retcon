package api

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"reflect"
	"testing"
	"time"

	"github.com/KiarashAhmadi/spanner-swarm-retcon/controlplane/internal/contain"
)

type dbFakeContainment struct {
	prefix    string
	incidents map[string]*contain.Incident
	byStep    map[string]string
	resumeIDs []string
	resumeErr error
}

func newDBFakeContainment(prefix string, resumeIDs ...string) *dbFakeContainment {
	return &dbFakeContainment{
		prefix:    prefix,
		incidents: make(map[string]*contain.Incident),
		byStep:    make(map[string]string),
		resumeIDs: resumeIDs,
	}
}

func (f *dbFakeContainment) FlagAndContain(_ context.Context, req contain.FlagRequest) (*contain.Incident, error) {
	if !bytes.HasPrefix([]byte(req.StepID), []byte(f.prefix+"-")) {
		return nil, contain.ErrStepNotFound
	}
	if id, ok := f.byStep[req.StepID]; ok {
		return f.incidents[id], nil
	}
	now := time.Date(2026, 12, 27, 1, 0, 0, 0, time.UTC)
	inc := &contain.Incident{
		IncidentID:    "inc-" + f.prefix,
		FlaggedStepID: req.StepID,
		Reason:        req.Reason,
		FlaggedBy:     req.FlaggedBy,
		Phase:         "CONTAINED",
		Steps:         2,
		Sweeps:        1,
		CreatedAt:     now,
		ContainedAt:   &now,
	}
	f.incidents[inc.IncidentID] = inc
	f.byStep[req.StepID] = inc.IncidentID
	return inc, nil
}

func (f *dbFakeContainment) ContainIncident(_ context.Context, incidentID string) (*contain.Incident, error) {
	inc, ok := f.incidents[incidentID]
	if !ok {
		return nil, contain.ErrIncidentNotFound
	}
	return inc, nil
}

func (f *dbFakeContainment) GetIncident(_ context.Context, incidentID string) (*contain.Incident, error) {
	inc, ok := f.incidents[incidentID]
	if !ok {
		return nil, contain.ErrIncidentNotFound
	}
	return inc, nil
}

func (f *dbFakeContainment) ResumeAll(_ context.Context, _ func(context.Context, string) error) (*contain.ResumeResult, error) {
	if f.resumeErr != nil {
		return nil, f.resumeErr
	}
	return &contain.ResumeResult{
		Resumed:   append([]string{}, f.resumeIDs...),
		Contained: append([]string{}, f.resumeIDs...),
		Resolved:  []string{},
	}, nil
}

func TestM8_3_I6_I12_MultiServer_RoutingDefaultAndIsolation(t *testing.T) {
	fcA := newDBFakeContainment("alpha", "inc-alpha-resume")
	fcB := newDBFakeContainment("beta", "inc-beta-resume")

	srvA := newBaseServer(WithContainment(fcA))
	srvB := newBaseServer(WithContainment(fcB))

	// Register a synthetic extension-like read-only route on each unmodified Server
	// to verify query string and path param forwarding through /v1/db/{db}/...
	srvA.Mux().HandleFunc("GET /v1/tables/{table}/rows", func(w http.ResponseWriter, r *http.Request) {
		writeJSON(w, http.StatusOK, map[string]string{
			"db":    "alpha",
			"table": r.PathValue("table"),
			"pk":    r.URL.Query().Get("pk"),
		})
	})
	srvB.Mux().HandleFunc("GET /v1/tables/{table}/rows", func(w http.ResponseWriter, r *http.Request) {
		writeJSON(w, http.StatusOK, map[string]string{
			"db":    "beta",
			"table": r.PathValue("table"),
			"pk":    r.URL.Query().Get("pk"),
		})
	})

	ms, err := NewMultiServer([]DatabaseServer{
		{ID: "alpha", Server: srvA},
		{ID: "beta", Server: srvB},
	})
	if err != nil {
		t.Fatalf("NewMultiServer: %v", err)
	}

	// 1. GET /health
	rec := httptest.NewRecorder()
	ms.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/health", nil))
	if rec.Code != http.StatusOK {
		t.Fatalf("GET /health status = %d, want 200", rec.Code)
	}

	// 2. GET /v1/databases
	rec = httptest.NewRecorder()
	ms.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/v1/databases", nil))
	if rec.Code != http.StatusOK {
		t.Fatalf("GET /v1/databases status = %d, want 200: %s", rec.Code, rec.Body.String())
	}
	var dbList DatabaseList
	if err := json.Unmarshal(rec.Body.Bytes(), &dbList); err != nil {
		t.Fatalf("decode /v1/databases: %v", err)
	}
	wantDBs := []DatabaseInfo{
		{ID: "alpha", Default: true},
		{ID: "beta", Default: false},
	}
	if !reflect.DeepEqual(dbList.Databases, wantDBs) {
		t.Fatalf("GET /v1/databases = %+v, want %+v", dbList.Databases, wantDBs)
	}

	// 3. Unknown database ID -> 404 across GET, POST, bare prefix, empty prefix.
	for _, req := range []*http.Request{
		httptest.NewRequest(http.MethodGet, "/v1/db/unknown/incidents/inc-1", nil),
		httptest.NewRequest(http.MethodPost, "/v1/db/unknown/incidents", bytes.NewBufferString(`{"step_id":"s","flagged_by":"op"}`)),
		httptest.NewRequest(http.MethodGet, "/v1/db/unknown", nil),
		httptest.NewRequest(http.MethodGet, "/v1/db/unknown/", nil),
		httptest.NewRequest(http.MethodGet, "/v1/db/", nil),
		httptest.NewRequest(http.MethodGet, "/v1/db/alpha", nil),
		httptest.NewRequest(http.MethodGet, "/v1/db/alpha/", nil),
		httptest.NewRequest(http.MethodGet, "/v1/db/alpha/db/beta/incidents/inc-beta", nil),
	} {
		rec = httptest.NewRecorder()
		ms.ServeHTTP(rec, req)
		if rec.Code != http.StatusNotFound {
			t.Fatalf("%s %s status = %d, want 404 (body=%s)", req.Method, req.URL.Path, rec.Code, rec.Body.String())
		}
	}

	// 4. Flag incident on default DB via unprefixed POST /v1/incidents -> hits alpha, not beta (I6).
	rec = httptest.NewRecorder()
	ms.ServeHTTP(rec, httptest.NewRequest(http.MethodPost, "/v1/incidents", bytes.NewBufferString(`{"step_id":"alpha-s1","reason":"bad","flagged_by":"op"}`)))
	if rec.Code != http.StatusOK {
		t.Fatalf("POST /v1/incidents status = %d, want 200: %s", rec.Code, rec.Body.String())
	}
	if len(fcA.incidents) != 1 || len(fcB.incidents) != 0 {
		t.Fatalf("expected 1 incident in alpha and 0 in beta, got alpha=%d beta=%d", len(fcA.incidents), len(fcB.incidents))
	}

	// Cross-DB GET returns 404 on beta, 200 on alpha (both prefixed and unprefixed).
	rec = httptest.NewRecorder()
	ms.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/v1/db/beta/incidents/inc-alpha", nil))
	if rec.Code != http.StatusNotFound {
		t.Fatalf("GET beta for alpha incident status = %d, want 404", rec.Code)
	}
	rec = httptest.NewRecorder()
	ms.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/v1/db/alpha/incidents/inc-alpha", nil))
	if rec.Code != http.StatusOK {
		t.Fatalf("GET alpha prefixed for alpha incident status = %d, want 200", rec.Code)
	}

	// 5. Flag incident on beta via /v1/db/beta/incidents -> hits beta only.
	rec = httptest.NewRecorder()
	ms.ServeHTTP(rec, httptest.NewRequest(http.MethodPost, "/v1/db/beta/incidents", bytes.NewBufferString(`{"step_id":"beta-s1","reason":"bad-b","flagged_by":"op"}`)))
	if rec.Code != http.StatusOK {
		t.Fatalf("POST /v1/db/beta/incidents status = %d, want 200: %s", rec.Code, rec.Body.String())
	}
	if len(fcA.incidents) != 1 || len(fcB.incidents) != 1 {
		t.Fatalf("expected 1 incident each, got alpha=%d beta=%d", len(fcA.incidents), len(fcB.incidents))
	}

	// Cross-DB step_id on beta fails with 404.
	rec = httptest.NewRecorder()
	ms.ServeHTTP(rec, httptest.NewRequest(http.MethodPost, "/v1/db/beta/incidents", bytes.NewBufferString(`{"step_id":"alpha-s1","flagged_by":"op"}`)))
	if rec.Code != http.StatusNotFound {
		t.Fatalf("POST beta with alpha step_id status = %d, want 404", rec.Code)
	}

	// 6. Query parameters and dotted table path parameters are preserved.
	rec = httptest.NewRecorder()
	ms.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, `/v1/db/beta/tables/app.Assets/rows?pk=%5B%22k1%22%5D`, nil))
	if rec.Code != http.StatusOK {
		t.Fatalf("GET /v1/db/beta/tables/app.Assets/rows status = %d, want 200", rec.Code)
	}
	var rowResp map[string]string
	if err := json.Unmarshal(rec.Body.Bytes(), &rowResp); err != nil {
		t.Fatalf("decode rowResp: %v", err)
	}
	if rowResp["db"] != "beta" || rowResp["table"] != "app.Assets" || rowResp["pk"] != `["k1"]` {
		t.Fatalf("rowResp = %+v, want db=beta table=app.Assets pk=[\"k1\"]", rowResp)
	}

	// 7. POST /v1/db/beta/resume targets ONLY beta; unprefixed POST /v1/resume covers ALL databases.
	rec = httptest.NewRecorder()
	ms.ServeHTTP(rec, httptest.NewRequest(http.MethodPost, "/v1/db/beta/resume", nil))
	if rec.Code != http.StatusOK {
		t.Fatalf("POST /v1/db/beta/resume status = %d, want 200", rec.Code)
	}
	var singleResume contain.ResumeResult
	if err := json.Unmarshal(rec.Body.Bytes(), &singleResume); err != nil {
		t.Fatalf("decode singleResume: %v", err)
	}
	if !reflect.DeepEqual(singleResume.Resumed, []string{"inc-beta-resume"}) {
		t.Fatalf("singleResume.Resumed = %v, want [inc-beta-resume]", singleResume.Resumed)
	}

	rec = httptest.NewRecorder()
	ms.ServeHTTP(rec, httptest.NewRequest(http.MethodPost, "/v1/resume", nil))
	if rec.Code != http.StatusOK {
		t.Fatalf("POST /v1/resume status = %d, want 200: %s", rec.Code, rec.Body.String())
	}
	var multiResume MultiResumeResult
	if err := json.Unmarshal(rec.Body.Bytes(), &multiResume); err != nil {
		t.Fatalf("decode multiResume: %v", err)
	}
	if !reflect.DeepEqual(multiResume.Resumed, []string{"inc-alpha-resume", "inc-beta-resume"}) {
		t.Fatalf("multiResume.Resumed = %v", multiResume.Resumed)
	}
	if len(multiResume.Databases) != 2 ||
		!reflect.DeepEqual(multiResume.Databases["alpha"].Resumed, []string{"inc-alpha-resume"}) ||
		!reflect.DeepEqual(multiResume.Databases["beta"].Resumed, []string{"inc-beta-resume"}) {
		t.Fatalf("multiResume.Databases = %+v", multiResume.Databases)
	}
}

func TestM8_3_MultiServer_ResumePartialFailureContinuesAcrossDatabases(t *testing.T) {
	fcA := newDBFakeContainment("alpha")
	fcA.resumeErr = errors.New("alpha unavailable")
	fcB := newDBFakeContainment("beta", "inc-beta-1")

	ms, err := NewMultiServer([]DatabaseServer{
		{ID: "alpha", Server: newBaseServer(WithContainment(fcA))},
		{ID: "beta", Server: newBaseServer(WithContainment(fcB))},
	})
	if err != nil {
		t.Fatalf("NewMultiServer: %v", err)
	}

	rec := httptest.NewRecorder()
	ms.ServeHTTP(rec, httptest.NewRequest(http.MethodPost, "/v1/resume", nil))
	if rec.Code != http.StatusInternalServerError {
		t.Fatalf("POST /v1/resume with error status = %d, want 500", rec.Code)
	}
	var res MultiResumeResult
	if err := json.Unmarshal(rec.Body.Bytes(), &res); err != nil {
		t.Fatalf("decode MultiResumeResult: %v", err)
	}
	if !reflect.DeepEqual(res.Databases["beta"].Resumed, []string{"inc-beta-1"}) {
		t.Fatalf("beta should still be resumed when alpha errors: %+v", res.Databases["beta"])
	}
	if res.Errors["alpha"] == "" || res.Databases["alpha"].Errors["resume"] == "" {
		t.Fatalf("expected alpha error reported per-DB and top-level: %+v", res)
	}
}

func TestNewMultiServer_Validation(t *testing.T) {
	srv := newBaseServer()
	if _, err := NewMultiServer(nil); err == nil {
		t.Fatal("expected error for empty databases")
	}
	if _, err := NewMultiServer([]DatabaseServer{{ID: "", Server: srv}}); err == nil {
		t.Fatal("expected error for empty id")
	}
	if _, err := NewMultiServer([]DatabaseServer{{ID: "a", Server: nil}}); err == nil {
		t.Fatal("expected error for nil server")
	}
	if _, err := NewMultiServer([]DatabaseServer{
		{ID: "a", Server: srv},
		{ID: "a", Server: srv},
	}); err == nil {
		t.Fatal("expected error for duplicate id")
	}
}
