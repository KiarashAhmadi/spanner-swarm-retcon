//go:build integration

package api_test

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"reflect"
	"strings"
	"testing"

	"cloud.google.com/go/spanner"
	"github.com/google/uuid"
	"google.golang.org/api/iterator"

	"github.com/KiarashAhmadi/spanner-swarm-retcon/controlplane/internal/api"
	"github.com/KiarashAhmadi/spanner-swarm-retcon/controlplane/internal/contain"
	"github.com/KiarashAhmadi/spanner-swarm-retcon/controlplane/internal/dashboard"
	"github.com/KiarashAhmadi/spanner-swarm-retcon/controlplane/internal/registry"
	"github.com/KiarashAhmadi/spanner-swarm-retcon/controlplane/internal/resolve"
	"github.com/KiarashAhmadi/spanner-swarm-retcon/controlplane/internal/store"
	"github.com/KiarashAhmadi/spanner-swarm-retcon/controlplane/internal/testdb"
)

type dbTableSnapshot struct {
	Counts map[string]int64
}

func snapshotDBCounts(t *testing.T, client *spanner.Client) dbTableSnapshot {
	t.Helper()
	tables := []string{
		store.TableAgentSteps,
		store.TableRowWrites,
		store.TableStepInputs,
		store.TableStepScopes,
		store.TableHandoffs,
		store.TableActions,
		store.TableIncidents,
		store.TableQuarantinedRows,
		store.TableReviewItems,
		store.TableDriftEvents,
		store.TableRowHeads,
		"Entities",
	}
	ro := client.ReadOnlyTransaction()
	defer ro.Close()

	out := dbTableSnapshot{Counts: make(map[string]int64, len(tables))}
	for _, tbl := range tables {
		quoted, err := store.QuoteTableName(tbl)
		if err != nil {
			t.Fatalf("quote table %s: %v", tbl, err)
		}
		stmt := spanner.Statement{SQL: fmt.Sprintf("SELECT COUNT(*) FROM %s", quoted)}
		iter := ro.Query(context.Background(), stmt)
		row, err := iter.Next()
		iter.Stop()
		if err != nil {
			t.Fatalf("snapshot count %s: %v", tbl, err)
		}
		var n int64
		if err := row.Columns(&n); err != nil {
			t.Fatalf("scan count %s: %v", tbl, err)
		}
		out.Counts[tbl] = n
	}
	return out
}

func readEntityAttrA(t *testing.T, client *spanner.Client, entityID string) (exists bool, attrA string, stepID string) {
	t.Helper()
	stmt := spanner.Statement{
		SQL:    "SELECT AttrA, RetconStepId FROM Entities WHERE EntityId = @id",
		Params: map[string]any{"id": entityID},
	}
	iter := client.Single().Query(context.Background(), stmt)
	defer iter.Stop()
	row, err := iter.Next()
	if errors.Is(err, iterator.Done) {
		return false, "", ""
	}
	if err != nil {
		t.Fatalf("read entity %s: %v", entityID, err)
	}
	var nullAttrA, nullStep spanner.NullString
	if err := row.Columns(&nullAttrA, &nullStep); err != nil {
		t.Fatalf("scan entity %s: %v", entityID, err)
	}
	return true, nullAttrA.StringVal, nullStep.StringVal
}

func doHTTP(t *testing.T, method, url string, body any) (int, []byte) {
	t.Helper()
	var r io.Reader
	if body != nil {
		raw, err := json.Marshal(body)
		if err != nil {
			t.Fatalf("marshal request body: %v", err)
		}
		r = bytes.NewReader(raw)
	}
	req, err := http.NewRequest(method, url, r)
	if err != nil {
		t.Fatalf("new request %s %s: %v", method, url, err)
	}
	if body != nil {
		req.Header.Set("Content-Type", "application/json")
	}
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatalf("%s %s: %v", method, url, err)
	}
	defer resp.Body.Close()
	data, err := io.ReadAll(resp.Body)
	if err != nil {
		t.Fatalf("read response %s %s: %v", method, url, err)
	}
	return resp.StatusCode, data
}

func TestM8_3_I6_I12_MultiDatabase_ZeroCrossDatabaseLeakage(t *testing.T) {
	cfgA, err := testdb.LoadConfig()
	if err != nil {
		t.Fatalf("LoadConfig: %v", err)
	}
	dbBName := strings.TrimSpace(os.Getenv("RETCON_TEST_DATABASE_B"))
	if dbBName == "" {
		t.Skip("RETCON_TEST_DATABASE_B not set; run via `withdb --secondary` or `make check-integration`")
	}
	if dbBName == cfgA.Database {
		t.Fatalf("RETCON_TEST_DATABASE_B (%q) must differ from RETCON_TEST_DATABASE (%q)", dbBName, cfgA.Database)
	}

	ctx := context.Background()
	reg, err := registry.Open(ctx, []registry.Entry{
		{ID: "db-a", Project: cfgA.Project, Instance: cfgA.Instance, Database: cfgA.Database},
		{ID: "db-b", Project: cfgA.Project, Instance: cfgA.Instance, Database: dbBName},
	})
	if err != nil {
		t.Fatalf("registry.Open: %v", err)
	}
	t.Cleanup(reg.Close)

	dbA, _ := reg.Get("db-a")
	dbB, _ := reg.Get("db-b")
	clientA := dbA.Client
	clientB := dbB.Client

	multiSrv, err := api.NewMultiServerFromRegistry(reg)
	if err != nil {
		t.Fatalf("NewMultiServerFromRegistry: %v", err)
	}
	httpSrv := httptest.NewServer(multiSrv)
	defer httpSrv.Close()

	// 1. GET /v1/databases lists both databases with db-a as default.
	status, body := doHTTP(t, http.MethodGet, httpSrv.URL+"/v1/databases", nil)
	if status != http.StatusOK {
		t.Fatalf("GET /v1/databases status=%d body=%s", status, body)
	}
	var dbList api.DatabaseList
	if err := json.Unmarshal(body, &dbList); err != nil {
		t.Fatalf("decode /v1/databases: %v", err)
	}
	wantList := []api.DatabaseInfo{
		{ID: "db-a", Default: true},
		{ID: "db-b", Default: false},
	}
	if !reflect.DeepEqual(dbList.Databases, wantList) {
		t.Fatalf("GET /v1/databases = %+v, want %+v", dbList.Databases, wantList)
	}

	// Unknown database ID returns 404.
	status, _ = doHTTP(t, http.MethodGet, httpSrv.URL+"/v1/db/does-not-exist/overview", nil)
	if status != http.StatusNotFound {
		t.Fatalf("unknown db GET overview status=%d, want 404", status)
	}

	// 2. Seed distinct steps and Entities rows in db-a and db-b.
	suffix := uuid.NewString()[:8]
	entA := "ent-a-" + suffix
	entABad := "ent-a-bad-" + suffix
	entAClean := "ent-a-clean-" + suffix
	entB := "ent-b-" + suffix

	mustRowKey := func(parts ...any) string {
		t.Helper()
		rk, err := store.RowKey(parts...)
		if err != nil {
			t.Fatalf("store.RowKey(%v): %v", parts, err)
		}
		return rk
	}

	rkA := mustRowKey(entA)
	rkABad := mustRowKey(entABad)
	rkAClean := mustRowKey(entAClean)
	rkB := mustRowKey(entB)

	stepABase := testdb.Commit(t, clientA, testdb.StepSpec{
		AgentID: "agent-a",
		Writes: []testdb.RowMutation{{
			TableName: "Entities",
			Op:        store.OpInsert,
			RowKey:    rkA,
			Columns:   map[string]any{"EntityId": entA, "Label": "orig-a", "AttrA": "clean-100", "AttrB": "active"},
		}},
	})
	stepAPoison := testdb.Commit(t, clientA, testdb.StepSpec{
		AgentID: "agent-a",
		Reads:   []testdb.ReadInput{{SourceStepID: stepABase.StepID, TableName: "Entities", RowKey: rkA, SnapshotTs: stepABase.CommitTs}},
		Writes: []testdb.RowMutation{
			{
				TableName: "Entities",
				Op:        store.OpUpdate,
				RowKey:    rkA,
				Columns:   map[string]any{"EntityId": entA, "AttrA": "poisoned-999"},
			},
			{
				TableName: "Entities",
				Op:        store.OpInsert,
				RowKey:    rkABad,
				Columns:   map[string]any{"EntityId": entABad, "Label": "bad-insert", "AttrA": "poisoned-777", "AttrB": "active"},
			},
		},
	})
	stepAClean := testdb.Commit(t, clientA, testdb.StepSpec{
		AgentID: "agent-a-clean",
		Writes: []testdb.RowMutation{{
			TableName: "Entities",
			Op:        store.OpInsert,
			RowKey:    rkAClean,
			Columns:   map[string]any{"EntityId": entAClean, "Label": "clean-a", "AttrA": "clean-42", "AttrB": "active"},
		}},
	})

	stepBBase := testdb.Commit(t, clientB, testdb.StepSpec{
		AgentID: "agent-b",
		Writes: []testdb.RowMutation{{
			TableName: "Entities",
			Op:        store.OpInsert,
			RowKey:    rkB,
			Columns:   map[string]any{"EntityId": entB, "Label": "orig-b", "AttrA": "clean-200", "AttrB": "active"},
		}},
	})
	stepBNext := testdb.Commit(t, clientB, testdb.StepSpec{
		AgentID: "agent-b",
		Reads:   []testdb.ReadInput{{SourceStepID: stepBBase.StepID, TableName: "Entities", RowKey: rkB, SnapshotTs: stepBBase.CommitTs}},
		Writes: []testdb.RowMutation{{
			TableName: "Entities",
			Op:        store.OpUpdate,
			RowKey:    rkB,
			Columns:   map[string]any{"EntityId": entB, "AttrA": "clean-250"},
		}},
	})

	snapABeforePreview := snapshotDBCounts(t, clientA)
	snapBInitial := snapshotDBCounts(t, clientB)

	// 3. Dry-run preview on db-b shows db-b's blast radius and writes nothing in either db-a or db-b (I12).
	status, body = doHTTP(t, http.MethodPost, httpSrv.URL+"/v1/db/db-b/preview", map[string]string{
		"step_id": stepBBase.StepID,
	})
	if status != http.StatusOK {
		t.Fatalf("POST /v1/db/db-b/preview status=%d body=%s", status, body)
	}
	var previewB resolve.PreviewResult
	if err := json.Unmarshal(body, &previewB); err != nil {
		t.Fatalf("decode previewB: %v", err)
	}
	if len(previewB.Steps) != 2 || previewB.Summary.InsertsToDelete != 1 {
		t.Fatalf("previewB = %+v, want 2 steps and 1 insert to delete", previewB)
	}
	if got := snapshotDBCounts(t, clientA); !reflect.DeepEqual(got, snapABeforePreview) {
		t.Fatalf("I12 violation: preview on db-b mutated db-a: before=%+v after=%+v", snapABeforePreview, got)
	}
	if got := snapshotDBCounts(t, clientB); !reflect.DeepEqual(got, snapBInitial) {
		t.Fatalf("I12 violation: preview on db-b mutated db-b: before=%+v after=%+v", snapBInitial, got)
	}

	// 4. Cross-database step_id returns 404 on every step/preview/incident endpoint (I6).
	for _, tc := range []struct {
		method string
		path   string
		body   any
	}{
		{http.MethodPost, "/v1/db/db-b/incidents", map[string]string{"step_id": stepAPoison.StepID, "flagged_by": "op"}},
		{http.MethodPost, "/v1/db/db-b/preview", map[string]string{"step_id": stepAPoison.StepID}},
		{http.MethodGet, "/v1/db/db-b/steps/" + stepAPoison.StepID, nil},
		{http.MethodGet, "/v1/db/db-b/lineage/" + stepAPoison.StepID, nil},
		{http.MethodGet, "/v1/db/db-a/steps/" + stepBBase.StepID, nil},
		{http.MethodGet, "/v1/steps/" + stepBBase.StepID, nil}, // unprefixed = default db-a
	} {
		status, body = doHTTP(t, tc.method, httpSrv.URL+tc.path, tc.body)
		if status != http.StatusNotFound {
			t.Fatalf("%s %s status=%d, want 404 (body=%s)", tc.method, tc.path, status, body)
		}
	}

	// 5. Flag and resolve incident in db-a, verify db-a is surgically undone and db-b has ZERO mutations/leakage (I6).
	status, body = doHTTP(t, http.MethodPost, httpSrv.URL+"/v1/db/db-a/incidents", map[string]string{
		"step_id":    stepAPoison.StepID,
		"reason":     "multidb isolation test",
		"flagged_by": "op-a",
	})
	if status != http.StatusOK {
		t.Fatalf("POST /v1/db/db-a/incidents status=%d body=%s", status, body)
	}
	var incA contain.Incident
	if err := json.Unmarshal(body, &incA); err != nil {
		t.Fatalf("decode incA: %v", err)
	}
	if incA.Phase != store.IncidentPhaseContained {
		t.Fatalf("incA.Phase = %q, want CONTAINED", incA.Phase)
	}

	// Unprefixed GET /v1/incidents/{id} routes to default db-a and sees incA.
	status, _ = doHTTP(t, http.MethodGet, httpSrv.URL+"/v1/incidents/"+incA.IncidentID, nil)
	if status != http.StatusOK {
		t.Fatalf("unprefixed GET /v1/incidents/%s status=%d, want 200", incA.IncidentID, status)
	}
	// Prefixed db-b endpoints must return 404 for incA.
	status, _ = doHTTP(t, http.MethodGet, httpSrv.URL+"/v1/db/db-b/incidents/"+incA.IncidentID, nil)
	if status != http.StatusNotFound {
		t.Fatalf("GET /v1/db/db-b/incidents/%s status=%d, want 404", incA.IncidentID, status)
	}
	status, _ = doHTTP(t, http.MethodGet, httpSrv.URL+"/v1/db/db-b/incidents/"+incA.IncidentID+"/reviews", nil)
	if status != http.StatusNotFound {
		t.Fatalf("GET /v1/db/db-b/incidents/%s/reviews status=%d, want 404", incA.IncidentID, status)
	}
	status, _ = doHTTP(t, http.MethodPost, httpSrv.URL+"/v1/db/db-b/incidents/"+incA.IncidentID+"/resolve", nil)
	if status != http.StatusNotFound {
		t.Fatalf("POST /v1/db/db-b/incidents/%s/resolve status=%d, want 404", incA.IncidentID, status)
	}

	// Resolve incA in db-a.
	status, body = doHTTP(t, http.MethodPost, httpSrv.URL+"/v1/db/db-a/incidents/"+incA.IncidentID+"/resolve", nil)
	if status != http.StatusOK {
		t.Fatalf("POST /v1/db/db-a/incidents/%s/resolve status=%d body=%s", incA.IncidentID, status, body)
	}
	var resA resolve.ResolveResult
	if err := json.Unmarshal(body, &resA); err != nil {
		t.Fatalf("decode resA: %v", err)
	}
	if resA.Phase != store.IncidentPhaseResolved {
		t.Fatalf("resA.Phase = %q, want RESOLVED", resA.Phase)
	}

	// Verify db-a surgical undo succeeded and clean row untouched (I6).
	if ok, attrA, _ := readEntityAttrA(t, clientA, entA); !ok || attrA != "clean-100" {
		t.Fatalf("db-a %s = (exists=%v, attrA=%q), want (true, \"clean-100\")", entA, ok, attrA)
	}
	if ok, _, _ := readEntityAttrA(t, clientA, entABad); ok {
		t.Fatalf("db-a %s still exists after resolve, want deleted", entABad)
	}
	if ok, attrA, stepID := readEntityAttrA(t, clientA, entAClean); !ok || attrA != "clean-42" || stepID != stepAClean.StepID {
		t.Fatalf("db-a clean row mutated: exists=%v attrA=%q stepID=%q", ok, attrA, stepID)
	}

	// Verify EVERY retcon.* and business table in db-b is completely unchanged (I6).
	if got := snapshotDBCounts(t, clientB); !reflect.DeepEqual(got, snapBInitial) {
		t.Fatalf("I6 violation: db-a recovery mutated db-b tables: before=%+v after=%+v", snapBInitial, got)
	}
	if ok, attrA, stepID := readEntityAttrA(t, clientB, entB); !ok || attrA != "clean-250" || stepID != stepBNext.StepID {
		t.Fatalf("db-b %s changed: exists=%v attrA=%q stepID=%q", entB, ok, attrA, stepID)
	}
	if ok, _, _ := readEntityAttrA(t, clientB, entA); ok {
		t.Fatalf("db-a row %s leaked into db-b", entA)
	}

	// Verify db-b read-only endpoints show zero leakage from db-a.
	status, body = doHTTP(t, http.MethodGet, httpSrv.URL+"/v1/db/db-b/incidents", nil)
	if status != http.StatusOK {
		t.Fatalf("GET /v1/db/db-b/incidents status=%d body=%s", status, body)
	}
	var incListB dashboard.IncidentList
	if err := json.Unmarshal(body, &incListB); err != nil {
		t.Fatalf("decode incListB: %v", err)
	}
	for _, inc := range incListB.Incidents {
		if inc.IncidentID == incA.IncidentID {
			t.Fatalf("db-a incident %s leaked into db-b /incidents", incA.IncidentID)
		}
	}

	status, body = doHTTP(t, http.MethodGet, httpSrv.URL+"/v1/db/db-b/steps?limit=200", nil)
	if status != http.StatusOK {
		t.Fatalf("GET /v1/db/db-b/steps status=%d body=%s", status, body)
	}
	var stepListB dashboard.StepList
	if err := json.Unmarshal(body, &stepListB); err != nil {
		t.Fatalf("decode stepListB: %v", err)
	}
	foundBBase := false
	for _, st := range stepListB.Steps {
		if st.StepID == stepABase.StepID || st.StepID == stepAPoison.StepID || st.StepID == stepAClean.StepID {
			t.Fatalf("db-a step %s leaked into db-b /steps", st.StepID)
		}
		if st.StepID == stepBBase.StepID {
			foundBBase = true
		}
	}
	if !foundBBase {
		t.Fatalf("expected db-b step %s in GET /v1/db/db-b/steps", stepBBase.StepID)
	}

	status, body = doHTTP(t, http.MethodGet, httpSrv.URL+"/v1/db/db-b/tables/Entities/rows?limit=200", nil)
	if status != http.StatusOK {
		t.Fatalf("GET /v1/db/db-b/tables/Entities/rows status=%d body=%s", status, body)
	}
	var rowsB dashboard.TableRowList
	if err := json.Unmarshal(body, &rowsB); err != nil {
		t.Fatalf("decode rowsB: %v", err)
	}
	foundEntB := false
	for _, row := range rowsB.Rows {
		if row.RowKey == rkA || row.RowKey == rkAClean {
			t.Fatalf("db-a row %s leaked into db-b Entities rows", row.RowKey)
		}
		if row.RowKey == rkB {
			foundEntB = true
		}
	}
	if !foundEntB {
		t.Fatalf("expected db-b row %s in GET /v1/db/db-b/tables/Entities/rows", rkB)
	}

	status, body = doHTTP(t, http.MethodGet, httpSrv.URL+"/v1/db/db-b/overview", nil)
	if status != http.StatusOK {
		t.Fatalf("GET /v1/db/db-b/overview status=%d body=%s", status, body)
	}
	var overviewB dashboard.Overview
	if err := json.Unmarshal(body, &overviewB); err != nil {
		t.Fatalf("decode overviewB: %v", err)
	}
	if overviewB.ActiveQuarantinedRows != 0 || overviewB.QuarantinedSteps != 0 {
		t.Fatalf("expected 0 quarantined rows/steps in db-b overview, got %+v", overviewB)
	}

	status, body = doHTTP(t, http.MethodGet, httpSrv.URL+"/v1/db/db-b/tables/Entities/history?row_key="+url.QueryEscape(rkA), nil)
	if status != http.StatusOK {
		t.Fatalf("GET /v1/db/db-b/tables/Entities/history status=%d body=%s", status, body)
	}
	var histB dashboard.RowHistory
	if err := json.Unmarshal(body, &histB); err != nil {
		t.Fatalf("decode histB: %v", err)
	}
	if len(histB.Writes) != 0 || len(histB.QuarantineIntervals) != 0 {
		t.Fatalf("db-a row history leaked into db-b: %+v", histB)
	}

	// 6. Unprefixed POST /v1/resume resumes incomplete incidents across all registered databases
	// and reports per database (I8 + I6).
	stepBResume0 := testdb.Commit(t, clientB, testdb.StepSpec{AgentID: "resume-b"})
	stepBResume1 := testdb.Commit(t, clientB, testdb.StepSpec{
		AgentID:    "resume-b",
		PrevStepID: stepBResume0.StepID,
		SnapshotTs: stepBResume0.CommitTs,
	})
	_ = testdb.Commit(t, clientB, testdb.StepSpec{
		AgentID:    "resume-b",
		PrevStepID: stepBResume1.StepID,
		SnapshotTs: stepBResume1.CommitTs,
	})

	// Crash mid-containment on db-b only.
	crashingB := httptest.NewServer(api.NewServer(clientB, api.WithContainOptions(
		contain.WithBatchSize(1),
		contain.WithAfterBatchHook(func(_ context.Context, sweep, batch int) error {
			if sweep == 1 && batch == 1 {
				return errors.New("simulated crash on db-b")
			}
			return nil
		}),
	)))
	defer crashingB.Close()

	status, _ = doHTTP(t, http.MethodPost, crashingB.URL+"/v1/incidents", map[string]string{
		"step_id":    stepBResume0.StepID,
		"reason":     "multidb resume test",
		"flagged_by": "op-b",
	})
	if status != http.StatusInternalServerError {
		t.Fatalf("expected 500 on simulated crash in db-b, got %d", status)
	}

	// Snapshot db-a before multi-DB resume to verify db-b's resume touches nothing in db-a.
	snapABeforeResume := snapshotDBCounts(t, clientA)

	status, body = doHTTP(t, http.MethodPost, httpSrv.URL+"/v1/resume", nil)
	if status != http.StatusOK {
		t.Fatalf("POST /v1/resume status=%d body=%s", status, body)
	}
	var resumeRes api.MultiResumeResult
	if err := json.Unmarshal(body, &resumeRes); err != nil {
		t.Fatalf("decode MultiResumeResult: %v", err)
	}
	if _, ok := resumeRes.Databases["db-a"]; !ok {
		t.Fatalf("MultiResumeResult missing db-a entry: %+v", resumeRes)
	}
	if _, ok := resumeRes.Databases["db-b"]; !ok {
		t.Fatalf("MultiResumeResult missing db-b entry: %+v", resumeRes)
	}
	if len(resumeRes.Databases["db-a"].Contained) != 0 {
		t.Fatalf("expected 0 resumed incidents in db-a, got %+v", resumeRes.Databases["db-a"])
	}
	if len(resumeRes.Databases["db-b"].Contained) == 0 {
		t.Fatalf("expected resumed contained incident in db-b, got %+v", resumeRes.Databases["db-b"])
	}
	if got := snapshotDBCounts(t, clientA); !reflect.DeepEqual(got, snapABeforeResume) {
		t.Fatalf("I6 violation: resuming db-b mutated db-a: before=%+v after=%+v", snapABeforeResume, got)
	}
}
