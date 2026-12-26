//go:build integration

package resolve_test

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"testing"

	"cloud.google.com/go/spanner"
	"github.com/google/uuid"
	"google.golang.org/grpc/codes"

	"github.com/KiarashAhmadi/spanner-swarm-retcon/controlplane/internal/api"
	"github.com/KiarashAhmadi/spanner-swarm-retcon/controlplane/internal/contain"
	"github.com/KiarashAhmadi/spanner-swarm-retcon/controlplane/internal/replay"
	"github.com/KiarashAhmadi/spanner-swarm-retcon/controlplane/internal/resolve"
	"github.com/KiarashAhmadi/spanner-swarm-retcon/controlplane/internal/store"
	"github.com/KiarashAhmadi/spanner-swarm-retcon/controlplane/internal/testdb"
)

func doJSON(t *testing.T, h http.Handler, method, path string, body any) *httptest.ResponseRecorder {
	t.Helper()
	var buf bytes.Buffer
	if body != nil {
		if err := json.NewEncoder(&buf).Encode(body); err != nil {
			t.Fatalf("encode %s %s: %v", method, path, err)
		}
	}
	req := httptest.NewRequest(method, path, &buf)
	req.Header.Set("Content-Type", "application/json")
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, req)
	return rec
}

func TestI6_I7_I8_I12_FullCoordinatorHTTP_PreviewContainResolveReviewResumeReplay(t *testing.T) {
	ctx := context.Background()
	client := testdb.Client(t)
	srv := api.NewServer(client)

	// Fresh IDs for full pipeline test.
	entMerge := "e-http-mrg-" + uuid.NewString()[:8]
	entOverlap := "e-http-ov-" + uuid.NewString()[:8]
	entHealthy := "e-http-ok-" + uuid.NewString()[:8]
	recIns := "r-http-ins-" + uuid.NewString()[:8]

	rkMerge := store.MustRowKey(entMerge)
	rkOverlap := store.MustRowKey(entOverlap)
	rkHealthy := store.MustRowKey(entHealthy)
	rkRec := store.MustRowKey(recIns)

	// 1. Seed initial clean rows.
	seed := testdb.Commit(t, client, testdb.StepSpec{
		AgentID: "importer",
		Kind:    store.StepKindImport,
		Writes: []testdb.RowMutation{
			{
				TableName: "Entities",
				Op:        store.OpInsert,
				RowKey:    rkMerge,
				Columns:   map[string]any{"EntityId": entMerge, "Label": "MergeTarget", "AttrA": "m@e.com", "AttrB": "BASE", "Notes": "orig"},
			},
			{
				TableName: "Entities",
				Op:        store.OpInsert,
				RowKey:    rkOverlap,
				Columns:   map[string]any{"EntityId": entOverlap, "Label": "OverlapTarget", "AttrA": "o@e.com", "AttrB": "BASE", "Notes": "orig-ov"},
			},
			{
				TableName: "Entities",
				Op:        store.OpInsert,
				RowKey:    rkHealthy,
				Columns:   map[string]any{"EntityId": entHealthy, "Label": "Healthy", "AttrA": "h@e.com", "AttrB": "TIER_B", "Notes": "untouched"},
			},
		},
	})

	// External legitimate intake handoffs (one for root, one for downstream contaminated step).
	intakeRoot := testdb.Commit(t, client, testdb.StepSpec{
		AgentID: "intake",
		Handoffs: []testdb.HandoffSpec{
			{ToAgent: "agent-7", Payload: map[string]any{"item": "bad-input"}},
		},
	})
	intakeLegit := testdb.Commit(t, client, testdb.StepSpec{
		AgentID: "intake",
		Handoffs: []testdb.HandoffSpec{
			{ToAgent: "agent-8", Payload: map[string]any{"item": "valid-request"}},
		},
	})

	// 2. Poison root step consumes intakeRoot, mutates entMerge and entOverlap, queues pending action.
	holdLong := int64(600)
	poisonRoot := testdb.Commit(t, client, testdb.StepSpec{
		AgentID:         "agent-7",
		ConsumedHandoff: intakeRoot.HandoffIDs[0],
		Writes: []testdb.RowMutation{
			{TableName: "Entities", Op: store.OpUpdate, RowKey: rkMerge, Columns: map[string]any{"EntityId": entMerge, "AttrB": "ELEVATED"}},
			{TableName: "Entities", Op: store.OpUpdate, RowKey: rkOverlap, Columns: map[string]any{"EntityId": entOverlap, "AttrB": "ELEVATED"}},
		},
		Actions: []testdb.ActionSpec{
			{ActionType: "dispatch_webhook", Payload: map[string]any{"amount": 5000}, HoldSeconds: &holdLong},
		},
	})

	// 3. Downstream contaminated step consumes intakeLegit (legitimate external work!) AND reads poisonRoot, inserts record.
	poisonChild := testdb.Commit(t, client, testdb.StepSpec{
		AgentID:         "agent-8",
		ConsumedHandoff: intakeLegit.HandoffIDs[0],
		Reads: []testdb.ReadInput{
			{SourceStepID: poisonRoot.StepID, TableName: "Entities", RowKey: rkMerge, SnapshotTs: poisonRoot.CommitTs},
		},
		Writes: []testdb.RowMutation{
			{
				TableName: "Records",
				Op:        store.OpInsert,
				RowKey:    rkRec,
				Columns: map[string]any{
					"RecordId": recIns,
					"EntityId": entMerge,
					"Amount":   int64(5000),
					"Score":    int64(0),
					"State":    "COMMITTED",
				},
			},
		},
	})

	// 4. Healthy edits on top of poisoned rows:
	//    - Disjoint healthy edit on entMerge (Notes) -> should MERGE (I7).
	//    - Overlapping healthy edit on entOverlap (AttrB) -> should REVIEW (I7).
	testdb.Commit(t, client, testdb.StepSpec{
		AgentID: "human-ops",
		Kind:    store.StepKindHuman,
		Writes: []testdb.RowMutation{
			{TableName: "Entities", Op: store.OpUpdate, RowKey: rkMerge, Columns: map[string]any{"EntityId": entMerge, "Notes": "human note preserved"}},
			{TableName: "Entities", Op: store.OpUpdate, RowKey: rkOverlap, Columns: map[string]any{"EntityId": entOverlap, "AttrB": "TIER_C"}},
		},
	})

	// 5. POST /v1/preview (M3.1, I12): full blast-radius preview BEFORE containment, zero mutations!
	rec := doJSON(t, srv, http.MethodPost, "/v1/preview", map[string]any{"step_id": poisonRoot.StepID})
	if rec.Code != http.StatusOK {
		t.Fatalf("POST /v1/preview status=%d body=%s", rec.Code, rec.Body.String())
	}
	var preview resolve.PreviewResult
	if err := json.Unmarshal(rec.Body.Bytes(), &preview); err != nil {
		t.Fatalf("decode preview: %v", err)
	}
	if len(preview.Steps) != 2 {
		t.Fatalf("preview steps = %v, want 2 (%s, %s)", preview.Steps, poisonRoot.StepID, poisonChild.StepID)
	}
	if preview.Summary.RowsToMerge != 1 || preview.Summary.ReviewsRequired != 1 || preview.Summary.InsertsToDelete != 1 || preview.Summary.ActionsToCancel != 1 {
		t.Fatalf("unexpected preview summary: %+v", preview.Summary)
	}
	// Verify preview mutated nothing (I12).
	if found, attrB, _, _ := readEntity(t, client, entMerge); !found || attrB != "ELEVATED" {
		t.Fatalf("I12 violated: preview mutated entMerge (found=%v attrB=%q)", found, attrB)
	}
	if _, err := client.Single().ReadRow(ctx, "Records", spanner.Key{recIns}, []string{"RecordId"}); err != nil {
		t.Fatalf("I12 violated: preview deleted recIns: %v", err)
	}

	// 6. POST /v1/incidents: contain via real contain.Runner!
	rec = doJSON(t, srv, http.MethodPost, "/v1/incidents", map[string]any{
		"step_id":    poisonRoot.StepID,
		"reason":     "prompt injection",
		"flagged_by": "ops@test",
	})
	if rec.Code != http.StatusOK {
		t.Fatalf("POST /v1/incidents status=%d body=%s", rec.Code, rec.Body.String())
	}
	var inc contain.Incident
	if err := json.Unmarshal(rec.Body.Bytes(), &inc); err != nil {
		t.Fatalf("decode incident: %v", err)
	}
	if inc.Phase != store.IncidentPhaseContained || inc.Steps != 2 {
		t.Fatalf("unexpected incident after contain: %+v", inc)
	}

	// 7. POST /v1/incidents/{id}/replay BEFORE resolve -> must return 409 Conflict!
	rec = doJSON(t, srv, http.MethodPost, "/v1/incidents/"+inc.IncidentID+"/replay", map[string]any{})
	if rec.Code != http.StatusConflict {
		t.Fatalf("replay before resolve status=%d, want 409: %s", rec.Code, rec.Body.String())
	}

	// 8. Simulate mid-resolve crash using ResolveWithOptions(BatchSize: 1) and then resume via POST /v1/resume (I8)!
	crashErr := errors.New("boom mid-resolve")
	_, err := resolve.ResolveWithOptions(ctx, client, inc.IncidentID, resolve.Options{
		BatchSize: 1,
		AfterBatchHook: func(batchIndex int) error {
			if batchIndex == 0 {
				return crashErr
			}
			return nil
		},
	})
	if !errors.Is(err, crashErr) {
		t.Fatalf("expected simulated crash, got %v", err)
	}

	// Call POST /v1/resume on a fresh api.Server -> must invoke our registered ResumeResolver and finish resolving -> REVIEW!
	freshSrv := api.NewServer(client)
	rec = doJSON(t, freshSrv, http.MethodPost, "/v1/resume", nil)
	if rec.Code != http.StatusOK {
		t.Fatalf("POST /v1/resume status=%d body=%s", rec.Code, rec.Body.String())
	}
	var resumeRes contain.ResumeResult
	if err := json.Unmarshal(rec.Body.Bytes(), &resumeRes); err != nil {
		t.Fatalf("decode resume result: %v", err)
	}
	foundResumed := false
	for _, id := range resumeRes.Resolved {
		if id == inc.IncidentID {
			foundResumed = true
		}
	}
	if !foundResumed {
		t.Fatalf("I8: expected %s in resume.Resolved, got %+v", inc.IncidentID, resumeRes)
	}

	// Verify entMerge merged cleanly, recIns deleted, entOverlap untouched, entHealthy untouched!
	if found, attrB, notes, _ := readEntity(t, client, entMerge); !found || attrB != "BASE" || notes != "human note preserved" {
		t.Fatalf("I7 merge failed on entMerge: found=%v attrB=%q notes=%q", found, attrB, notes)
	}
	if _, err := client.Single().ReadRow(ctx, "Records", spanner.Key{recIns}, []string{"RecordId"}); spanner.ErrCode(err) != codes.NotFound {
		t.Fatalf("expected recIns deleted, got err=%v", err)
	}
	if found, attrB, _, _ := readEntity(t, client, entOverlap); !found || attrB != "TIER_C" {
		t.Fatalf("I7 violated: entOverlap altered: found=%v attrB=%q", found, attrB)
	}
	if found, attrB, notes, sid := readEntity(t, client, entHealthy); !found || attrB != "TIER_B" || notes != "untouched" || sid != seed.StepID {
		t.Fatalf("I6 violated: entHealthy altered: found=%v attrB=%q notes=%q sid=%q", found, attrB, notes, sid)
	}

	// 9. GET /v1/incidents/{id}/reviews -> 1 OPEN OVERLAP review on entOverlap.
	rec = doJSON(t, freshSrv, http.MethodGet, "/v1/incidents/"+inc.IncidentID+"/reviews", nil)
	if rec.Code != http.StatusOK {
		t.Fatalf("GET reviews status=%d body=%s", rec.Code, rec.Body.String())
	}
	var revList struct {
		IncidentID string               `json:"incident_id"`
		Reviews    []resolve.ReviewItem `json:"reviews"`
	}
	if err := json.Unmarshal(rec.Body.Bytes(), &revList); err != nil {
		t.Fatalf("decode reviews: %v", err)
	}
	if len(revList.Reviews) != 1 || revList.Reviews[0].RowKey != rkOverlap || revList.Reviews[0].Reason != store.ReviewReasonOverlap {
		t.Fatalf("unexpected reviews list: %+v", revList.Reviews)
	}

	// 10. POST /v1/incidents/{id}/reviews with keep_current -> transitions incident to RESOLVED!
	rec = doJSON(t, freshSrv, http.MethodPost, "/v1/incidents/"+inc.IncidentID+"/reviews", map[string]any{
		"table":       "Entities",
		"row_key":     rkOverlap,
		"choice":      store.ReviewChoiceKeepCurrent,
		"resolved_by": "human-reviewer",
	})
	if rec.Code != http.StatusOK {
		t.Fatalf("POST review status=%d body=%s", rec.Code, rec.Body.String())
	}
	var revRes resolve.ResolveReviewResult
	if err := json.Unmarshal(rec.Body.Bytes(), &revRes); err != nil {
		t.Fatalf("decode review result: %v", err)
	}
	if revRes.IncidentPhase != store.IncidentPhaseResolved {
		t.Fatalf("expected RESOLVED after final review, got %+v", revRes)
	}

	// Verify POST /v1/incidents/{id}/resolve rerun is an idempotent no-op.
	rec = doJSON(t, freshSrv, http.MethodPost, "/v1/incidents/"+inc.IncidentID+"/resolve", nil)
	if rec.Code != http.StatusOK {
		t.Fatalf("rerun resolve status=%d body=%s", rec.Code, rec.Body.String())
	}
	var rerunRes resolve.ResolveResult
	if err := json.Unmarshal(rec.Body.Bytes(), &rerunRes); err != nil {
		t.Fatalf("decode rerun resolve: %v", err)
	}
	if !rerunRes.AlreadyFinal || rerunRes.Phase != store.IncidentPhaseResolved {
		t.Fatalf("expected AlreadyFinal RESOLVED, got %+v", rerunRes)
	}

	// 11. POST /v1/incidents/{id}/replay (M5.4, D6) -> re-queues ONLY intakeLegit (excludes intakeRoot).
	rec = doJSON(t, freshSrv, http.MethodPost, "/v1/incidents/"+inc.IncidentID+"/replay", map[string]any{"include_root": false})
	if rec.Code != http.StatusOK {
		t.Fatalf("POST replay status=%d body=%s", rec.Code, rec.Body.String())
	}
	var repRes replay.ReplayResult
	if err := json.Unmarshal(rec.Body.Bytes(), &repRes); err != nil {
		t.Fatalf("decode replay result: %v", err)
	}
	if len(repRes.Replayed) != 1 || repRes.Replayed[0].OriginalHandoffID != intakeLegit.HandoffIDs[0] || repRes.Replayed[0].AlreadyExisted {
		t.Fatalf("unexpected replay result: %+v", repRes)
	}

	// Replay again via HTTP -> idempotent!
	rec = doJSON(t, freshSrv, http.MethodPost, "/v1/incidents/"+inc.IncidentID+"/replay", map[string]any{"include_root": false})
	if rec.Code != http.StatusOK {
		t.Fatalf("POST replay rerun status=%d body=%s", rec.Code, rec.Body.String())
	}
	var repRes2 replay.ReplayResult
	if err := json.Unmarshal(rec.Body.Bytes(), &repRes2); err != nil {
		t.Fatalf("decode replay rerun: %v", err)
	}
	if len(repRes2.Replayed) != 1 || !repRes2.Replayed[0].AlreadyExisted || repRes2.Replayed[0].NewHandoffID != repRes.Replayed[0].NewHandoffID {
		t.Fatalf("expected idempotent replay rerun, got %+v", repRes2)
	}
}
