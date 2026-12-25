//go:build integration

package api_test

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/google/uuid"

	"github.com/KiarashAhmadi/spanner-swarm-retcon/controlplane/internal/api"
	"github.com/KiarashAhmadi/spanner-swarm-retcon/controlplane/internal/contain"
	"github.com/KiarashAhmadi/spanner-swarm-retcon/controlplane/internal/store"
	"github.com/KiarashAhmadi/spanner-swarm-retcon/controlplane/internal/testdb"
)

func TestI8_CoordinatorHTTP_IncidentsAndResume(t *testing.T) {
	client := testdb.Client(t)

	// Build a small 4-step graph.
	s0 := testdb.Commit(t, client, testdb.StepSpec{AgentID: "http-a0"})
	runID := "run-http-" + uuid.NewString()[:8]
	s1 := testdb.Commit(t, client, testdb.StepSpec{AgentID: "http-a1", RunID: runID, TurnSeq: 1, PrevStepID: s0.StepID, SnapshotTs: s0.CommitTs})
	s2 := testdb.Commit(t, client, testdb.StepSpec{AgentID: "http-a1", RunID: runID, TurnSeq: 2, PrevStepID: s1.StepID, SnapshotTs: s1.CommitTs})
	_ = testdb.Commit(t, client, testdb.StepSpec{AgentID: "http-a1", RunID: runID, TurnSeq: 3, PrevStepID: s2.StepID, SnapshotTs: s2.CommitTs})

	// 1. Coordinator #1 crashes mid-containment (batchSize=1, fail after batch 1).
	crashErr := errors.New("coordinator #1 died mid-containment")
	srv1 := httptest.NewServer(api.NewServer(client, api.WithContainOptions(
		contain.WithBatchSize(1),
		contain.WithAfterBatchHook(func(_ context.Context, sweep, batch int) error {
			if sweep == 1 && batch == 1 {
				return crashErr
			}
			return nil
		}),
	)))
	defer srv1.Close()

	// Health check works.
	resp, err := http.Get(srv1.URL + "/health")
	if err != nil {
		t.Fatalf("GET /health: %v", err)
	}
	_ = resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("GET /health status = %d, want 200", resp.StatusCode)
	}

	// Flag step -> fails with 500 mid-containment, leaving CONTAINING state in Spanner.
	body := bytes.NewBufferString(`{"step_id":"` + s0.StepID + `","reason":"api i8 test","flagged_by":"op"}`)
	resp, err = http.Post(srv1.URL+"/v1/incidents", "application/json", body)
	if err != nil {
		t.Fatalf("POST /v1/incidents on crashing server: %v", err)
	}
	_ = resp.Body.Close()
	if resp.StatusCode != http.StatusInternalServerError {
		t.Fatalf("expected 500 on simulated crash, got %d", resp.StatusCode)
	}

	// 2. Coordinator #2 starts fresh and resumes via POST /v1/resume (I8).
	srv2 := httptest.NewServer(api.NewServer(client))
	defer srv2.Close()

	resp, err = http.Post(srv2.URL+"/v1/resume", "application/json", nil)
	if err != nil {
		t.Fatalf("POST /v1/resume: %v", err)
	}
	var resumeRes contain.ResumeResult
	if err := json.NewDecoder(resp.Body).Decode(&resumeRes); err != nil {
		t.Fatalf("decode resume response: %v", err)
	}
	_ = resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("POST /v1/resume status = %d, want 200 (res=%+v)", resp.StatusCode, resumeRes)
	}
	if len(resumeRes.Contained) == 0 {
		t.Fatalf("expected resumed contained incident, got %+v", resumeRes)
	}

	// 3. Re-posting the same step_id returns the existing CONTAINED incident idempotently.
	body2 := bytes.NewBufferString(`{"step_id":"` + s0.StepID + `","reason":"dup","flagged_by":"op"}`)
	resp, err = http.Post(srv2.URL+"/v1/incidents", "application/json", body2)
	if err != nil {
		t.Fatalf("POST /v1/incidents duplicate: %v", err)
	}
	var inc contain.Incident
	if err := json.NewDecoder(resp.Body).Decode(&inc); err != nil {
		t.Fatalf("decode incident: %v", err)
	}
	_ = resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("POST /v1/incidents status = %d, want 200", resp.StatusCode)
	}
	if inc.Phase != store.IncidentPhaseContained || inc.Steps != 4 || inc.ContainedAt == nil {
		t.Fatalf("unexpected incident after resume: %+v", inc)
	}

	// 4. GET /v1/incidents/{id} returns the same incident.
	resp, err = http.Get(srv2.URL + "/v1/incidents/" + inc.IncidentID)
	if err != nil {
		t.Fatalf("GET /v1/incidents/{id}: %v", err)
	}
	var got contain.Incident
	if err := json.NewDecoder(resp.Body).Decode(&got); err != nil {
		t.Fatalf("decode get incident: %v", err)
	}
	_ = resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("GET /v1/incidents/{id} status = %d, want 200", resp.StatusCode)
	}
	if got.IncidentID != inc.IncidentID || got.Phase != store.IncidentPhaseContained || got.Steps != 4 {
		t.Fatalf("GET /v1/incidents/{id} = %+v, want %+v", got, inc)
	}
}
