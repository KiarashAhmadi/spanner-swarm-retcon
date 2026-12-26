//go:build integration

package replay_test

import (
	"context"
	"errors"
	"testing"

	"cloud.google.com/go/spanner"
	"github.com/google/uuid"
	"google.golang.org/api/iterator"

	"github.com/KiarashAhmadi/spanner-swarm-retcon/controlplane/internal/replay"
	"github.com/KiarashAhmadi/spanner-swarm-retcon/controlplane/internal/store"
	"github.com/KiarashAhmadi/spanner-swarm-retcon/controlplane/internal/testdb"
)

func TestM5_4_HealingReplay_RequeuesLegitimateWorkAndIsIdempotent(t *testing.T) {
	ctx := context.Background()
	client := testdb.Client(t)

	// 1. External healthy senders enqueue two handoffs:
	//    - hRoot -> consumed by FlaggedStepId (root of poison)
	//    - hLegit -> consumed by a downstream contaminated step
	extSender1 := testdb.Commit(t, client, testdb.StepSpec{
		AgentID: "intake-agent",
		Handoffs: []testdb.HandoffSpec{
			{ToAgent: "agent-7", Payload: map[string]any{"item": "injected-input"}},
		},
	})
	hRoot := extSender1.HandoffIDs[0]

	extSender2 := testdb.Commit(t, client, testdb.StepSpec{
		AgentID: "intake-agent",
		Handoffs: []testdb.HandoffSpec{
			{ToAgent: "agent-8", Payload: map[string]any{"item": "valid-work-item", "priority": "high"}},
		},
	})
	hLegit := extSender2.HandoffIDs[0]

	// 2. Root poisoned step consumes hRoot and sends an internal poisoned handoff hInternal.
	rootPoison := testdb.Commit(t, client, testdb.StepSpec{
		AgentID:         "agent-7",
		ConsumedHandoff: hRoot,
		Handoffs: []testdb.HandoffSpec{
			{ToAgent: "agent-9", Payload: map[string]any{"msg": "poisoned handoff"}},
		},
	})
	hInternal := rootPoison.HandoffIDs[0]

	// 3. Downstream contaminated step consumes hLegit (from clean external sender) and reads rootPoison.
	childPoison := testdb.Commit(t, client, testdb.StepSpec{
		AgentID:         "agent-8",
		ConsumedHandoff: hLegit,
		Reads: []testdb.ReadInput{
			{SourceStepID: rootPoison.StepID, TableName: "Entities", RowKey: `["e42"]`},
		},
	})

	// Another contaminated step consumes hInternal (sender is INSIDE the cone -> must NOT be replayed).
	leafPoison := testdb.Commit(t, client, testdb.StepSpec{
		AgentID:         "agent-9",
		ConsumedHandoff: hInternal,
	})

	coneSteps := map[string]bool{
		rootPoison.StepID:  true,
		childPoison.StepID: true,
		leafPoison.StepID:  true,
	}

	// Create incident initially in CONTAINED phase -> replay must reject with ErrNotResolved.
	incidentID := uuid.NewString()
	_, err := client.Apply(ctx, []*spanner.Mutation{
		spanner.InsertMap(store.TableIncidents, map[string]any{
			"IncidentId":    incidentID,
			"FlaggedStepId": rootPoison.StepID,
			"Reason":        "test replay",
			"FlaggedBy":     "tester",
			"Phase":         store.IncidentPhaseContained,
			"Sweeps":        int64(1),
			"CreatedAt":     spanner.CommitTimestamp,
			"ContainedAt":   spanner.CommitTimestamp,
		}),
	})
	if err != nil {
		t.Fatalf("insert incident: %v", err)
	}

	if _, err := replay.ReplayWithCone(ctx, client, incidentID, rootPoison.StepID, coneSteps, false); !errors.Is(err, replay.ErrNotResolved) {
		t.Fatalf("expected ErrNotResolved while CONTAINED, got %v", err)
	}

	// Transition incident to RESOLVED.
	if _, err := client.Apply(ctx, []*spanner.Mutation{
		spanner.UpdateMap(store.TableIncidents, map[string]any{
			"IncidentId": incidentID,
			"Phase":      store.IncidentPhaseResolved,
			"ResolvedAt": spanner.CommitTimestamp,
		}),
	}); err != nil {
		t.Fatalf("mark incident RESOLVED: %v", err)
	}

	// Replay with includeRoot=false: ONLY hLegit should be replayed!
	res, err := replay.ReplayWithCone(ctx, client, incidentID, rootPoison.StepID, coneSteps, false)
	if err != nil {
		t.Fatalf("ReplayWithCone(includeRoot=false): %v", err)
	}
	if len(res.Replayed) != 1 {
		t.Fatalf("expected 1 replayed handoff, got %+v", res.Replayed)
	}
	rh := res.Replayed[0]
	if rh.OriginalHandoffID != hLegit || rh.ToAgent != "agent-8" || rh.AlreadyExisted || rh.NewHandoffID == "" {
		t.Fatalf("unexpected replayed handoff: %+v", rh)
	}
	if res.StepID == "" {
		t.Fatalf("expected RETCON StepID to be set")
	}

	// Verify the new retcon.Handoffs row has ReplayOf=hLegit, Status=QUEUED, StepId=RETCON step, and original payload preserved.
	var stepID, status, replayOf, toAgent string
	var payload spanner.NullJSON
	hRow, err := client.Single().ReadRow(ctx, store.TableHandoffs, spanner.Key{rh.NewHandoffID}, []string{"StepId", "Status", "ReplayOf", "ToAgent", "Payload"})
	if err != nil {
		t.Fatalf("read replayed Handoffs row: %v", err)
	}
	if err := hRow.Columns(&stepID, &status, &replayOf, &toAgent, &payload); err != nil {
		t.Fatalf("scan replayed Handoffs row: %v", err)
	}
	if stepID != res.StepID || status != store.HandoffStatusQueued || replayOf != hLegit || toAgent != "agent-8" {
		t.Fatalf("unexpected replayed Handoffs row: stepID=%q status=%q replayOf=%q toAgent=%q", stepID, status, replayOf, toAgent)
	}

	// Verify retcon_HandoffQueue contains the queued message for rh.NewHandoffID.
	qIter := client.Single().Query(ctx, spanner.Statement{
		SQL:    "SELECT HandoffId FROM " + store.QueueHandoff + " WHERE HandoffId = @hid",
		Params: map[string]any{"hid": rh.NewHandoffID},
	})
	qRow, err := qIter.Next()
	qIter.Stop()
	if err == iterator.Done || err != nil {
		t.Fatalf("expected retcon_HandoffQueue message for %s, got err=%v", rh.NewHandoffID, err)
	}
	var qID string
	if err := qRow.Columns(&qID); err != nil || qID != rh.NewHandoffID {
		t.Fatalf("unexpected retcon_HandoffQueue row: id=%q err=%v", qID, err)
	}

	// Verify idempotency: running replay again returns AlreadyExisted=true with same NewHandoffID and no new step.
	res2, err := replay.ReplayWithCone(ctx, client, incidentID, rootPoison.StepID, coneSteps, false)
	if err != nil {
		t.Fatalf("second ReplayWithCone: %v", err)
	}
	if res2.StepID != "" || len(res2.Replayed) != 1 || !res2.Replayed[0].AlreadyExisted || res2.Replayed[0].NewHandoffID != rh.NewHandoffID {
		t.Fatalf("expected idempotent replay result, got %+v", res2)
	}

	// Verify re-queued handoff can be consumed by a new clean agent step committing clean lineage!
	cleanConsumer := testdb.Commit(t, client, testdb.StepSpec{
		AgentID:         "agent-8",
		ConsumedHandoff: rh.NewHandoffID,
	})
	// Check retcon.StepInputs recorded HANDOFF edge from RETCON step -> cleanConsumer.
	inIter := client.Single().Query(ctx, spanner.Statement{
		SQL:    `SELECT SourceStepId, Kind, RowKey FROM retcon.StepInputs WHERE StepId = @sid`,
		Params: map[string]any{"sid": cleanConsumer.StepID},
	})
	inRow, err := inIter.Next()
	inIter.Stop()
	if err != nil {
		t.Fatalf("query StepInputs for cleanConsumer: %v", err)
	}
	var srcStep, inKind, inRK string
	if err := inRow.Columns(&srcStep, &inKind, &inRK); err != nil {
		t.Fatalf("scan StepInputs: %v", err)
	}
	if srcStep != res.StepID || inKind != store.InputKindHandoff || inRK != rh.NewHandoffID {
		t.Fatalf("unexpected StepInputs for clean consumer: (%q, %q, %q)", srcStep, inKind, inRK)
	}

	// Verify includeRoot=true also replays hRoot (while keeping hLegit idempotent).
	resRoot, err := replay.ReplayWithCone(ctx, client, incidentID, rootPoison.StepID, coneSteps, true)
	if err != nil {
		t.Fatalf("ReplayWithCone(includeRoot=true): %v", err)
	}
	if len(resRoot.Replayed) != 2 {
		t.Fatalf("expected 2 replayed handoffs with includeRoot=true, got %+v", resRoot.Replayed)
	}
	foundRoot := false
	for _, item := range resRoot.Replayed {
		if item.OriginalHandoffID == hRoot && !item.AlreadyExisted {
			foundRoot = true
		}
		if item.OriginalHandoffID == hLegit && !item.AlreadyExisted {
			t.Errorf("expected hLegit to be AlreadyExisted=true on includeRoot=true rerun")
		}
	}
	if !foundRoot {
		t.Fatalf("expected hRoot to be newly replayed when includeRoot=true, got %+v", resRoot.Replayed)
	}
}
