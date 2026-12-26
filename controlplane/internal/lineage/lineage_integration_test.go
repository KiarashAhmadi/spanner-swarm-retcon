//go:build integration

package lineage_test

import (
	"context"
	"fmt"
	"reflect"
	"testing"
	"time"

	"cloud.google.com/go/spanner"
	"github.com/google/uuid"

	"github.com/KiarashAhmadi/spanner-swarm-retcon/controlplane/internal/lineage"
	"github.com/KiarashAhmadi/spanner-swarm-retcon/controlplane/internal/store"
	"github.com/KiarashAhmadi/spanner-swarm-retcon/controlplane/internal/testdb"
)

func TestM1_4_I6_BlastRadius_BranchesSharedDescendantsAndHealthyIsolation(t *testing.T) {
	ctx := context.Background()
	client := testdb.Client(t)

	uid := uuid.NewString()[:8]
	entPoison := "ent-p-" + uid
	entHealthy := "ent-h-" + uid
	recPoison := "rec-p-" + uid
	assetPoison := "ast-p-" + uid

	rkEntPoison, _ := store.RowKey(entPoison)
	rkEntHealthy, _ := store.RowKey(entHealthy)
	rkRecPoison, _ := store.RowKey(recPoison)
	rkAssetPoison, _ := store.RowKey(assetPoison)

	// Root s0 writes Entities[entPoison] and queues handoff h0.
	s0 := testdb.Commit(t, client, testdb.StepSpec{
		AgentID: "agent-0",
		Writes: []testdb.RowMutation{{
			TableName: "Entities",
			Op:        store.OpInsert,
			RowKey:    rkEntPoison,
			Columns: map[string]any{
				"EntityId": entPoison,
				"Label":    "Alpha",
				"AttrA":    "alpha@example.com",
				"AttrB":    "ELEVATED",
			},
		}},
		Handoffs: []testdb.HandoffSpec{{
			ToAgent: "agent-2",
			Payload: map[string]any{"entity_id": entPoison},
		}},
	})
	h0 := s0.HandoffIDs[0]

	// Branch 1: s1 reads Entities[entPoison] from s0, inserts Records[recPoison].
	s1 := testdb.Commit(t, client, testdb.StepSpec{
		AgentID:    "agent-1",
		SnapshotTs: s0.CommitTs,
		Reads: []testdb.ReadInput{{
			SourceStepID: s0.StepID,
			TableName:    "Entities",
			RowKey:       rkEntPoison,
			SnapshotTs:   s0.CommitTs,
		}},
		Writes: []testdb.RowMutation{{
			TableName: "Records",
			Op:        store.OpInsert,
			RowKey:    rkRecPoison,
			Columns: map[string]any{
				"RecordId": recPoison,
				"EntityId": entPoison,
				"Amount":   int64(10000),
				"Score":    int64(50),
				"State":    "ACTIVE",
			},
		}},
	})

	// Branch 2: s2 consumes handoff h0 from s0, inserts app.Assets[assetPoison].
	s2 := testdb.Commit(t, client, testdb.StepSpec{
		AgentID:         "agent-2",
		ConsumedHandoff: h0,
		SnapshotTs:      s0.CommitTs,
		Writes: []testdb.RowMutation{{
			TableName: "app.Assets",
			Op:        store.OpInsert,
			RowKey:    rkAssetPoison,
			Columns: map[string]any{
				"AssetId":       assetPoison,
				"OwnerEntityId": entPoison,
				"Status":        "OPEN",
				"Value":         int64(100),
			},
		}},
	})

	// Shared descendant s3 reads BOTH s1 (Records) and s2 (app.Assets), updates Entities[entPoison], queues pending action.
	maxSnap := s2.CommitTs
	if s1.CommitTs.After(maxSnap) {
		maxSnap = s1.CommitTs
	}
	s3 := testdb.Commit(t, client, testdb.StepSpec{
		AgentID:    "agent-3",
		RunID:      "run-s3-" + uid,
		TurnSeq:    1,
		SnapshotTs: maxSnap,
		Reads: []testdb.ReadInput{
			{SourceStepID: s1.StepID, TableName: "Records", RowKey: rkRecPoison, SnapshotTs: maxSnap},
			{SourceStepID: s2.StepID, TableName: "app.Assets", RowKey: rkAssetPoison, SnapshotTs: maxSnap},
		},
		Writes: []testdb.RowMutation{{
			TableName: "Entities",
			Op:        store.OpUpdate,
			RowKey:    rkEntPoison,
			Columns: map[string]any{
				"EntityId": entPoison,
				"Notes":    "Confirmed elevated",
			},
		}},
		Actions: []testdb.ActionSpec{{
			ActionType: "dispatch_webhook",
			Payload:    map[string]any{"amount": 5000},
			Status:     store.ActionStatusPending,
		}},
	})

	// Turn-chained s4 (PrevStepId = s3) queues another handoff and a SENT action.
	s4 := testdb.Commit(t, client, testdb.StepSpec{
		AgentID:    "agent-3",
		RunID:      "run-s3-" + uid,
		TurnSeq:    2,
		PrevStepID: s3.StepID,
		SnapshotTs: s3.CommitTs,
		Handoffs: []testdb.HandoffSpec{{
			ToAgent: "agent-5",
			Payload: map[string]any{"followup": true},
		}},
		Actions: []testdb.ActionSpec{{
			ActionType: "send_notice",
			Payload:    map[string]any{"to": "alpha@example.com"},
			Status:     store.ActionStatusSent,
		}},
	})

	// Disconnected healthy subgraph (I6: must NOT appear in blast radius).
	healthy0 := testdb.Commit(t, client, testdb.StepSpec{
		AgentID: "healthy-agent",
		Writes: []testdb.RowMutation{{
			TableName: "Entities",
			Op:        store.OpInsert,
			RowKey:    rkEntHealthy,
			Columns: map[string]any{
				"EntityId": entHealthy,
				"Label":    "Beta",
				"AttrA":    "beta@example.com",
				"AttrB":    "BASE",
			},
		}},
		Handoffs: []testdb.HandoffSpec{{
			ToAgent: "healthy-agent-2",
			Payload: map[string]any{"ok": true},
		}},
		Actions: []testdb.ActionSpec{{
			ActionType: "send_notice",
			Payload:    map[string]any{"to": "beta@example.com"},
		}},
	})
	healthy1 := testdb.Commit(t, client, testdb.StepSpec{
		AgentID:    "healthy-agent-2",
		SnapshotTs: healthy0.CommitTs,
		Reads: []testdb.ReadInput{{
			SourceStepID: healthy0.StepID,
			TableName:    "Entities",
			RowKey:       rkEntHealthy,
			SnapshotTs:   healthy0.CommitTs,
		}},
	})

	ro := client.ReadOnlyTransaction().WithTimestampBound(spanner.StrongRead())
	defer ro.Close()

	cone, err := lineage.BlastRadius(ctx, ro, s0.StepID, "")
	if err != nil {
		t.Fatalf("BlastRadius error: %v", err)
	}

	wantSteps := []string{s0.StepID, s1.StepID, s2.StepID, s3.StepID, s4.StepID}
	if !reflect.DeepEqual(cone.StepIDs(), wantSteps) {
		t.Fatalf("steps = %v, want %v", cone.StepIDs(), wantSteps)
	}
	if cone.HasStep(healthy0.StepID) || cone.HasStep(healthy1.StepID) {
		t.Fatalf("healthy steps leaked into cone: %v", cone.StepIDs())
	}

	// Expect 3 affected rows: Entities[entPoison] (2 commits in order), Records[recPoison], app.Assets[assetPoison].
	if len(cone.Rows) != 3 {
		t.Fatalf("len(cone.Rows) = %d, want 3: %+v", len(cone.Rows), cone.Rows)
	}
	entRow, ok := cone.Row("Entities", rkEntPoison)
	if !ok {
		t.Fatalf("missing Entities row %s", rkEntPoison)
	}
	wantCommitTimes := []time.Time{s0.CommitTs, s3.CommitTs}
	if len(entRow.CommitTimes) != len(wantCommitTimes) ||
		!entRow.CommitTimes[0].Equal(wantCommitTimes[0]) ||
		!entRow.CommitTimes[1].Equal(wantCommitTimes[1]) {
		t.Fatalf("Entities CommitTimes = %v, want %v", entRow.CommitTimes, wantCommitTimes)
	}

	// Expect exact 2 handoffs (h0 consumed, s4's queued) and 2 actions (s3's pending, s4's sent).
	wantHandoffs := map[string]bool{h0: true, s4.HandoffIDs[0]: true}
	if len(cone.Handoffs) != len(wantHandoffs) {
		t.Fatalf("len(cone.Handoffs) = %d, want 2: %+v", len(cone.Handoffs), cone.Handoffs)
	}
	for _, h := range cone.Handoffs {
		if !wantHandoffs[h.HandoffID] {
			t.Fatalf("unexpected handoff %q in cone", h.HandoffID)
		}
	}

	wantActions := map[string]bool{s3.ActionIDs[0]: true, s4.ActionIDs[0]: true}
	if len(cone.Actions) != len(wantActions) {
		t.Fatalf("len(cone.Actions) = %d, want 2: %+v", len(cone.Actions), cone.Actions)
	}
	for _, a := range cone.Actions {
		if !wantActions[a.ActionID] {
			t.Fatalf("unexpected action %q in cone", a.ActionID)
		}
	}
}

func TestM1_4_BlastRadius_CarriedTaintAndRestoredBound(t *testing.T) {
	ctx := context.Background()
	client := testdb.Client(t)

	uid := uuid.NewString()[:8]
	entID := "ent-carry-" + uid
	rkEnt, _ := store.RowKey(entID)

	// 1. Poisoned step inserts Entities[entID].
	sPoison := testdb.Commit(t, client, testdb.StepSpec{
		AgentID: "poison-agent",
		Writes: []testdb.RowMutation{{
			TableName: "Entities",
			Op:        store.OpInsert,
			RowKey:    rkEnt,
			Columns: map[string]any{
				"EntityId": entID,
				"Label":    "Gamma",
				"AttrA":    "gamma@example.com",
				"AttrB":    "ELEVATED",
			},
		}},
	})

	// 2. Clean blind partial update overwrites RetconStepId without reading poisoned state.
	sCleanBlind := testdb.Commit(t, client, testdb.StepSpec{
		AgentID: "human-editor",
		Kind:    store.StepKindHuman,
		Writes: []testdb.RowMutation{{
			TableName: "Entities",
			Op:        store.OpUpdate,
			RowKey:    rkEnt,
			Columns: map[string]any{
				"EntityId": entID,
				"Notes":    "Updated metadata",
			},
		}},
	})

	// 3. Reader after clean partial update has SourceStepId = sCleanBlind (NOT sPoison!),
	//    but SnapshotTs >= sPoison.CommitTs, so row-carry MUST catch it!
	sCarried := testdb.Commit(t, client, testdb.StepSpec{
		AgentID:    "downstream-reader",
		SnapshotTs: sCleanBlind.CommitTs,
		Reads: []testdb.ReadInput{{
			SourceStepID: sCleanBlind.StepID,
			TableName:    "Entities",
			RowKey:       rkEnt,
			SnapshotTs:   sCleanBlind.CommitTs,
		}},
	})

	// 4. Downstream of sCarried via TURN edge must also be in the cone.
	sAfterCarried := testdb.Commit(t, client, testdb.StepSpec{
		AgentID:    "downstream-reader",
		RunID:      "run-carry-" + uid,
		TurnSeq:    2,
		PrevStepID: sCarried.StepID,
		SnapshotTs: sCarried.CommitTs,
	})

	// 5. Record a RestoredTs in retcon.QuarantinedRows for a synthetic incident, then
	//    commit a post-restore reader with SnapshotTs >= RestoredTs.
	incidentID := uuid.NewString()
	restoredTs, err := client.Apply(ctx, []*spanner.Mutation{
		spanner.Insert(
			store.TableQuarantinedRows,
			[]string{"TableName", "RowKey", "IncidentId", "PoisonTs", "RestoredTs"},
			[]any{"Entities", rkEnt, incidentID, sPoison.CommitTs, spanner.CommitTimestamp},
		),
	})
	if err != nil {
		t.Fatalf("insert retcon.QuarantinedRows: %v", err)
	}

	sPostRestore := testdb.Commit(t, client, testdb.StepSpec{
		AgentID:    "post-restore-reader",
		SnapshotTs: restoredTs,
		Reads: []testdb.ReadInput{{
			SourceStepID: store.UntrackedSourceStepID,
			TableName:    "Entities",
			RowKey:       rkEnt,
			SnapshotTs:   restoredTs,
		}},
	})

	ro := client.ReadOnlyTransaction().WithTimestampBound(spanner.StrongRead())
	defer ro.Close()

	cone, err := lineage.BlastRadius(ctx, ro, sPoison.StepID, incidentID)
	if err != nil {
		t.Fatalf("BlastRadius error: %v", err)
	}

	want := []string{sPoison.StepID, sCarried.StepID, sAfterCarried.StepID}
	if !reflect.DeepEqual(cone.StepIDs(), want) {
		t.Fatalf("steps = %v, want %v", cone.StepIDs(), want)
	}
	if cone.HasStep(sCleanBlind.StepID) {
		t.Fatal("blind healthy writer must NOT be contaminated")
	}
	if cone.HasStep(sPostRestore.StepID) {
		t.Fatal("post-restore reader (SnapshotTs >= RestoredTs) must NOT be contaminated")
	}
}

func TestLineageQueryPlans_NoFullTableScan(t *testing.T) {
	ctx := context.Background()
	client := testdb.Client(t)

	expectedIndex := map[string]string{
		"LineageActionsByStep":             store.IndexActionsByStep,
		"LineageHandoffsByStep":            store.IndexHandoffsByStep,
		"LineageQuarantinedRowsByIncident": store.IndexQuarantinedRowsByIncident,
		"LineageRowCarryBatched":           store.IndexStepInputsByRow,
	}

	for name, stmt := range lineage.QueryStatementsForPlanCheck() {
		t.Run(name, func(t *testing.T) {
			plan, err := client.Single().AnalyzeQuery(ctx, stmt)
			if err != nil {
				t.Fatalf("AnalyzeQuery(%s) error: %v", name, err)
			}
			wantIdx := expectedIndex[name]
			foundIndexScan := false
			for _, node := range plan.GetPlanNodes() {
				md := node.GetMetadata().AsMap()
				for _, k := range []string{"Full scan", "full_scan"} {
					if fullScan, ok := md[k]; ok && fmt.Sprint(fullScan) == "true" {
						t.Errorf("%s plan has %s=true on node %s (%v)", name, k, node.GetDisplayName(), md)
					}
				}
				if scanType, _ := md["scan_type"].(string); scanType == "IndexScan" {
					if target, _ := md["scan_target"].(string); wantIdx != "" && target == wantIdx {
						foundIndexScan = true
					}
				}
			}
			if wantIdx != "" && !foundIndexScan {
				t.Errorf("%s plan did not include IndexScan on %s", name, wantIdx)
			}
		})
	}
}
