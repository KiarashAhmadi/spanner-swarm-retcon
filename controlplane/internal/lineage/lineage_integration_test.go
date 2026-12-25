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
	custPoison := "cust-p-" + uid
	custHealthy := "cust-h-" + uid
	orderPoison := "ord-p-" + uid
	ticketPoison := "tkt-p-" + uid

	rkCustPoison, _ := store.RowKey(custPoison)
	rkCustHealthy, _ := store.RowKey(custHealthy)
	rkOrderPoison, _ := store.RowKey(orderPoison)
	rkTicketPoison, _ := store.RowKey(ticketPoison)

	// Root s0 writes Customers[custPoison] and queues handoff h0.
	s0 := testdb.Commit(t, client, testdb.StepSpec{
		AgentID: "agent-0",
		Writes: []testdb.RowMutation{{
			TableName: "Customers",
			Op:        store.OpInsert,
			RowKey:    rkCustPoison,
			Columns: map[string]any{
				"CustomerId": custPoison,
				"Name":       "Alice",
				"Email":      "alice@example.com",
				"Tier":       "VIP",
			},
		}},
		Handoffs: []testdb.HandoffSpec{{
			ToAgent: "agent-2",
			Payload: map[string]any{"customer_id": custPoison},
		}},
	})
	h0 := s0.HandoffIDs[0]

	// Branch 1: s1 reads Customers[custPoison] from s0, inserts Orders[orderPoison].
	s1 := testdb.Commit(t, client, testdb.StepSpec{
		AgentID:    "agent-1",
		SnapshotTs: s0.CommitTs,
		Reads: []testdb.ReadInput{{
			SourceStepID: s0.StepID,
			TableName:    "Customers",
			RowKey:       rkCustPoison,
			SnapshotTs:   s0.CommitTs,
		}},
		Writes: []testdb.RowMutation{{
			TableName: "Orders",
			Op:        store.OpInsert,
			RowKey:    rkOrderPoison,
			Columns: map[string]any{
				"OrderId":     orderPoison,
				"CustomerId":  custPoison,
				"AmountCents": int64(10000),
				"DiscountPct": int64(50),
				"Status":      "PLACED",
			},
		}},
	})

	// Branch 2: s2 consumes handoff h0 from s0, inserts Tickets[ticketPoison].
	s2 := testdb.Commit(t, client, testdb.StepSpec{
		AgentID:         "agent-2",
		ConsumedHandoff: h0,
		SnapshotTs:      s0.CommitTs,
		Writes: []testdb.RowMutation{{
			TableName: "Tickets",
			Op:        store.OpInsert,
			RowKey:    rkTicketPoison,
			Columns: map[string]any{
				"TicketId":   ticketPoison,
				"CustomerId": custPoison,
				"Subject":    "VIP discount",
				"Body":       "Applied",
				"Status":     "OPEN",
			},
		}},
	})

	// Shared descendant s3 reads BOTH s1 (Orders) and s2 (Tickets), updates Customers[custPoison], queues pending action.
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
			{SourceStepID: s1.StepID, TableName: "Orders", RowKey: rkOrderPoison, SnapshotTs: maxSnap},
			{SourceStepID: s2.StepID, TableName: "Tickets", RowKey: rkTicketPoison, SnapshotTs: maxSnap},
		},
		Writes: []testdb.RowMutation{{
			TableName: "Customers",
			Op:        store.OpUpdate,
			RowKey:    rkCustPoison,
			Columns: map[string]any{
				"CustomerId": custPoison,
				"Notes":      "Confirmed VIP",
			},
		}},
		Actions: []testdb.ActionSpec{{
			ActionType: "issue_refund",
			Payload:    map[string]any{"amount_cents": 5000},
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
			ActionType: "send_email",
			Payload:    map[string]any{"to": "alice@example.com"},
			Status:     store.ActionStatusSent,
		}},
	})

	// Disconnected healthy subgraph (I6: must NOT appear in blast radius).
	healthy0 := testdb.Commit(t, client, testdb.StepSpec{
		AgentID: "healthy-agent",
		Writes: []testdb.RowMutation{{
			TableName: "Customers",
			Op:        store.OpInsert,
			RowKey:    rkCustHealthy,
			Columns: map[string]any{
				"CustomerId": custHealthy,
				"Name":       "Bob",
				"Email":      "bob@example.com",
				"Tier":       "STANDARD",
			},
		}},
		Handoffs: []testdb.HandoffSpec{{
			ToAgent: "healthy-agent-2",
			Payload: map[string]any{"ok": true},
		}},
		Actions: []testdb.ActionSpec{{
			ActionType: "send_email",
			Payload:    map[string]any{"to": "bob@example.com"},
		}},
	})
	healthy1 := testdb.Commit(t, client, testdb.StepSpec{
		AgentID:    "healthy-agent-2",
		SnapshotTs: healthy0.CommitTs,
		Reads: []testdb.ReadInput{{
			SourceStepID: healthy0.StepID,
			TableName:    "Customers",
			RowKey:       rkCustHealthy,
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

	// Expect 3 affected rows: Customers[custPoison] (2 commits in order), Orders[orderPoison], Tickets[ticketPoison].
	if len(cone.Rows) != 3 {
		t.Fatalf("len(cone.Rows) = %d, want 3: %+v", len(cone.Rows), cone.Rows)
	}
	custRow, ok := cone.Row("Customers", rkCustPoison)
	if !ok {
		t.Fatalf("missing Customers row %s", rkCustPoison)
	}
	wantCommitTimes := []time.Time{s0.CommitTs, s3.CommitTs}
	if len(custRow.CommitTimes) != len(wantCommitTimes) ||
		!custRow.CommitTimes[0].Equal(wantCommitTimes[0]) ||
		!custRow.CommitTimes[1].Equal(wantCommitTimes[1]) {
		t.Fatalf("Customers CommitTimes = %v, want %v", custRow.CommitTimes, wantCommitTimes)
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
	custID := "cust-carry-" + uid
	rkCust, _ := store.RowKey(custID)

	// 1. Poisoned step inserts Customers[custID].
	sPoison := testdb.Commit(t, client, testdb.StepSpec{
		AgentID: "poison-agent",
		Writes: []testdb.RowMutation{{
			TableName: "Customers",
			Op:        store.OpInsert,
			RowKey:    rkCust,
			Columns: map[string]any{
				"CustomerId": custID,
				"Name":       "Carol",
				"Email":      "carol@example.com",
				"Tier":       "VIP",
			},
		}},
	})

	// 2. Clean blind partial update overwrites RetconStepId without reading poisoned state.
	sCleanBlind := testdb.Commit(t, client, testdb.StepSpec{
		AgentID: "human-editor",
		Kind:    store.StepKindHuman,
		Writes: []testdb.RowMutation{{
			TableName: "Customers",
			Op:        store.OpUpdate,
			RowKey:    rkCust,
			Columns: map[string]any{
				"CustomerId": custID,
				"Notes":      "Updated phone number",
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
			TableName:    "Customers",
			RowKey:       rkCust,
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

	// 5. Record a RestoredTs in QuarantinedRows for a synthetic incident, then
	//    commit a post-restore reader with SnapshotTs >= RestoredTs.
	incidentID := uuid.NewString()
	restoredTs, err := client.Apply(ctx, []*spanner.Mutation{
		spanner.Insert(
			"QuarantinedRows",
			[]string{"TableName", "RowKey", "IncidentId", "PoisonTs", "RestoredTs"},
			[]any{"Customers", rkCust, incidentID, sPoison.CommitTs, spanner.CommitTimestamp},
		),
	})
	if err != nil {
		t.Fatalf("insert QuarantinedRows: %v", err)
	}

	sPostRestore := testdb.Commit(t, client, testdb.StepSpec{
		AgentID:    "post-restore-reader",
		SnapshotTs: restoredTs,
		Reads: []testdb.ReadInput{{
			SourceStepID: store.UntrackedSourceStepID,
			TableName:    "Customers",
			RowKey:       rkCust,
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
		"LineageActionsByStep":             "ActionsByStep",
		"LineageHandoffsByStep":            "HandoffsByStep",
		"LineageQuarantinedRowsByIncident": "QuarantinedRowsByIncident",
		"LineageRowCarryOpen":              "StepInputsByRow",
		"LineageRowCarryBounded":           "StepInputsByRow",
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
