//go:build integration

package contain_test

import (
	"context"
	"errors"
	"fmt"
	"testing"
	"time"

	"cloud.google.com/go/spanner"
	"github.com/google/uuid"
	"google.golang.org/api/iterator"

	"github.com/KiarashAhmadi/spanner-swarm-retcon/controlplane/internal/contain"
	"github.com/KiarashAhmadi/spanner-swarm-retcon/controlplane/internal/store"
	"github.com/KiarashAhmadi/spanner-swarm-retcon/controlplane/internal/testdb"
)

func TestI4_I6_ContainmentAtomicQueueDeleteAndHealthyIsolation(t *testing.T) {
	ctx := context.Background()
	client := testdb.Client(t)

	uid := uuid.NewString()[:8]
	entPoison := "ent-c4-" + uid
	entHealthy := "ent-h4-" + uid
	rkPoison, _ := store.RowKey(entPoison)
	rkHealthy, _ := store.RowKey(entHealthy)

	pastHold := time.Now().UTC().Add(-time.Minute)

	// Poisoned root s0 writes Entities[entPoison], sends handoff hConsumed, and queues a PENDING action on root itself.
	s0 := testdb.Commit(t, client, testdb.StepSpec{
		AgentID: "poison-0",
		Writes: []testdb.RowMutation{{
			TableName: "Entities",
			Op:        store.OpInsert,
			RowKey:    rkPoison,
			Columns: map[string]any{
				"EntityId": entPoison,
				"Label":    "Poison",
				"AttrA":    "p@example.com",
				"AttrB":    "ELEVATED",
			},
		}},
		Handoffs: []testdb.HandoffSpec{{
			ToAgent: "poison-1",
			Payload: map[string]any{"task": "process"},
		}},
		Actions: []testdb.ActionSpec{{
			ActionType: "dispatch_webhook",
			Payload:    map[string]any{"amount": 100},
			Status:     store.ActionStatusPending,
			HoldUntil:  &pastHold,
		}},
	})
	hConsumed := s0.HandoffIDs[0]
	actRootPending := s0.ActionIDs[0]

	// Downstream s1 consumes hConsumed, updates Entities[entPoison] again (later CommitTs),
	// queues PENDING/SENDING/SENT actions and a QUEUED handoff.
	s1 := testdb.Commit(t, client, testdb.StepSpec{
		AgentID:         "poison-1",
		ConsumedHandoff: hConsumed,
		SnapshotTs:      s0.CommitTs,
		Writes: []testdb.RowMutation{{
			TableName: "Entities",
			Op:        store.OpUpdate,
			RowKey:    rkPoison,
			Columns: map[string]any{
				"EntityId": entPoison,
				"Notes":    "Updated by s1",
			},
		}},
		Handoffs: []testdb.HandoffSpec{{
			ToAgent: "poison-2",
			Payload: map[string]any{"task": "followup"},
		}},
		Actions: []testdb.ActionSpec{
			{ActionType: "dispatch_webhook", Payload: map[string]any{"n": 1}, Status: store.ActionStatusPending, HoldUntil: &pastHold},
			{ActionType: "dispatch_webhook", Payload: map[string]any{"n": 2}, Status: store.ActionStatusSending, HoldUntil: &pastHold},
			{ActionType: "send_notice", Payload: map[string]any{"n": 3}, Status: store.ActionStatusSent, HoldUntil: &pastHold},
		},
	})
	hQueued := s1.HandoffIDs[0]
	actPending := s1.ActionIDs[0]
	actSending := s1.ActionIDs[1]
	actSent := s1.ActionIDs[2]

	// Healthy step with its own row, pending action, and queued handoff (I6).
	healthy := testdb.Commit(t, client, testdb.StepSpec{
		AgentID: "healthy-agent",
		Writes: []testdb.RowMutation{{
			TableName: "Entities",
			Op:        store.OpInsert,
			RowKey:    rkHealthy,
			Columns: map[string]any{
				"EntityId": entHealthy,
				"Label":    "Healthy",
				"AttrA":    "h@example.com",
				"AttrB":    "BASE",
			},
		}},
		Handoffs: []testdb.HandoffSpec{{
			ToAgent: "healthy-next",
			Payload: map[string]any{"ok": true},
		}},
		Actions: []testdb.ActionSpec{{
			ActionType: "dispatch_webhook",
			Payload:    map[string]any{"healthy": true},
			Status:     store.ActionStatusPending,
			HoldUntil:  &pastHold,
		}},
	})
	hHealthy := healthy.HandoffIDs[0]
	actHealthy := healthy.ActionIDs[0]

	runner := contain.NewRunner(client)
	inc, err := runner.FlagAndContain(ctx, contain.FlagRequest{
		StepID:    s0.StepID,
		Reason:    "prompt injection",
		FlaggedBy: "test-operator",
	})
	if err != nil {
		t.Fatalf("FlagAndContain error: %v", err)
	}
	if inc.Phase != store.IncidentPhaseContained {
		t.Fatalf("phase = %q, want CONTAINED", inc.Phase)
	}
	if inc.Steps != 2 {
		t.Fatalf("steps = %d, want 2", inc.Steps)
	}
	if inc.ContainedAt == nil {
		t.Fatal("ContainedAt must be set")
	}

	// Verify duplicate FlagAndContain returns the same incident.
	dup, err := runner.FlagAndContain(ctx, contain.FlagRequest{
		StepID:    s0.StepID,
		Reason:    "second call",
		FlaggedBy: "test-operator",
	})
	if err != nil {
		t.Fatalf("duplicate FlagAndContain error: %v", err)
	}
	if dup.IncidentID != inc.IncidentID {
		t.Fatalf("duplicate returned %q, want %q", dup.IncidentID, inc.IncidentID)
	}

	ro := client.ReadOnlyTransaction().WithTimestampBound(spanner.StrongRead())
	defer ro.Close()

	// Verify poisoned steps quarantined, healthy step clean (I6).
	assertStepStatus(t, ctx, ro, s0.StepID, store.StepStatusQuarantined, inc.IncidentID)
	assertStepStatus(t, ctx, ro, s1.StepID, store.StepStatusQuarantined, inc.IncidentID)
	assertStepStatus(t, ctx, ro, healthy.StepID, store.StepStatusClean, "")

	// Verify retcon.QuarantinedRows has minimum PoisonTs (s0.CommitTs, not s1.CommitTs).
	qrRow, err := ro.ReadRow(ctx, store.TableQuarantinedRows, spanner.Key{"Entities", rkPoison, inc.IncidentID}, []string{"PoisonTs", "RestoredTs"})
	if err != nil {
		t.Fatalf("read retcon.QuarantinedRows: %v", err)
	}
	var poisonTs time.Time
	var restoredTs spanner.NullTime
	if err := qrRow.Columns(&poisonTs, &restoredTs); err != nil {
		t.Fatalf("scan QuarantinedRows: %v", err)
	}
	if !poisonTs.Equal(s0.CommitTs) {
		t.Fatalf("QuarantinedRows.PoisonTs = %v, want minimum %v", poisonTs, s0.CommitTs)
	}
	if restoredTs.Valid {
		t.Fatalf("QuarantinedRows.RestoredTs should be NULL, got %v", restoredTs.Time)
	}

	// Verify retcon.Actions statuses and retcon_ActionQueue deletions (I4).
	assertActionStatus(t, ctx, ro, actRootPending, store.ActionStatusCancelled, inc.IncidentID)
	assertActionStatus(t, ctx, ro, actPending, store.ActionStatusCancelled, inc.IncidentID)
	assertActionStatus(t, ctx, ro, actSending, store.ActionStatusCompensationRequired, inc.IncidentID)
	assertActionStatus(t, ctx, ro, actSent, store.ActionStatusCompensationRequired, inc.IncidentID)
	assertActionStatus(t, ctx, ro, actHealthy, store.ActionStatusPending, "")

	assertQueueRowExists(t, ctx, ro, store.QueueAction, "ActionId", actRootPending, false)
	assertQueueRowExists(t, ctx, ro, store.QueueAction, "ActionId", actPending, false)
	assertQueueRowExists(t, ctx, ro, store.QueueAction, "ActionId", actHealthy, true)

	// Verify retcon.Handoffs statuses and retcon_HandoffQueue deletions (I4).
	assertHandoffStatus(t, ctx, ro, hQueued, store.HandoffStatusCancelled, inc.IncidentID)
	assertHandoffStatus(t, ctx, ro, hConsumed, store.HandoffStatusConsumed, "")
	assertHandoffStatus(t, ctx, ro, hHealthy, store.HandoffStatusQueued, "")

	assertQueueRowExists(t, ctx, ro, store.QueueHandoff, "HandoffId", hQueued, false)
	assertQueueRowExists(t, ctx, ro, store.QueueHandoff, "HandoffId", hHealthy, true)

	// Confirm RECEIVE_retcon_ActionQueue and RECEIVE_retcon_HandoffQueue do NOT deliver cancelled messages
	// while still delivering untouched healthy messages (confirms real Spanner queue kill switch).
	receivedActions := receiveQueueIDs(t, ctx, client, "SELECT ActionId FROM RECEIVE_retcon_ActionQueue(max_duration=>'2s')")
	if receivedActions[actRootPending] || receivedActions[actPending] {
		t.Fatalf("cancelled action(s) still delivered by RECEIVE_retcon_ActionQueue: %v", receivedActions)
	}
	if !receivedActions[actHealthy] {
		t.Fatalf("healthy action %s was not delivered by RECEIVE_retcon_ActionQueue: %v", actHealthy, receivedActions)
	}

	receivedHandoffs := receiveQueueIDs(t, ctx, client, "SELECT HandoffId FROM RECEIVE_retcon_HandoffQueue(max_duration=>'2s')")
	if receivedHandoffs[hQueued] {
		t.Fatalf("cancelled handoff %s still delivered by RECEIVE_retcon_HandoffQueue: %v", hQueued, receivedHandoffs)
	}
	if !receivedHandoffs[hHealthy] {
		t.Fatalf("healthy handoff %s was not delivered by RECEIVE_retcon_HandoffQueue: %v", hHealthy, receivedHandoffs)
	}

	// Clean up healthy queue messages so subsequent tests on the shared DB stay clean.
	_, _ = client.Apply(ctx, []*spanner.Mutation{
		spanner.Ack(store.QueueAction, spanner.Key{actHealthy}, spanner.WithIgnoreNotFound(true)),
		spanner.Ack(store.QueueHandoff, spanner.Key{hHealthy}, spanner.WithIgnoreNotFound(true)),
	})
}

func TestI5_ContainmentCatchesMidSweepCommitOnStrongRead(t *testing.T) {
	ctx := context.Background()
	client := testdb.Client(t)

	uid := uuid.NewString()[:8]
	entID := "ent-i5-" + uid
	rkEnt, _ := store.RowKey(entID)

	s0 := testdb.Commit(t, client, testdb.StepSpec{
		AgentID: "a0",
		Writes: []testdb.RowMutation{{
			TableName: "Entities",
			Op:        store.OpInsert,
			RowKey:    rkEnt,
			Columns: map[string]any{
				"EntityId": entID,
				"Label":    "MidSweep",
				"AttrA":    "ms@example.com",
				"AttrB":    "ELEVATED",
			},
		}},
	})
	s1 := testdb.Commit(t, client, testdb.StepSpec{
		AgentID:    "a1",
		SnapshotTs: s0.CommitTs,
		Reads: []testdb.ReadInput{{
			SourceStepID: s0.StepID,
			TableName:    "Entities",
			RowKey:       rkEnt,
			SnapshotTs:   s0.CommitTs,
		}},
	})

	// Commit sLate AFTER sweep 1's first batch lands, simulating an in-flight agent
	// that committed while containment was already running (I5).
	var sLate testdb.CommitResult
	injected := false
	runner := contain.NewRunner(client,
		contain.WithBatchSize(1),
		contain.WithAfterBatchHook(func(ctx context.Context, sweep, batch int) error {
			if sweep == 1 && batch == 1 && !injected {
				injected = true
				var err error
				sLate, err = testdb.CommitStep(ctx, client, testdb.StepSpec{
					AgentID:    "a-late",
					SnapshotTs: s1.CommitTs,
					Reads: []testdb.ReadInput{{
						SourceStepID: s1.StepID,
						TableName:    "Entities",
						RowKey:       rkEnt,
						SnapshotTs:   s1.CommitTs,
					}},
					Actions: []testdb.ActionSpec{{
						ActionType: "dispatch_webhook",
						Payload:    map[string]any{"late": true},
					}},
				})
				return err
			}
			return nil
		}),
	)

	inc, err := runner.FlagAndContain(ctx, contain.FlagRequest{
		StepID:    s0.StepID,
		Reason:    "i5 test",
		FlaggedBy: "test-op",
	})
	if err != nil {
		t.Fatalf("FlagAndContain error: %v", err)
	}
	if !injected {
		t.Fatal("after-batch hook did not fire")
	}
	if inc.Phase != store.IncidentPhaseContained {
		t.Fatalf("phase = %q, want CONTAINED", inc.Phase)
	}
	if inc.Steps != 3 {
		t.Fatalf("steps = %d, want 3 (s0, s1, sLate)", inc.Steps)
	}
	if inc.Sweeps < 3 {
		t.Fatalf("sweeps = %d, want >= 3 (sweep1=s1, sweep2=sLate, sweep3=clean)", inc.Sweeps)
	}

	ro := client.ReadOnlyTransaction().WithTimestampBound(spanner.StrongRead())
	defer ro.Close()
	assertStepStatus(t, ctx, ro, sLate.StepID, store.StepStatusQuarantined, inc.IncidentID)
	assertActionStatus(t, ctx, ro, sLate.ActionIDs[0], store.ActionStatusCancelled, inc.IncidentID)
	assertQueueRowExists(t, ctx, ro, store.QueueAction, "ActionId", sLate.ActionIDs[0], false)
}

func TestOverlappingIncidents_DoNotOverwriteIncidentID(t *testing.T) {
	ctx := context.Background()
	client := testdb.Client(t)

	uid := uuid.NewString()[:8]
	recID := "rec-ov-" + uid
	rkRec, _ := store.RowKey(recID)
	entID := "ent-ov-" + uid
	rkEnt, _ := store.RowKey(entID)

	r1 := testdb.Commit(t, client, testdb.StepSpec{
		AgentID: "root-1",
		Writes: []testdb.RowMutation{{
			TableName: "Entities",
			Op:        store.OpInsert,
			RowKey:    rkEnt,
			Columns: map[string]any{
				"EntityId": entID,
				"Label":    "Overlap",
				"AttrA":    "ov@example.com",
				"AttrB":    "ELEVATED",
			},
		}},
	})
	r2 := testdb.Commit(t, client, testdb.StepSpec{
		AgentID: "root-2",
	})
	shared := testdb.Commit(t, client, testdb.StepSpec{
		AgentID:    "shared-agent",
		SnapshotTs: r2.CommitTs,
		Reads: []testdb.ReadInput{
			{SourceStepID: r1.StepID, TableName: "Entities", RowKey: rkEnt, SnapshotTs: r1.CommitTs},
			{SourceStepID: r2.StepID, TableName: "Entities", RowKey: rkEnt, SnapshotTs: r2.CommitTs},
		},
		Writes: []testdb.RowMutation{{
			TableName: "Records",
			Op:        store.OpInsert,
			RowKey:    rkRec,
			Columns: map[string]any{
				"RecordId": recID,
				"EntityId": entID,
				"Amount":   int64(2500),
				"Score":    int64(0),
				"State":    "ACTIVE",
			},
		}},
	})

	runner := contain.NewRunner(client)
	inc1, err := runner.FlagAndContain(ctx, contain.FlagRequest{StepID: r1.StepID, FlaggedBy: "op1"})
	if err != nil {
		t.Fatalf("inc1 error: %v", err)
	}
	inc2, err := runner.FlagAndContain(ctx, contain.FlagRequest{StepID: r2.StepID, FlaggedBy: "op2"})
	if err != nil {
		t.Fatalf("inc2 error: %v", err)
	}

	ro := client.ReadOnlyTransaction().WithTimestampBound(spanner.StrongRead())
	defer ro.Close()

	// shared.IncidentId must remain inc1.IncidentID (never overwritten by inc2).
	assertStepStatus(t, ctx, ro, shared.StepID, store.StepStatusQuarantined, inc1.IncidentID)

	// Both incidents must have their own retcon.QuarantinedRows entry for Records[recID].
	for _, incID := range []string{inc1.IncidentID, inc2.IncidentID} {
		if _, err := ro.ReadRow(ctx, store.TableQuarantinedRows, spanner.Key{"Records", rkRec, incID}, []string{"PoisonTs"}); err != nil {
			t.Fatalf("missing retcon.QuarantinedRows for incident %s: %v", incID, err)
		}
	}
}

func TestI8_CrashAfterFirstBatchAndResumeFreshCoordinator(t *testing.T) {
	ctx := context.Background()
	client := testdb.Client(t)

	// Build root + 28 downstream steps (exceeds default batch size 25 -> 2 batches).
	root := testdb.Commit(t, client, testdb.StepSpec{AgentID: "batch-root"})
	allStepIDs := []string{root.StepID}

	// Commit 28 downstream steps in a single batch write for speed.
	runID := "run-i8-" + uuid.NewString()[:8]
	var muts []*spanner.Mutation
	for i := 1; i <= 28; i++ {
		sid := uuid.NewString()
		allStepIDs = append(allStepIDs, sid)
		muts = append(muts,
			spanner.Insert(
				store.TableAgentSteps,
				[]string{"StepId", "AgentId", "RunId", "TurnSeq", "Kind", "PrevStepId", "SnapshotTs", "CommitTs", "Status"},
				[]any{sid, fmt.Sprintf("worker-%02d", i), runID, int64(i), store.StepKindAgent, root.StepID, root.CommitTs, spanner.CommitTimestamp, store.StepStatusClean},
			),
			spanner.Insert(
				store.TableStepInputs,
				[]string{"SourceStepId", "StepId", "Kind", "TableName", "RowKey", "SnapshotTs"},
				[]any{root.StepID, sid, store.InputKindTurn, "", sid, root.CommitTs},
			),
		)
	}
	if _, err := client.Apply(ctx, muts); err != nil {
		t.Fatalf("seed 28 downstream steps: %v", err)
	}

	// Coordinator #1 crashes right after batch 1 (25 steps) commits.
	crashErr := errors.New("simulated process crash after batch 1")
	crashedRunner := contain.NewRunner(client, contain.WithAfterBatchHook(func(_ context.Context, sweep, batch int) error {
		if sweep == 1 && batch == 1 {
			return crashErr
		}
		return nil
	}))

	_, err := crashedRunner.FlagAndContain(ctx, contain.FlagRequest{
		StepID:    root.StepID,
		Reason:    "crash test",
		FlaggedBy: "test-op",
	})
	if !errors.Is(err, crashErr) {
		t.Fatalf("expected crashErr, got %v", err)
	}

	// Verify partial progress is persisted in Spanner (26 quarantined: root + 25; 3 still CLEAN).
	qCount := countQuarantined(t, ctx, client, allStepIDs)
	if qCount != 26 {
		t.Fatalf("after batch 1 crash, quarantined = %d, want 26 (root + 25)", qCount)
	}

	// Coordinator #2 (brand new instance with zero in-memory state) resumes from Spanner (I8).
	freshRunner := contain.NewRunner(client)
	res, err := freshRunner.ResumeAll(ctx, nil)
	if err != nil {
		t.Fatalf("ResumeAll error: %v", err)
	}
	if len(res.Errors) > 0 {
		t.Fatalf("ResumeAll errors: %v", res.Errors)
	}
	if len(res.Contained) == 0 {
		t.Fatal("expected ResumeAll to resume and contain the crashed incident")
	}

	// Verify all 29 steps are now quarantined and incident is CONTAINED.
	qCount = countQuarantined(t, ctx, client, allStepIDs)
	if qCount != 29 {
		t.Fatalf("after resume, quarantined = %d, want 29", qCount)
	}

	// Look up incident by FlaggedStepId and confirm Phase == CONTAINED.
	inc, err := freshRunner.FlagAndContain(ctx, contain.FlagRequest{StepID: root.StepID, FlaggedBy: "test-op"})
	if err != nil {
		t.Fatalf("lookup incident after resume: %v", err)
	}
	if inc.Phase != store.IncidentPhaseContained || inc.Steps != 29 || inc.ContainedAt == nil {
		t.Fatalf("resumed incident = %+v, want CONTAINED with 29 steps and ContainedAt set", inc)
	}
}

func TestContainmentQueryPlans_NoFullTableScan(t *testing.T) {
	ctx := context.Background()
	client := testdb.Client(t)

	expectedIndex := map[string]string{
		"IncidentsByStep":           store.IndexIncidentsByStep,
		"ActionsByStep":             store.IndexActionsByStep,
		"HandoffsByStep":            store.IndexHandoffsByStep,
		"QuarantinedRowsByIncident": store.IndexQuarantinedRowsByIncident,
		"RowWritesByStep":           "", // PK prefix seek on retcon.RowWrites
	}

	// Sanity-check that our full-scan detector actually flags a known full table scan.
	probePlan, err := client.Single().AnalyzeQuery(ctx, spanner.Statement{
		SQL:    `SELECT ActionId FROM retcon.Actions WHERE ActionType = @t`,
		Params: map[string]any{"t": "dispatch_webhook"},
	})
	if err != nil {
		t.Fatalf("AnalyzeQuery(probe) error: %v", err)
	}
	probeFullScan := false
	for _, node := range probePlan.GetPlanNodes() {
		md := node.GetMetadata().AsMap()
		if v, ok := md["Full scan"]; ok && fmt.Sprint(v) == "true" {
			probeFullScan = true
		}
	}
	if !probeFullScan {
		t.Fatal("expected unindexed probe query to report Full scan=true in Spanner query plan")
	}

	for name, stmt := range contain.QueryStatementsForPlanCheck() {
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

func assertStepStatus(t *testing.T, ctx context.Context, ro *spanner.ReadOnlyTransaction, stepID, wantStatus, wantIncident string) {
	t.Helper()
	row, err := ro.ReadRow(ctx, store.TableAgentSteps, spanner.Key{stepID}, []string{"Status", "IncidentId"})
	if err != nil {
		t.Fatalf("read retcon.AgentSteps(%s): %v", stepID, err)
	}
	var status string
	var incID spanner.NullString
	if err := row.Columns(&status, &incID); err != nil {
		t.Fatalf("scan retcon.AgentSteps(%s): %v", stepID, err)
	}
	if status != wantStatus || incID.StringVal != wantIncident {
		t.Fatalf("retcon.AgentSteps(%s) = (status=%q, incident=%q), want (%q, %q)", stepID, status, incID.StringVal, wantStatus, wantIncident)
	}
}

func assertActionStatus(t *testing.T, ctx context.Context, ro *spanner.ReadOnlyTransaction, actionID, wantStatus, wantIncident string) {
	t.Helper()
	row, err := ro.ReadRow(ctx, store.TableActions, spanner.Key{actionID}, []string{"Status", "IncidentId"})
	if err != nil {
		t.Fatalf("read retcon.Actions(%s): %v", actionID, err)
	}
	var status string
	var incID spanner.NullString
	if err := row.Columns(&status, &incID); err != nil {
		t.Fatalf("scan retcon.Actions(%s): %v", actionID, err)
	}
	if status != wantStatus || incID.StringVal != wantIncident {
		t.Fatalf("retcon.Actions(%s) = (status=%q, incident=%q), want (%q, %q)", actionID, status, incID.StringVal, wantStatus, wantIncident)
	}
}

func assertHandoffStatus(t *testing.T, ctx context.Context, ro *spanner.ReadOnlyTransaction, handoffID, wantStatus, wantIncident string) {
	t.Helper()
	row, err := ro.ReadRow(ctx, store.TableHandoffs, spanner.Key{handoffID}, []string{"Status", "IncidentId"})
	if err != nil {
		t.Fatalf("read retcon.Handoffs(%s): %v", handoffID, err)
	}
	var status string
	var incID spanner.NullString
	if err := row.Columns(&status, &incID); err != nil {
		t.Fatalf("scan retcon.Handoffs(%s): %v", handoffID, err)
	}
	if status != wantStatus || incID.StringVal != wantIncident {
		t.Fatalf("retcon.Handoffs(%s) = (status=%q, incident=%q), want (%q, %q)", handoffID, status, incID.StringVal, wantStatus, wantIncident)
	}
}

func assertQueueRowExists(t *testing.T, ctx context.Context, ro *spanner.ReadOnlyTransaction, queueTable, pkCol, id string, wantExists bool) {
	t.Helper()
	stmt := spanner.Statement{
		SQL:    fmt.Sprintf("SELECT %s FROM %s WHERE %s = @id", pkCol, queueTable, pkCol),
		Params: map[string]any{"id": id},
	}
	iter := ro.Query(ctx, stmt)
	defer iter.Stop()
	_, err := iter.Next()
	exists := err == nil
	if err != nil && err != iterator.Done {
		t.Fatalf("query %s(%s): %v", queueTable, id, err)
	}
	if exists != wantExists {
		t.Fatalf("%s(%s) exists = %v, want %v", queueTable, id, exists, wantExists)
	}
}

func receiveQueueIDs(t *testing.T, ctx context.Context, client *spanner.Client, sql string) map[string]bool {
	t.Helper()
	iter := client.Single().WithTimestampBound(spanner.StrongRead()).Query(ctx, spanner.Statement{SQL: sql})
	defer iter.Stop()
	got := make(map[string]bool)
	for {
		row, err := iter.Next()
		if err == iterator.Done {
			return got
		}
		if err != nil {
			t.Fatalf("receive query %q failed: %v", sql, err)
		}
		var id string
		if err := row.Columns(&id); err != nil {
			t.Fatalf("scan receive row: %v", err)
		}
		got[id] = true
	}
}

func countQuarantined(t *testing.T, ctx context.Context, client *spanner.Client, stepIDs []string) int {
	t.Helper()
	stmt := spanner.Statement{
		SQL:    `SELECT COUNT(*) FROM retcon.AgentSteps WHERE StepId IN UNNEST(@ids) AND Status = @status`,
		Params: map[string]any{"ids": stepIDs, "status": store.StepStatusQuarantined},
	}
	iter := client.Single().WithTimestampBound(spanner.StrongRead()).Query(ctx, stmt)
	defer iter.Stop()
	row, err := iter.Next()
	if err != nil {
		t.Fatalf("count quarantined: %v", err)
	}
	var n int64
	if err := row.Columns(&n); err != nil {
		t.Fatalf("scan count: %v", err)
	}
	return int(n)
}
