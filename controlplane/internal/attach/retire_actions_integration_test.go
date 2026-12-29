//go:build integration

package attach_test

import (
	"context"
	"fmt"
	"os"
	"path/filepath"
	"reflect"
	"sort"
	"strings"
	"testing"
	"time"

	"cloud.google.com/go/spanner"
	"google.golang.org/grpc/codes"

	"github.com/KiarashAhmadi/spanner-swarm-retcon/controlplane/internal/attach"
	"github.com/KiarashAhmadi/spanner-swarm-retcon/controlplane/internal/config"
	"github.com/KiarashAhmadi/spanner-swarm-retcon/controlplane/internal/contain"
	"github.com/KiarashAhmadi/spanner-swarm-retcon/controlplane/internal/migrate"
	"github.com/KiarashAhmadi/spanner-swarm-retcon/controlplane/internal/resolve"
	"github.com/KiarashAhmadi/spanner-swarm-retcon/controlplane/internal/store"
)

func queryCount(t *testing.T, ctx context.Context, client *spanner.Client, table string) int64 {
	t.Helper()
	quoted, err := store.QuoteTableName(table)
	if err != nil {
		t.Fatalf("QuoteTableName(%s): %v", table, err)
	}
	iter := client.Single().WithTimestampBound(spanner.StrongRead()).Query(ctx, spanner.Statement{
		SQL: "SELECT COUNT(*) FROM " + quoted,
	})
	defer iter.Stop()
	row, err := iter.Next()
	if err != nil {
		t.Fatalf("count %s: %v", table, err)
	}
	var n int64
	if err := row.Columns(&n); err != nil {
		t.Fatalf("scan count %s: %v", table, err)
	}
	return n
}

func watchedRetconCoreTables(t *testing.T, ctx context.Context, client *spanner.Client, stream string) []string {
	t.Helper()
	iter := client.Single().WithTimestampBound(spanner.StrongRead()).Query(ctx, spanner.Statement{
		SQL: `SELECT TABLE_SCHEMA, TABLE_NAME
		      FROM INFORMATION_SCHEMA.CHANGE_STREAM_TABLES
		      WHERE CHANGE_STREAM_NAME = @stream AND TABLE_SCHEMA = 'retcon'
		      ORDER BY TABLE_NAME`,
		Params: map[string]any{"stream": stream},
	})
	var out []string
	if err := iter.Do(func(r *spanner.Row) error {
		var s, n string
		if err := r.Columns(&s, &n); err != nil {
			return err
		}
		out = append(out, store.CanonicalTableName(s, n))
		return nil
	}); err != nil {
		t.Fatalf("watched core tables for %s: %v", stream, err)
	}
	sort.Strings(out)
	return out
}

// TestM11_5_I1_I4_I6_I8_I12_RetireActionsLifecycleAndRecovery verifies the full
// D35 legacy-action cutover flow on real Cloud Spanner:
//   - detection & refusal in attach/detach/config.apply while upgrade stays additive,
//   - zero-mutation refusal across all 7 stop/go checks (I12),
//   - exact-set acknowledgment validation (partial ack rejected, exact ack clears 1–4),
//   - single-batch DDL removal preserving business rows, lineage, handoffs, and incidents (I6, I8),
//   - exact INFORMATION_SCHEMA parity with a fresh install,
//   - idempotent second retire-actions call, and
//   - a live post-cutover commit -> contain -> resolve recovery cycle (I1, I4, I6).
func TestM11_5_I1_I4_I6_I8_I12_RetireActionsLifecycleAndRecovery(t *testing.T) {
	project := strings.TrimSpace(os.Getenv("RETCON_SPANNER_PROJECT"))
	instance := strings.TrimSpace(os.Getenv("RETCON_SPANNER_INSTANCE"))
	if project == "" || instance == "" {
		t.Fatal("RETCON_SPANNER_PROJECT and RETCON_SPANNER_INSTANCE must be set for integration tests")
	}

	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Minute)
	defer cancel()

	// 1. Create a temporary DB from the frozen M10 schema + tracked Items table.
	m10Bytes, err := os.ReadFile(filepath.Join("testdata", "core_schema_m10.sql"))
	if err != nil {
		t.Fatalf("read testdata/core_schema_m10.sql: %v", err)
	}

	legacyDB := randomAttachDBID(t)
	t.Cleanup(func() {
		dropCtx, dropCancel := context.WithTimeout(context.Background(), 2*time.Minute)
		defer dropCancel()
		if err := migrate.DropDatabase(dropCtx, project, instance, legacyDB); err != nil {
			t.Logf("warning: drop database %s: %v", legacyDB, err)
		}
	})

	stmts := migrate.SplitStatements(string(m10Bytes), legacyDB)
	stmts = append(stmts,
		`CREATE TABLE Items (
			ItemId STRING(64) NOT NULL,
			Val STRING(64),
			RetconStepId STRING(36),
			RetconCommitTs TIMESTAMP OPTIONS (allow_commit_timestamp = true)
		) PRIMARY KEY (ItemId)`,
		`ALTER CHANGE STREAM RetconChanges SET FOR Items, retcon.Incidents, retcon.Actions, retcon.ReviewItems, retcon.QuarantinedRows`,
	)
	if err := migrate.CreateDatabaseRaw(ctx, project, instance, legacyDB, stmts); err != nil {
		t.Fatalf("CreateDatabaseRaw(legacy %s): %v", legacyDB, err)
	}

	legacyPath := fmt.Sprintf("projects/%s/instances/%s/databases/%s", project, instance, legacyDB)
	client, err := spanner.NewClient(ctx, legacyPath)
	if err != nil {
		t.Fatalf("spanner.NewClient(legacy): %v", err)
	}
	defer client.Close()

	// 2. Populate healthy records, escrow policies, terminal actions, and all 7 blockers.
	now := time.Now().UTC().Truncate(time.Microsecond)
	if _, err := client.Apply(ctx, []*spanner.Mutation{
		spanner.Insert(store.TableTrackedTables,
			[]string{"TableName", "TrackingMode", "AttachedAt"},
			[]any{"Items", store.TrackingModeInline, spanner.CommitTimestamp}),
		spanner.Insert(store.TableAgentSteps,
			[]string{"StepId", "AgentId", "RunId", "TurnSeq", "Kind", "CommitTs", "Status"},
			[]any{"s-clean-1", "agent-1", "run-1", int64(1), store.StepKindAgent, spanner.CommitTimestamp, store.StepStatusClean}),
		spanner.Insert(store.TableAgentSteps,
			[]string{"StepId", "AgentId", "RunId", "TurnSeq", "Kind", "CommitTs", "Status"},
			[]any{"s-old-1", "agent-1", "run-0", int64(1), store.StepKindAgent, spanner.CommitTimestamp, store.StepStatusQuarantined}),
		spanner.Insert(store.TableAgentSteps,
			[]string{"StepId", "AgentId", "RunId", "TurnSeq", "Kind", "CommitTs", "Status"},
			[]any{"s-active-1", "agent-1", "run-2", int64(1), store.StepKindAgent, spanner.CommitTimestamp, store.StepStatusQuarantined}),
		spanner.Insert(store.TableRowWrites,
			[]string{"StepId", "TableName", "RowKey", "Op", "CommitTs"},
			[]any{"s-clean-1", "Items", `["item-clean"]`, store.OpInsert, spanner.CommitTimestamp}),
		spanner.Insert(store.TableStepInputs,
			[]string{"SourceStepId", "StepId", "Kind", "TableName", "RowKey", "SnapshotTs"},
			[]any{store.UntrackedSourceStepID, "s-clean-1", store.InputKindRead, "Items", `["item-clean"]`, now}),
		spanner.Insert("Items",
			[]string{"ItemId", "Val", store.ColRetconStepID, store.ColRetconCommitTs},
			[]any{"item-clean", "keep", "s-clean-1", spanner.CommitTimestamp}),
		spanner.Insert(store.TableHandoffs,
			[]string{"HandoffId", "StepId", "ToAgent", "Payload", "Status", "CreatedAt"},
			[]any{"ho-keep-1", "s-clean-1", "agent-2", spanner.NullJSON{Value: map[string]any{"to_agent": "agent-2"}, Valid: true}, store.HandoffStatusQueued, spanner.CommitTimestamp}),
		spanner.Send(store.QueueHandoff, spanner.Key{"ho-keep-1"}, spanner.NullJSON{Value: map[string]any{"to_agent": "agent-2"}, Valid: true}),
		spanner.Insert(store.TableIncidents,
			[]string{"IncidentId", "FlaggedStepId", "FlaggedBy", "Phase", "Sweeps", "CreatedAt"},
			[]any{"inc-resolved-1", "s-old-1", "op", store.IncidentPhaseResolved, int64(1), spanner.CommitTimestamp}),
		spanner.Insert("retcon.EscrowPolicies",
			[]string{"ActionType", "RiskTier", "HoldSeconds"},
			[]any{"refund.issue", "HIGH", int64(900)}),
		spanner.Insert("retcon.EscrowPolicies",
			[]string{"ActionType", "RiskTier", "HoldSeconds"},
			[]any{"email.send", "LOW", int64(0)}),
		// Non-blocking terminal actions.
		spanner.Insert("retcon.Actions",
			[]string{"ActionId", "StepId", "ActionType", "Payload", "Status", "HoldUntil", "SentAt", "CreatedAt"},
			[]any{"act-sent-1", "s-clean-1", "email.send", spanner.NullJSON{Value: map[string]any{}, Valid: true}, "SENT", now, now, spanner.CommitTimestamp}),
		spanner.Insert("retcon.Actions",
			[]string{"ActionId", "StepId", "ActionType", "Payload", "Status", "HoldUntil", "SentAt", "CompensationSentAt", "CreatedAt"},
			[]any{"act-comp-done-1", "s-old-1", "refund.issue", spanner.NullJSON{Value: map[string]any{}, Valid: true}, "COMPENSATION_REQUIRED", now, now, now, spanner.CommitTimestamp}),
		// Blocker 1: PENDING with ApprovalStatus='REQUIRED'.
		spanner.Insert("retcon.Actions",
			[]string{"ActionId", "StepId", "ActionType", "Payload", "Status", "HoldUntil", "ApprovalStatus", "CreatedAt"},
			[]any{"act-pending-1", "s-clean-1", "refund.issue", spanner.NullJSON{Value: map[string]any{"amt": 10}, Valid: true}, "PENDING", now.Add(time.Hour), "REQUIRED", spanner.CommitTimestamp}),
		// Blocker 2: SENDING.
		spanner.Insert("retcon.Actions",
			[]string{"ActionId", "StepId", "ActionType", "Payload", "Status", "HoldUntil", "SendingAt", "CreatedAt"},
			[]any{"act-sending-1", "s-clean-1", "email.send", spanner.NullJSON{Value: map[string]any{}, Valid: true}, "SENDING", now, spanner.CommitTimestamp, spanner.CommitTimestamp}),
		// Blocker 3: COMPENSATION_REQUIRED with SentAt set and CompensationSentAt IS NULL.
		spanner.Insert("retcon.Actions",
			[]string{"ActionId", "StepId", "ActionType", "Payload", "Status", "HoldUntil", "SentAt", "CreatedAt"},
			[]any{"act-comp-1", "s-old-1", "refund.issue", spanner.NullJSON{Value: map[string]any{"amt": 50}, Valid: true}, "COMPENSATION_REQUIRED", now, now, spanner.CommitTimestamp}),
		// Blocker 4: retcon_ActionQueue message for the PENDING action.
		spanner.Send("retcon_ActionQueue", spanner.Key{"act-pending-1"}, spanner.NullJSON{Value: map[string]any{"action_type": "refund.issue"}, Valid: true}),
		// Blocker 5: OPEN, unexpired PendingTurns with staged action op (plus 2 non-blocking turns).
		spanner.Insert(store.TablePendingTurns,
			[]string{"TurnId", "Principal", "AgentId", "RunId", "TurnSeq", "Kind", "StepId", "Status", "State", "Version", "CreatedAt", "UpdatedAt", "ExpiresAt"},
			[]any{"turn-legacy-1", "local", "agent-1", "run-3", int64(1), store.StepKindAgent, "s-pt-1", "OPEN", `{"staged_ops":[{"op":"action","action_id":"act-x"}]}`, int64(1), spanner.CommitTimestamp, spanner.CommitTimestamp, now.Add(time.Hour)}),
		spanner.Insert(store.TablePendingTurns,
			[]string{"TurnId", "Principal", "AgentId", "RunId", "TurnSeq", "Kind", "StepId", "Status", "State", "Version", "CreatedAt", "UpdatedAt", "ExpiresAt"},
			[]any{"turn-expired-1", "local", "agent-1", "run-4", int64(1), store.StepKindAgent, "s-pt-2", "OPEN", `{"staged_ops":[{"op":"action","action_id":"act-exp"}]}`, int64(1), spanner.CommitTimestamp, spanner.CommitTimestamp, now.Add(-time.Hour)}),
		spanner.Insert(store.TablePendingTurns,
			[]string{"TurnId", "Principal", "AgentId", "RunId", "TurnSeq", "Kind", "StepId", "Status", "State", "Version", "CreatedAt", "UpdatedAt", "ExpiresAt"},
			[]any{"turn-clean-1", "local", "agent-1", "run-5", int64(1), store.StepKindAgent, "s-pt-3", "OPEN", `{"staged_ops":[{"op":"insert","table":"Items"}]}`, int64(1), spanner.CommitTimestamp, spanner.CommitTimestamp, now.Add(time.Hour)}),
		// Blocker 6: APPEND_REVERSAL policy with mode ACTION.
		spanner.Insert(store.TableTablePolicies,
			[]string{"TableName", "Policy", "ReversalConfig", "UpdatedAt"},
			[]any{"LegacyLedger", store.PolicyAppendReversal, spanner.NullJSON{Value: map[string]any{"mode": "ACTION", "action_type": "refund.issue"}, Valid: true}, spanner.CommitTimestamp}),
		// Blocker 7: active incident in CONTAINING.
		spanner.Insert(store.TableIncidents,
			[]string{"IncidentId", "FlaggedStepId", "FlaggedBy", "Phase", "Sweeps", "CreatedAt"},
			[]any{"inc-active-1", "s-active-1", "op", store.IncidentPhaseContaining, int64(1), spanner.CommitTimestamp}),
	}); err != nil {
		t.Fatalf("seed legacy DB: %v", err)
	}

	// 3. Verify Inspect detects legacy objects; attach/detach/config.apply refuse; upgrade warns without dropping.
	rep0, err := attach.Inspect(ctx, project, instance, legacyDB)
	if err != nil {
		t.Fatalf("Inspect(legacy): %v", err)
	}
	if !rep0.Retcon.HasLegacyActionObjects() {
		t.Fatalf("expected legacy action objects to be detected: %+v", rep0.Retcon)
	}
	leg := rep0.Retcon.LegacyActionObjects
	if !reflect.DeepEqual(leg.Tables, []string{"retcon.Actions", "retcon.EscrowPolicies"}) ||
		!reflect.DeepEqual(leg.Indexes, []string{"retcon.ActionsByStatus", "retcon.ActionsByStep"}) ||
		!reflect.DeepEqual(leg.Queues, []string{"retcon_ActionQueue"}) ||
		!leg.GraphHasAction ||
		!reflect.DeepEqual(leg.ChangeStreams, []string{"RetconChanges"}) {
		t.Fatalf("unexpected LegacyActionObjects: %+v", leg)
	}

	if _, err := attach.BuildAttachPlan(rep0, attach.AttachOptions{DatabaseID: legacyDB, Tables: []string{"Items"}}); err == nil {
		t.Fatal("expected BuildAttachPlan refusal on legacy DB")
	}
	if _, err := attach.BuildDetachPlan(rep0, attach.DetachOptions{Tables: []string{"Items"}}, attach.QueueCounts{}); err == nil {
		t.Fatal("expected BuildDetachPlan refusal on legacy DB")
	}
	if _, err := config.BuildApplyPlan(rep0, nil, &config.DatabaseConfig{ID: legacyDB, Project: project, Instance: instance, Database: legacyDB}, false); err == nil {
		t.Fatal("expected config.BuildApplyPlan refusal on legacy DB")
	}
	upPlan, err := attach.BuildUpgradePlan(rep0, attach.UpgradeOptions{DatabaseID: legacyDB})
	if err != nil {
		t.Fatalf("BuildUpgradePlan(legacy): %v", err)
	}
	if !upPlan.IsNoop() || len(upPlan.Warnings) == 0 {
		t.Fatalf("expected additive noop upgrade with warning on M10 DB, got ddl=%v warnings=%v", upPlan.DDL, upPlan.Warnings)
	}

	// 4. Verify InspectRetireActionsState & ApplyRetireActions refusal without mutation (I12).
	state0, err := attach.InspectRetireActionsState(ctx, client, rep0)
	if err != nil {
		t.Fatalf("InspectRetireActionsState: %v", err)
	}
	if state0.ActionsCount != 5 || state0.EscrowPoliciesCount != 2 || state0.ActionQueueCount != 1 ||
		state0.PendingAwaitingApprovalCount != 1 || state0.UncompensatedSentCount != 1 ||
		!reflect.DeepEqual(state0.PendingActionIDs, []string{"act-pending-1"}) ||
		!reflect.DeepEqual(state0.SendingActionIDs, []string{"act-sending-1"}) ||
		!reflect.DeepEqual(state0.UncompensatedActionIDs, []string{"act-comp-1"}) ||
		!reflect.DeepEqual(state0.QueuedActionIDs, []string{"act-pending-1"}) ||
		!reflect.DeepEqual(state0.PendingTurnIDs, []string{"turn-legacy-1"}) ||
		!reflect.DeepEqual(state0.ActionModePolicyTables, []string{"LegacyLedger"}) ||
		len(state0.ActiveIncidents) != 1 || state0.ActiveIncidents[0].IncidentID != "inc-active-1" {
		t.Fatalf("unexpected InspectRetireActionsState: %+v", state0)
	}

	blockedPlan, err := attach.ApplyRetireActions(ctx, project, instance, legacyDB, nil)
	if err == nil || blockedPlan == nil || !blockedPlan.Blocked || len(blockedPlan.Blockers) != 7 {
		t.Fatalf("expected ApplyRetireActions blocked by all 7 checks, got plan=%+v err=%v", blockedPlan, err)
	}
	if queryCount(t, ctx, client, "retcon.Actions") != 5 ||
		queryCount(t, ctx, client, "retcon.EscrowPolicies") != 2 ||
		queryCount(t, ctx, client, "retcon_ActionQueue") != 1 {
		t.Fatal("I12 violation: blocked ApplyRetireActions mutated legacy row counts")
	}

	// 5. Clear blockers 5–7 and verify partial ack still blocks.
	if _, err := client.Apply(ctx, []*spanner.Mutation{
		spanner.Update(store.TablePendingTurns, []string{"TurnId", "ExpiresAt"}, []any{"turn-legacy-1", now.Add(-time.Minute)}),
		spanner.Update(store.TableTablePolicies, []string{"TableName", "ReversalConfig", "UpdatedAt"},
			[]any{"LegacyLedger", spanner.NullJSON{Value: map[string]any{"mode": "ROW"}, Valid: true}, spanner.CommitTimestamp}),
		spanner.Update(store.TableIncidents, []string{"IncidentId", "Phase"}, []any{"inc-active-1", store.IncidentPhaseResolved}),
	}); err != nil {
		t.Fatalf("clear blockers 5-7: %v", err)
	}

	partialAck := &attach.RetireActionsAck{
		AcknowledgedBy: "op@example.com",
		Note:           "incomplete ack",
		Actions: []attach.ActionAckEntry{
			{ActionID: "act-pending-1", ReconciledWith: "owner", Note: "ok"},
			{ActionID: "act-sending-1", ReconciledWith: "owner", Note: "ok"},
		},
	}
	partialPlan, err := attach.ApplyRetireActions(ctx, project, instance, legacyDB, partialAck)
	if err == nil || partialPlan == nil || !partialPlan.Blocked {
		t.Fatalf("expected partial ack to be blocked, got plan=%+v err=%v", partialPlan, err)
	}
	if queryCount(t, ctx, client, "retcon.Actions") != 5 {
		t.Fatal("I12 violation: partial-ack ApplyRetireActions mutated retcon.Actions")
	}

	// 6. Run ApplyRetireActions with an exact ack covering all 3 blocking action IDs.
	exactAck := &attach.RetireActionsAck{
		AcknowledgedBy: "op@example.com",
		Note:           "all blocking actions reconciled with application owner",
		Actions: []attach.ActionAckEntry{
			{ActionID: "act-pending-1", ReconciledWith: "payments@example.com", Note: "cancelled before cutover"},
			{ActionID: "act-sending-1", ReconciledWith: "comms@example.com", Note: "confirmed delivered"},
			{ActionID: "act-comp-1", ReconciledWith: "payments@example.com", Note: "refunded out of band"},
		},
	}
	appliedPlan, err := attach.ApplyRetireActions(ctx, project, instance, legacyDB, exactAck)
	if err != nil || appliedPlan == nil || appliedPlan.Blocked || appliedPlan.IsNoop() {
		t.Fatalf("ApplyRetireActions(exact ack) failed: plan=%+v err=%v", appliedPlan, err)
	}

	// 7. Verify all legacy action objects are gone and non-action state is intact (I6, I8).
	repAfter, err := attach.Inspect(ctx, project, instance, legacyDB)
	if err != nil {
		t.Fatalf("Inspect(after retire): %v", err)
	}
	if repAfter.Retcon.HasLegacyActionObjects() {
		t.Fatalf("expected zero legacy action objects after retire, got %+v", repAfter.Retcon.LegacyActionObjects)
	}
	if queryCount(t, ctx, client, "Items") != 1 ||
		queryCount(t, ctx, client, store.TableAgentSteps) != 3 ||
		queryCount(t, ctx, client, store.TableRowWrites) != 1 ||
		queryCount(t, ctx, client, store.TableStepInputs) != 1 ||
		queryCount(t, ctx, client, store.TableHandoffs) != 1 ||
		queryCount(t, ctx, client, store.QueueHandoff) != 1 ||
		queryCount(t, ctx, client, store.TableIncidents) != 2 {
		t.Fatal("non-action data count changed unexpectedly after retire-actions")
	}

	// 8. Compare INFORMATION_SCHEMA parity against a fresh DB built from schema/migrations/0001_retcon_core.sql.
	migrationsDir, err := migrate.DefaultMigrationsDir()
	if err != nil {
		t.Fatalf("DefaultMigrationsDir: %v", err)
	}
	freshDB := randomAttachDBID(t)
	t.Cleanup(func() {
		dropCtx, dropCancel := context.WithTimeout(context.Background(), 2*time.Minute)
		defer dropCancel()
		if err := migrate.DropDatabase(dropCtx, project, instance, freshDB); err != nil {
			t.Logf("warning: drop database %s: %v", freshDB, err)
		}
	})
	if err := migrate.CreateDatabase(ctx, project, instance, freshDB, migrationsDir); err != nil {
		t.Fatalf("CreateDatabase(fresh %s): %v", freshDB, err)
	}
	freshPath := fmt.Sprintf("projects/%s/instances/%s/databases/%s", project, instance, freshDB)
	freshClient, err := spanner.NewClient(ctx, freshPath)
	if err != nil {
		t.Fatalf("spanner.NewClient(fresh): %v", err)
	}
	defer freshClient.Close()

	legTables, legCols, legIdxs, legQueues := snapshotRetconSchema(t, ctx, client)
	// M10 legacy drift tables are intentionally preserved untouched by retire-actions (D37).
	legTables, legCols, legIdxs = filterOutSchemaTables(legTables, legCols, legIdxs, map[string]bool{
		"DriftEvents":      true,
		"DriftRules":       true,
		"StreamPartitions": true,
	})
	freshTables, freshCols, freshIdxs, freshQueues := snapshotRetconSchema(t, ctx, freshClient)
	if !reflect.DeepEqual(legTables, freshTables) {
		t.Fatalf("retcon tables mismatch:\nretired: %v\nfresh:   %v", legTables, freshTables)
	}
	if !reflect.DeepEqual(legCols, freshCols) {
		t.Fatalf("retcon columns mismatch:\nretired: %+v\nfresh:   %+v", legCols, freshCols)
	}
	if !reflect.DeepEqual(legIdxs, freshIdxs) {
		t.Fatalf("retcon indexes mismatch:\nretired: %+v\nfresh:   %+v", legIdxs, freshIdxs)
	}
	if !reflect.DeepEqual(legQueues, freshQueues) {
		t.Fatalf("retcon queues mismatch:\nretired: %v\nfresh:   %v", legQueues, freshQueues)
	}
	legWatched := watchedRetconCoreTables(t, ctx, client, "RetconChanges")
	wantLegWatched := []string{store.TableIncidents, store.TableQuarantinedRows, store.TableReviewItems}
	if !reflect.DeepEqual(legWatched, wantLegWatched) {
		t.Fatalf("RetconChanges watched core tables mismatch:\nretired: %v\nwant:    %v", legWatched, wantLegWatched)
	}
	if freshStreams := listChangeStreams(t, ctx, freshClient); len(freshStreams) != 0 {
		t.Fatalf("expected fresh database to have 0 change streams, got %v", freshStreams)
	}

	// 9. Second ApplyRetireActions is an idempotent no-op.
	noopPlan, err := attach.ApplyRetireActions(ctx, project, instance, legacyDB, nil)
	if err != nil || noopPlan == nil || !noopPlan.IsNoop() || noopPlan.Blocked {
		t.Fatalf("expected idempotent no-op on second retire-actions, got plan=%+v err=%v", noopPlan, err)
	}

	// 10. Full live recovery cycle on the transitioned DB (I1, I4, I6).
	if _, err := client.ReadWriteTransaction(ctx, func(_ context.Context, txn *spanner.ReadWriteTransaction) error {
		return txn.BufferWrite([]*spanner.Mutation{
			spanner.Insert(store.TableAgentSteps,
				[]string{"StepId", "AgentId", "RunId", "TurnSeq", "Kind", "CommitTs", "Status"},
				[]any{"s-bad-1", "agent-bad", "run-bad", int64(1), store.StepKindAgent, spanner.CommitTimestamp, store.StepStatusClean}),
			spanner.Insert(store.TableRowWrites,
				[]string{"StepId", "TableName", "RowKey", "Op", "CommitTs"},
				[]any{"s-bad-1", "Items", `["item-bad"]`, store.OpInsert, spanner.CommitTimestamp}),
			spanner.Insert("Items",
				[]string{"ItemId", "Val", store.ColRetconStepID, store.ColRetconCommitTs},
				[]any{"item-bad", "poison", "s-bad-1", spanner.CommitTimestamp}),
			spanner.Insert(store.TableHandoffs,
				[]string{"HandoffId", "StepId", "ToAgent", "Payload", "Status", "CreatedAt"},
				[]any{"ho-bad-1", "s-bad-1", "agent-2", spanner.NullJSON{Value: map[string]any{"to_agent": "agent-2"}, Valid: true}, store.HandoffStatusQueued, spanner.CommitTimestamp}),
			spanner.Send(store.QueueHandoff, spanner.Key{"ho-bad-1"}, spanner.NullJSON{Value: map[string]any{"to_agent": "agent-2"}, Valid: true}),
		})
	}); err != nil {
		t.Fatalf("commit bad step: %v", err)
	}

	inc, err := contain.NewRunner(client).FlagAndContain(ctx, contain.FlagRequest{
		StepID:    "s-bad-1",
		Reason:    "post-retire-actions recovery smoke",
		FlaggedBy: "test",
	})
	if err != nil {
		t.Fatalf("FlagAndContain: %v", err)
	}

	var hoStatus string
	hoRow, err := client.Single().WithTimestampBound(spanner.StrongRead()).ReadRow(ctx, store.TableHandoffs, spanner.Key{"ho-bad-1"}, []string{"Status"})
	if err != nil || hoRow.Columns(&hoStatus) != nil || hoStatus != store.HandoffStatusCancelled {
		t.Fatalf("I4: expected ho-bad-1 CANCELLED, got status=%q err=%v", hoStatus, err)
	}
	if queryCount(t, ctx, client, store.QueueHandoff) != 1 {
		t.Fatalf("I4: expected only ho-keep-1 left in %s", store.QueueHandoff)
	}

	if _, err := resolve.Resolve(ctx, client, inc.IncidentID); err != nil {
		t.Fatalf("resolve.Resolve: %v", err)
	}
	if _, err := client.Single().WithTimestampBound(spanner.StrongRead()).ReadRow(ctx, "Items", spanner.Key{"item-bad"}, []string{"Val"}); spanner.ErrCode(err) != codes.NotFound {
		t.Fatalf("I6: expected item-bad deleted, got err=%v", err)
	}
	var keepVal string
	keepRow, err := client.Single().WithTimestampBound(spanner.StrongRead()).ReadRow(ctx, "Items", spanner.Key{"item-clean"}, []string{"Val"})
	if err != nil || keepRow.Columns(&keepVal) != nil || keepVal != "keep" {
		t.Fatalf("I6: expected item-clean intact with Val=keep, got val=%q err=%v", keepVal, err)
	}
}
