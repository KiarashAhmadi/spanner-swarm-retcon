//go:build integration

package attach_test

import (
	"context"
	"fmt"
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"testing"
	"time"

	"cloud.google.com/go/spanner"

	"github.com/KiarashAhmadi/spanner-swarm-retcon/controlplane/internal/attach"
	"github.com/KiarashAhmadi/spanner-swarm-retcon/controlplane/internal/config"
	"github.com/KiarashAhmadi/spanner-swarm-retcon/controlplane/internal/migrate"
	"github.com/KiarashAhmadi/spanner-swarm-retcon/controlplane/internal/store"
)

type schemaColumnSnapshot struct {
	Table           string
	Column          string
	OrdinalPosition int64
	IsNullable      string
	SpannerType     string
}

type schemaIndexSnapshot struct {
	Table     string
	Index     string
	IndexType string
	IsUnique  bool
	IsNullFlt bool
}

func snapshotRetconSchema(t *testing.T, ctx context.Context, client *spanner.Client) ([]string, []schemaColumnSnapshot, []schemaIndexSnapshot, []string) {
	t.Helper()

	var tables []string
	tIter := client.Single().Query(ctx, spanner.Statement{
		SQL: `SELECT TABLE_NAME FROM INFORMATION_SCHEMA.TABLES
		      WHERE TABLE_SCHEMA = 'retcon' AND TABLE_TYPE = 'BASE TABLE'
		      ORDER BY TABLE_NAME`,
	})
	if err := tIter.Do(func(r *spanner.Row) error {
		var name string
		if err := r.Columns(&name); err != nil {
			return err
		}
		tables = append(tables, name)
		return nil
	}); err != nil {
		t.Fatalf("query retcon tables: %v", err)
	}

	var cols []schemaColumnSnapshot
	cIter := client.Single().Query(ctx, spanner.Statement{
		SQL: `SELECT TABLE_NAME, COLUMN_NAME, ORDINAL_POSITION, IS_NULLABLE, SPANNER_TYPE
		      FROM INFORMATION_SCHEMA.COLUMNS
		      WHERE TABLE_SCHEMA = 'retcon'
		      ORDER BY TABLE_NAME, ORDINAL_POSITION`,
	})
	if err := cIter.Do(func(r *spanner.Row) error {
		var s schemaColumnSnapshot
		if err := r.Columns(&s.Table, &s.Column, &s.OrdinalPosition, &s.IsNullable, &s.SpannerType); err != nil {
			return err
		}
		cols = append(cols, s)
		return nil
	}); err != nil {
		t.Fatalf("query retcon columns: %v", err)
	}

	var idxs []schemaIndexSnapshot
	iIter := client.Single().Query(ctx, spanner.Statement{
		SQL: `SELECT TABLE_NAME, INDEX_NAME, INDEX_TYPE, IS_UNIQUE, IS_NULL_FILTERED
		      FROM INFORMATION_SCHEMA.INDEXES
		      WHERE TABLE_SCHEMA = 'retcon'
		      ORDER BY TABLE_NAME, INDEX_NAME`,
	})
	if err := iIter.Do(func(r *spanner.Row) error {
		var s schemaIndexSnapshot
		if err := r.Columns(&s.Table, &s.Index, &s.IndexType, &s.IsUnique, &s.IsNullFlt); err != nil {
			return err
		}
		idxs = append(idxs, s)
		return nil
	}); err != nil {
		t.Fatalf("query retcon indexes: %v", err)
	}

	var queues []string
	qIter := client.Single().Query(ctx, spanner.Statement{
		SQL: `SELECT TABLE_NAME FROM INFORMATION_SCHEMA.TABLES
		      WHERE TABLE_SCHEMA = '' AND TABLE_TYPE = 'QUEUE' AND TABLE_NAME LIKE 'retcon_%'
		      ORDER BY TABLE_NAME`,
	})
	if err := qIter.Do(func(r *spanner.Row) error {
		var name string
		if err := r.Columns(&name); err != nil {
			return err
		}
		queues = append(queues, name)
		return nil
	}); err != nil {
		t.Fatalf("query retcon queues: %v", err)
	}

	return tables, cols, idxs, queues
}

func filterOutSchemaTables(
	tables []string,
	cols []schemaColumnSnapshot,
	idxs []schemaIndexSnapshot,
	exclude map[string]bool,
) ([]string, []schemaColumnSnapshot, []schemaIndexSnapshot) {
	var ft []string
	for _, tbl := range tables {
		if !exclude[tbl] {
			ft = append(ft, tbl)
		}
	}
	var fc []schemaColumnSnapshot
	for _, c := range cols {
		if !exclude[c.Table] {
			fc = append(fc, c)
		}
	}
	var fi []schemaIndexSnapshot
	for _, idx := range idxs {
		if !exclude[idx.Table] {
			fi = append(fi, idx)
		}
	}
	return ft, fc, fi
}

// TestM7_I6_I8_UpgradeFromM6Schema_MatchesFreshDatabase verifies D20 / I6 / I8:
// upgrading a populated M6 Retcon database in place emits only additive DDL,
// preserves existing rows across tables in the change stream and property graph,
// yields INFORMATION_SCHEMA parity with a fresh M7 database, and produces an
// empty second upgrade plan.
func TestM7_I6_I8_UpgradeFromM6Schema_MatchesFreshDatabase(t *testing.T) {
	project := strings.TrimSpace(os.Getenv("RETCON_SPANNER_PROJECT"))
	instance := strings.TrimSpace(os.Getenv("RETCON_SPANNER_INSTANCE"))
	if project == "" || instance == "" {
		t.Fatal("RETCON_SPANNER_PROJECT and RETCON_SPANNER_INSTANCE must be set for integration tests")
	}

	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Minute)
	defer cancel()

	m6Bytes, err := os.ReadFile(filepath.Join("testdata", "core_schema_m6.sql"))
	if err != nil {
		t.Fatalf("read testdata/core_schema_m6.sql: %v", err)
	}

	// 1. Create M6 database and populate core tables (including retcon.Actions
	//    which is watched by RetconChanges and referenced by retcon.RetconGraph).
	m6DB := randomAttachDBID(t)
	m6Dropped := false
	dropM6 := func() {
		if m6Dropped {
			return
		}
		m6Dropped = true
		dropCtx, dropCancel := context.WithTimeout(context.Background(), 2*time.Minute)
		defer dropCancel()
		if err := migrate.DropDatabase(dropCtx, project, instance, m6DB); err != nil {
			t.Logf("warning: drop database %s: %v", m6DB, err)
		}
	}
	t.Cleanup(dropM6)
	m6Stmts := migrate.SplitStatements(string(m6Bytes), m6DB)
	if err := migrate.CreateDatabaseRaw(ctx, project, instance, m6DB, m6Stmts); err != nil {
		t.Fatalf("CreateDatabaseRaw(m6 %s): %v", m6DB, err)
	}

	m6Path := fmt.Sprintf("projects/%s/instances/%s/databases/%s", project, instance, m6DB)
	m6Client, err := spanner.NewClient(ctx, m6Path)
	if err != nil {
		t.Fatalf("spanner.NewClient(m6): %v", err)
	}
	defer m6Client.Close()

	now := time.Now().UTC().Truncate(time.Microsecond)
	if _, err := m6Client.Apply(ctx, []*spanner.Mutation{
		spanner.Insert(store.TableAgentSteps,
			[]string{"StepId", "AgentId", "RunId", "TurnSeq", "Kind", "CommitTs", "Status"},
			[]any{"s-upg-1", "agent-upg", "run-upg", int64(1), store.StepKindAgent, spanner.CommitTimestamp, store.StepStatusClean}),
		spanner.Insert("retcon.EscrowPolicies",
			[]string{"ActionType", "RiskTier", "HoldSeconds"},
			[]any{"refund.issue", "HIGH", int64(900)}),
		spanner.Insert("retcon.Actions",
			[]string{"ActionId", "StepId", "ActionType", "Payload", "Status", "HoldUntil", "CreatedAt"},
			[]any{"a-upg-1", "s-upg-1", "refund.issue", spanner.NullJSON{Value: map[string]any{"amount": 25}, Valid: true}, "PENDING", now.Add(time.Hour), spanner.CommitTimestamp}),
		spanner.Insert("retcon.DriftEvents",
			[]string{"TableName", "RowKey", "CommitTs", "ModType", "ServerTransactionId", "DetectedAt"},
			[]any{"SampleTable", `["k1"]`, now, "UPDATE", "tx-upg-1", spanner.CommitTimestamp}),
	}); err != nil {
		t.Fatalf("seed M6 core tables: %v", err)
	}

	// 2. Inspect, plan upgrade, validate additive-only statements, and apply.
	repBefore, err := attach.Inspect(ctx, project, instance, m6DB)
	if err != nil {
		t.Fatalf("Inspect(m6 before): %v", err)
	}
	if !repBefore.Retcon.HasLegacyActionObjects() {
		t.Fatalf("expected M6 report to detect legacy action objects: %+v", repBefore.Retcon)
	}
	plan, err := attach.BuildUpgradePlan(repBefore, attach.UpgradeOptions{DatabaseID: m6DB})
	if err != nil {
		t.Fatalf("BuildUpgradePlan(m6): %v", err)
	}
	// M6 -> current additive upgrade adds 6 tables (0 ADD COLUMN), leaving legacy
	// retcon.Actions, retcon.EscrowPolicies, DriftEvents, and StreamPartitions untouched with warnings (D35, D37).
	if plan.IsNoop() || len(plan.DDL) != 6 {
		t.Fatalf("expected 6 additive upgrade statements, got %d:\n%s", len(plan.DDL), strings.Join(plan.DDL, "\n"))
	}
	hasLegacyWarn := false
	for _, w := range plan.Warnings {
		if strings.Contains(w, "legacy external-action objects detected") {
			hasLegacyWarn = true
			break
		}
	}
	if !hasLegacyWarn {
		t.Fatalf("expected legacy action warning in upgrade plan, got %v", plan.Warnings)
	}
	for _, stmt := range plan.DDL {
		up := strings.ToUpper(strings.TrimSpace(stmt))
		if !strings.HasPrefix(up, "CREATE TABLE ") {
			t.Fatalf("expected only CREATE TABLE statements in M6 upgrade, got: %q", stmt)
		}
	}
	if err := attach.ApplyUpgrade(ctx, project, instance, m6DB, plan); err != nil {
		t.Fatalf("ApplyUpgrade(m6): %v", err)
	}

	// 3. Verify legacy action rows survived untouched and RetconGraph still works.
	actRow, err := m6Client.Single().ReadRow(ctx, "retcon.Actions", spanner.Key{"a-upg-1"}, []string{"ActionId", "Status"})
	if err != nil {
		t.Fatalf("read upgraded retcon.Actions row: %v", err)
	}
	var gotAID, gotStatus string
	if err := actRow.Columns(&gotAID, &gotStatus); err != nil || gotAID != "a-upg-1" || gotStatus != "PENDING" {
		t.Fatalf("upgraded retcon.Actions row = (%q, %q, err=%v)", gotAID, gotStatus, err)
	}
	if _, err := m6Client.Single().ReadRow(ctx, "retcon.EscrowPolicies", spanner.Key{"refund.issue"}, []string{"RiskTier"}); err != nil {
		t.Fatalf("read upgraded retcon.EscrowPolicies row: %v", err)
	}
	gIter := m6Client.Single().Query(ctx, spanner.Statement{
		SQL: `GRAPH ` + store.GraphRetcon + ` MATCH (s:Step {StepId: 's-upg-1'})-[:QueuedAction]->(a:Action) RETURN a.ActionId`,
	})
	gRow, err := gIter.Next()
	gIter.Stop()
	if err != nil {
		t.Fatalf("RetconGraph query after upgrade failed: %v", err)
	}
	var graphAID string
	if err := gRow.Columns(&graphAID); err != nil || graphAID != "a-upg-1" {
		t.Fatalf("RetconGraph query returned (%q, %v), want a-upg-1", graphAID, err)
	}

	// 4. Re-inspect: second upgrade plan is empty; attach and detach refuse while legacy objects exist.
	repAfter, err := attach.Inspect(ctx, project, instance, m6DB)
	if err != nil {
		t.Fatalf("Inspect(m6 after): %v", err)
	}
	plan2, err := attach.BuildUpgradePlan(repAfter, attach.UpgradeOptions{DatabaseID: m6DB})
	if err != nil {
		t.Fatalf("BuildUpgradePlan(m6 second): %v", err)
	}
	if !plan2.IsNoop() {
		t.Fatalf("expected second upgrade plan to be empty, got:\n%s", strings.Join(plan2.DDL, "\n"))
	}
	if _, err := attach.BuildAttachPlan(repAfter, attach.AttachOptions{DatabaseID: m6DB, AllTables: true}); err == nil || !strings.Contains(err.Error(), "database contains legacy external-action objects") {
		t.Fatalf("expected BuildAttachPlan refusal before retiring actions, got %v", err)
	}
	if _, err := attach.BuildDetachPlan(repAfter, attach.DetachOptions{All: true}, attach.QueueCounts{}); err == nil || !strings.Contains(err.Error(), "database contains legacy external-action objects") {
		t.Fatalf("expected BuildDetachPlan refusal before retiring actions, got %v", err)
	}

	// 5. retire-actions is blocked by the seeded PENDING action on the M6 schema (no ApprovalStatus/CompensationSentAt columns).
	blockedPlan, err := attach.ApplyRetireActions(ctx, project, instance, m6DB, nil)
	if err == nil || blockedPlan == nil || !blockedPlan.Blocked {
		t.Fatalf("expected ApplyRetireActions without ack to be blocked, got plan=%+v err=%v", blockedPlan, err)
	}

	// Retire with an exact acknowledgment covering a-upg-1.
	ack := &attach.RetireActionsAck{
		AcknowledgedBy: "operator@example.com",
		Note:           "Reconciled seeded M6 test action prior to retiring action storage",
		Actions: []attach.ActionAckEntry{
			{
				ActionID:       "a-upg-1",
				ReconciledWith: "payments-owner@example.com",
				Note:           "Confirmed never dispatched",
			},
		},
	}
	retirePlan, err := attach.ApplyRetireActions(ctx, project, instance, m6DB, ack)
	if err != nil || retirePlan.Blocked || retirePlan.IsNoop() {
		t.Fatalf("ApplyRetireActions(with ack) failed: plan=%+v err=%v", retirePlan, err)
	}
	repRetired, err := attach.Inspect(ctx, project, instance, m6DB)
	if err != nil {
		t.Fatalf("Inspect(m6 retired): %v", err)
	}
	if repRetired.Retcon.HasLegacyActionObjects() {
		t.Fatalf("expected no legacy action objects after retire-actions, got %+v", repRetired.Retcon.LegacyActionObjects)
	}
	if _, err := m6Client.Single().ReadRow(ctx, store.TableAgentSteps, spanner.Key{"s-upg-1"}, []string{"Status"}); err != nil {
		t.Fatalf("AgentSteps row lost after retire-actions: %v", err)
	}
	if _, err := m6Client.Single().ReadRow(ctx, "retcon.DriftEvents", spanner.Key{"SampleTable", `["k1"]`, now}, []string{"ModType"}); err != nil {
		t.Fatalf("DriftEvents row lost after retire-actions: %v", err)
	}
	if streams := listChangeStreams(t, ctx, m6Client); !reflect.DeepEqual(streams, []string{"RetconChanges"}) {
		t.Fatalf("expected RetconChanges to survive upgrade and retire-actions, got %v", streams)
	}

	upgTables, upgCols, upgIdxs, upgQueues := snapshotRetconSchema(t, ctx, m6Client)
	// Legacy M6 drift tables (DriftEvents, StreamPartitions) survive untouched (D37).
	upgTables, upgCols, upgIdxs = filterOutSchemaTables(upgTables, upgCols, upgIdxs, map[string]bool{
		"DriftEvents":      true,
		"StreamPartitions": true,
	})
	m6Client.Close()
	dropM6()

	// 6. Create a fresh database and assert exact INFORMATION_SCHEMA parity.
	freshDB := randomAttachDBID(t)
	t.Cleanup(func() {
		dropCtx, dropCancel := context.WithTimeout(context.Background(), 2*time.Minute)
		defer dropCancel()
		if err := migrate.DropDatabase(dropCtx, project, instance, freshDB); err != nil {
			t.Logf("warning: drop database %s: %v", freshDB, err)
		}
	})
	if err := migrate.CreateDatabaseRaw(ctx, project, instance, freshDB, migrate.EmbeddedCoreStatements(freshDB)); err != nil {
		t.Fatalf("CreateDatabaseRaw(fresh %s): %v", freshDB, err)
	}

	freshPath := fmt.Sprintf("projects/%s/instances/%s/databases/%s", project, instance, freshDB)
	freshClient, err := spanner.NewClient(ctx, freshPath)
	if err != nil {
		t.Fatalf("spanner.NewClient(fresh): %v", err)
	}
	defer freshClient.Close()

	freshTables, freshCols, freshIdxs, freshQueues := snapshotRetconSchema(t, ctx, freshClient)

	if !reflect.DeepEqual(upgTables, freshTables) {
		t.Fatalf("retcon tables mismatch:\nupgraded: %v\nfresh:    %v", upgTables, freshTables)
	}
	if !reflect.DeepEqual(upgCols, freshCols) {
		t.Fatalf("retcon columns mismatch:\nupgraded: %+v\nfresh:    %+v", upgCols, freshCols)
	}
	if !reflect.DeepEqual(upgIdxs, freshIdxs) {
		t.Fatalf("retcon indexes mismatch:\nupgraded: %+v\nfresh:    %+v", upgIdxs, freshIdxs)
	}
	if !reflect.DeepEqual(upgQueues, freshQueues) {
		t.Fatalf("retcon queues mismatch:\nupgraded: %v\nfresh:    %v", upgQueues, freshQueues)
	}
}

// TestM12_4_I6_I8_I12_UpgradeFromM11LegacyFixture_RepeatApplyAndSafeDetach verifies
// D36 / D37 / I6 / I8 / I12 on a populated pre-M12.4 database:
//   - upgrade is a no-op with informational warning and preserves all legacy drift rows & RetconChanges,
//   - config apply attaches inline + sidecar tables without touching RetconChanges or legacy drift tables,
//   - repeat config apply is a no-op,
//   - detach --all refuses and names RetconChanges, and succeeds once the stream is explicitly dropped.
func TestM12_4_I6_I8_I12_UpgradeFromM11LegacyFixture_RepeatApplyAndSafeDetach(t *testing.T) {
	project := strings.TrimSpace(os.Getenv("RETCON_SPANNER_PROJECT"))
	instance := strings.TrimSpace(os.Getenv("RETCON_SPANNER_INSTANCE"))
	if project == "" || instance == "" {
		t.Fatal("RETCON_SPANNER_PROJECT and RETCON_SPANNER_INSTANCE must be set for integration tests")
	}

	ctx, cancel := context.WithTimeout(context.Background(), 12*time.Minute)
	defer cancel()

	m11Bytes, err := os.ReadFile(filepath.Join("testdata", "core_schema_m11.sql"))
	if err != nil {
		t.Fatalf("read testdata/core_schema_m11.sql: %v", err)
	}

	dbID := randomAttachDBID(t)
	t.Cleanup(func() {
		dropCtx, dropCancel := context.WithTimeout(context.Background(), 2*time.Minute)
		defer dropCancel()
		if err := migrate.DropDatabase(dropCtx, project, instance, dbID); err != nil {
			t.Logf("warning: drop database %s: %v", dbID, err)
		}
	})

	stmts := append(migrate.SplitStatements(string(m11Bytes), dbID),
		`CREATE TABLE Items (
			ItemId STRING(64) NOT NULL,
			Val STRING(128)
		) PRIMARY KEY (ItemId)`,
		`CREATE TABLE Notes (
			NoteId STRING(64) NOT NULL,
			Body STRING(128)
		) PRIMARY KEY (NoteId)`,
	)
	if err := migrate.CreateDatabaseRaw(ctx, project, instance, dbID, stmts); err != nil {
		t.Fatalf("CreateDatabaseRaw(m11 %s): %v", dbID, err)
	}

	dbPath := fmt.Sprintf("projects/%s/instances/%s/databases/%s", project, instance, dbID)
	client, err := spanner.NewClient(ctx, dbPath)
	if err != nil {
		t.Fatalf("spanner.NewClient: %v", err)
	}
	defer client.Close()

	now := time.Now().UTC().Truncate(time.Microsecond)
	if _, err := client.Apply(ctx, []*spanner.Mutation{
		spanner.Insert(store.TableAgentSteps,
			[]string{"StepId", "AgentId", "RunId", "TurnSeq", "Kind", "CommitTs", "Status"},
			[]any{"s-m11-1", "agent-m11", "run-m11", int64(1), store.StepKindAgent, spanner.CommitTimestamp, store.StepStatusClean}),
		spanner.Insert("retcon.DriftEvents",
			[]string{"TableName", "RowKey", "CommitTs", "ModType", "ServerTransactionId", "DetectedAt", "TransactionTag"},
			[]any{"Items", `["i1"]`, now, "UPDATE", "tx-m11", spanner.CommitTimestamp, "legacy-tag"}),
		spanner.Insert("retcon.DriftRules",
			[]string{"TableName", "TransactionTag", "Disposition", "UpdatedAt"},
			[]any{"*", "legacy-tag", "TRUSTED", spanner.CommitTimestamp}),
		spanner.Insert("retcon.StreamPartitions",
			[]string{"StreamName", "PartitionToken", "StartTs", "Watermark", "State"},
			[]any{"RetconChanges", "tok-1", now.Add(-time.Minute), now, "RUNNING"}),
		spanner.Insert(store.TableAlerts,
			[]string{"AlertId", "Kind", "Severity", "StepId", "Source", "CreatedAt"},
			[]any{"alert-guard-1", store.AlertKindGuardBreach, store.AlertSeverityHigh, "s-m11-1", "guard-1", spanner.CommitTimestamp}),
		spanner.Insert(store.TableAlerts,
			[]string{"AlertId", "Kind", "Severity", "TableName", "RowKey", "Source", "CreatedAt"},
			[]any{"alert-legacy-1", store.AlertKindQuarantinedRowMutated, store.AlertSeverityHigh, "Items", `["i1"]`, "detector", spanner.CommitTimestamp}),
		spanner.Insert("Items", []string{"ItemId", "Val"}, []any{"i1", "keep-item"}),
		spanner.Insert("Notes", []string{"NoteId", "Body"}, []any{"n1", "keep-note"}),
	}); err != nil {
		t.Fatalf("seed M11 legacy database: %v", err)
	}

	verifySeededRows := func(stage string) {
		t.Helper()
		checks := []struct {
			table string
			key   spanner.Key
			col   string
		}{
			{store.TableAgentSteps, spanner.Key{"s-m11-1"}, "Status"},
			{"retcon.DriftEvents", spanner.Key{"Items", `["i1"]`, now}, "ModType"},
			{"retcon.DriftRules", spanner.Key{"*", "legacy-tag"}, "Disposition"},
			{"retcon.StreamPartitions", spanner.Key{"RetconChanges", "tok-1"}, "State"},
			{store.TableAlerts, spanner.Key{"alert-guard-1"}, "Kind"},
			{store.TableAlerts, spanner.Key{"alert-legacy-1"}, "Kind"},
			{"Items", spanner.Key{"i1"}, "Val"},
			{"Notes", spanner.Key{"n1"}, "Body"},
		}
		for _, c := range checks {
			if _, err := client.Single().WithTimestampBound(spanner.StrongRead()).ReadRow(ctx, c.table, c.key, []string{c.col}); err != nil {
				t.Fatalf("%s: expected row in %s (%v) to survive: %v", stage, c.table, c.key, err)
			}
		}
	}

	// 1. Inspect reports 3 legacy drift tables and RetconChanges as blocking.
	rep0, err := attach.Inspect(ctx, project, instance, dbID)
	if err != nil {
		t.Fatalf("Inspect(m11): %v", err)
	}
	wantDriftTables := []string{"retcon.DriftEvents", "retcon.DriftRules", "retcon.StreamPartitions"}
	if !reflect.DeepEqual(rep0.Retcon.LegacyDriftTables, wantDriftTables) {
		t.Fatalf("LegacyDriftTables = %v, want %v", rep0.Retcon.LegacyDriftTables, wantDriftTables)
	}
	if len(rep0.Retcon.BlockingChangeStreams) != 1 || rep0.Retcon.BlockingChangeStreams[0].StreamName != "RetconChanges" {
		t.Fatalf("BlockingChangeStreams = %+v, want [RetconChanges]", rep0.Retcon.BlockingChangeStreams)
	}

	// 2. BuildUpgradePlan is a no-op with informational warning; rows and RetconChanges survive.
	upPlan, err := attach.BuildUpgradePlan(rep0, attach.UpgradeOptions{DatabaseID: dbID})
	if err != nil {
		t.Fatalf("BuildUpgradePlan(m11): %v", err)
	}
	if !upPlan.IsNoop() {
		t.Fatalf("expected M11 upgrade plan to be no-op, got DDL=%v", upPlan.DDL)
	}
	if len(upPlan.Warnings) == 0 || !strings.Contains(strings.Join(upPlan.Warnings, "\n"), "legacy drift tables or change streams watching retcon.*") {
		t.Fatalf("expected informational legacy drift warning, got %v", upPlan.Warnings)
	}
	verifySeededRows("after upgrade plan")

	watchedBefore := watchedRetconCoreTables(t, ctx, client, "RetconChanges")

	// 3. config.BuildApplyPlan + ApplyDatabasePlan attaches Items inline and Notes sidecar
	//    without altering RetconChanges or touching legacy drift tables, and repeat apply is a no-op.
	manifestYAML := fmt.Sprintf(`apiVersion: retcon.dev/v1
databases:
  - id: m11-legacy
    project: %s
    instance: %s
    database: %s
    tables:
      - {name: Items, tracking: inline, policy: MVCC_RESTORE}
      - {name: Notes, tracking: sidecar, policy: MVCC_RESTORE}
`, project, instance, dbID)
	cfg, err := config.Parse([]byte(manifestYAML), func(string) string { return "" })
	if err != nil {
		t.Fatalf("config.Parse: %v", err)
	}
	dbCfg := &cfg.Databases[0]

	snap0, err := config.ReadDatabaseState(ctx, client, rep0)
	if err != nil {
		t.Fatalf("config.ReadDatabaseState: %v", err)
	}
	applyPlan, err := config.BuildApplyPlan(rep0, snap0, dbCfg, true)
	if err != nil {
		t.Fatalf("config.BuildApplyPlan: %v", err)
	}
	if applyPlan.IsNoop() {
		t.Fatal("expected non-empty apply plan for Items + Notes")
	}
	if strings.Contains(strings.Join(applyPlan.DDL, "\n"), "CHANGE STREAM") {
		t.Fatalf("apply plan must not touch change streams: %v", applyPlan.DDL)
	}
	if err := config.ApplyDatabasePlan(ctx, applyPlan); err != nil {
		t.Fatalf("config.ApplyDatabasePlan: %v", err)
	}
	verifySeededRows("after config apply")
	if watchedAfter := watchedRetconCoreTables(t, ctx, client, "RetconChanges"); !reflect.DeepEqual(watchedAfter, watchedBefore) {
		t.Fatalf("RetconChanges watched tables changed: before=%v after=%v", watchedBefore, watchedAfter)
	}

	// Repeat apply plan is a no-op (I12).
	rep1, err := attach.Inspect(ctx, project, instance, dbID)
	if err != nil {
		t.Fatalf("Inspect(after apply): %v", err)
	}
	snap1, err := config.ReadDatabaseState(ctx, client, rep1)
	if err != nil {
		t.Fatalf("config.ReadDatabaseState(repeat): %v", err)
	}
	repeatPlan, err := config.BuildApplyPlan(rep1, snap1, dbCfg, true)
	if err != nil {
		t.Fatalf("config.BuildApplyPlan(repeat): %v", err)
	}
	if !repeatPlan.IsNoop() {
		t.Fatalf("expected repeat apply plan to be no-op, got:\n%s", config.FormatApplyPlan(repeatPlan))
	}

	// 4. BuildDetachPlan(--all) refuses and names RetconChanges (even with Force=true).
	if _, err := attach.BuildDetachPlan(rep1, attach.DetachOptions{All: true, Force: true}, attach.QueueCounts{}); err == nil || !strings.Contains(err.Error(), "RetconChanges") {
		t.Fatalf("expected detach --all refusal naming RetconChanges, got %v", err)
	}

	// 5. Explicitly drop RetconChanges, re-inspect, and detach --all; customer rows survive (I6).
	if err := migrate.UpdateDatabaseDDL(ctx, project, instance, dbID, []string{"DROP CHANGE STREAM RetconChanges"}); err != nil {
		t.Fatalf("DROP CHANGE STREAM RetconChanges: %v", err)
	}
	rep2, err := attach.Inspect(ctx, project, instance, dbID)
	if err != nil {
		t.Fatalf("Inspect(after drop stream): %v", err)
	}
	detPlan, err := attach.BuildDetachPlan(rep2, attach.DetachOptions{All: true}, attach.QueueCounts{})
	if err != nil {
		t.Fatalf("BuildDetachPlan(all): %v", err)
	}
	if err := attach.ApplyDetach(ctx, project, instance, dbID, detPlan); err != nil {
		t.Fatalf("ApplyDetach(all): %v", err)
	}

	repFinal, err := attach.Inspect(ctx, project, instance, dbID)
	if err != nil {
		t.Fatalf("Inspect(final): %v", err)
	}
	if repFinal.Retcon.SchemaExists || repFinal.Retcon.GraphExists || len(repFinal.Retcon.ExistingQueues) != 0 {
		t.Fatalf("expected Retcon objects removed, got %+v", repFinal.Retcon)
	}
	var gotItem, gotNote string
	if row, err := client.Single().WithTimestampBound(spanner.StrongRead()).ReadRow(ctx, "Items", spanner.Key{"i1"}, []string{"Val"}); err != nil || row.Columns(&gotItem) != nil || gotItem != "keep-item" {
		t.Fatalf("Items row altered after detach: val=%q err=%v", gotItem, err)
	}
	if row, err := client.Single().WithTimestampBound(spanner.StrongRead()).ReadRow(ctx, "Notes", spanner.Key{"n1"}, []string{"Body"}); err != nil || row.Columns(&gotNote) != nil || gotNote != "keep-note" {
		t.Fatalf("Notes row altered after detach: body=%q err=%v", gotNote, err)
	}
}
