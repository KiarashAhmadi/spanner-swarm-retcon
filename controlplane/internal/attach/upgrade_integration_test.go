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

func snapshotRetconSchema(t *testing.T, ctx context.Context, client *spanner.Client) ([]string, []schemaColumnSnapshot, []schemaIndexSnapshot) {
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

	return tables, cols, idxs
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
		spanner.Insert(store.TableEscrowPolicies,
			[]string{"ActionType", "RiskTier", "HoldSeconds"},
			[]any{"refund.issue", store.RiskTierHigh, int64(900)}),
		spanner.Insert(store.TableActions,
			[]string{"ActionId", "StepId", "ActionType", "Payload", "Status", "HoldUntil", "CreatedAt"},
			[]any{"a-upg-1", "s-upg-1", "refund.issue", spanner.NullJSON{Value: map[string]any{"amount": 25}, Valid: true}, store.ActionStatusPending, now.Add(time.Hour), spanner.CommitTimestamp}),
		spanner.Insert(store.TableDriftEvents,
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
	plan, err := attach.BuildUpgradePlan(repBefore, attach.UpgradeOptions{DatabaseID: m6DB})
	if err != nil {
		t.Fatalf("BuildUpgradePlan(m6): %v", err)
	}
	if plan.IsNoop() || len(plan.DDL) != 17 {
		t.Fatalf("expected 17 additive upgrade statements, got %d:\n%s", len(plan.DDL), strings.Join(plan.DDL, "\n"))
	}
	joinedDDL := strings.Join(plan.DDL, "\n")
	if !strings.Contains(joinedDDL, "ALTER TABLE retcon.Actions ADD COLUMN CompensationSendingAt TIMESTAMP OPTIONS (allow_commit_timestamp = true)") {
		t.Fatalf("upgrade plan missing nullable ADD COLUMN CompensationSendingAt:\n%s", joinedDDL)
	}
	for _, stmt := range plan.DDL {
		up := strings.ToUpper(strings.TrimSpace(stmt))
		if !strings.HasPrefix(up, "CREATE TABLE ") && !strings.HasPrefix(up, "CREATE INDEX ") &&
			!strings.HasPrefix(up, "CREATE UNIQUE ") && !strings.HasPrefix(up, "CREATE NULL_FILTERED ") &&
			!(strings.HasPrefix(up, "ALTER TABLE ") && strings.Contains(up, " ADD COLUMN ")) {
			t.Fatalf("non-additive statement emitted by BuildUpgradePlan: %q", stmt)
		}
	}
	if err := attach.ApplyUpgrade(ctx, project, instance, m6DB, plan); err != nil {
		t.Fatalf("ApplyUpgrade(m6): %v", err)
	}

	// 3. Verify existing rows survived intact with NULL in new columns and RetconGraph works.
	actRow, err := m6Client.Single().ReadRow(ctx, store.TableActions, spanner.Key{"a-upg-1"}, []string{"ActionId", "ApprovalStatus", "CompensationStatus"})
	if err != nil {
		t.Fatalf("read upgraded retcon.Actions row: %v", err)
	}
	var gotAID string
	var gotApproval, gotComp spanner.NullString
	if err := actRow.Columns(&gotAID, &gotApproval, &gotComp); err != nil || gotAID != "a-upg-1" || gotApproval.Valid || gotComp.Valid {
		t.Fatalf("upgraded retcon.Actions row = (%q, %v, %v, err=%v)", gotAID, gotApproval, gotComp, err)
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

	// 4. Re-inspect and assert a second upgrade plan is empty.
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

	upgTables, upgCols, upgIdxs := snapshotRetconSchema(t, ctx, m6Client)
	m6Client.Close()
	dropM6()

	// 5. Create a fresh M7 database and assert exact INFORMATION_SCHEMA parity.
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

	freshTables, freshCols, freshIdxs := snapshotRetconSchema(t, ctx, freshClient)

	if !reflect.DeepEqual(upgTables, freshTables) {
		t.Fatalf("retcon tables mismatch:\nupgraded: %v\nfresh:    %v", upgTables, freshTables)
	}
	if !reflect.DeepEqual(upgCols, freshCols) {
		t.Fatalf("retcon columns mismatch:\nupgraded: %+v\nfresh:    %+v", upgCols, freshCols)
	}
	if !reflect.DeepEqual(upgIdxs, freshIdxs) {
		t.Fatalf("retcon indexes mismatch:\nupgraded: %+v\nfresh:    %+v", upgIdxs, freshIdxs)
	}
}
