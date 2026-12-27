//go:build integration

package resolve_test

import (
	"bytes"
	"context"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"math/big"
	"net/http"
	"net/http/httptest"
	"os"
	"strings"
	"testing"
	"time"

	"cloud.google.com/go/spanner"
	"github.com/google/uuid"

	"github.com/KiarashAhmadi/spanner-swarm-retcon/controlplane/internal/api"
	"github.com/KiarashAhmadi/spanner-swarm-retcon/controlplane/internal/contain"
	"github.com/KiarashAhmadi/spanner-swarm-retcon/controlplane/internal/dashboard"
	"github.com/KiarashAhmadi/spanner-swarm-retcon/controlplane/internal/migrate"
	"github.com/KiarashAhmadi/spanner-swarm-retcon/controlplane/internal/resolve"
	"github.com/KiarashAhmadi/spanner-swarm-retcon/controlplane/internal/store"
)

func randomPolicyDBID(t *testing.T) string {
	t.Helper()
	var b [8]byte
	if _, err := rand.Read(b[:]); err != nil {
		t.Fatalf("rand.Read: %v", err)
	}
	return "rt_pol_" + hex.EncodeToString(b[:])
}

func commitRawStep(
	t *testing.T,
	ctx context.Context,
	client *spanner.Client,
	agentID, runID string,
	turnSeq int64,
	mutsFn func(stepID string) ([]*spanner.Mutation, []store.Write),
) (string, time.Time) {
	t.Helper()
	stepID := uuid.NewString()
	commitTs, err := client.ReadWriteTransaction(ctx, func(ctx context.Context, txn *spanner.ReadWriteTransaction) error {
		bizMuts, writes := mutsFn(stepID)
		all := make([]*spanner.Mutation, 0, len(writes)+len(bizMuts)+1)
		all = append(all, spanner.Insert(
			store.TableAgentSteps,
			[]string{"StepId", "AgentId", "RunId", "TurnSeq", "Kind", "CommitTs", "Status"},
			[]any{stepID, agentID, runID, turnSeq, store.StepKindAgent, spanner.CommitTimestamp, store.StepStatusClean},
		))
		for _, w := range writes {
			all = append(all, spanner.Insert(
				store.TableRowWrites,
				[]string{"StepId", "TableName", "RowKey", "Op", "CommitTs"},
				[]any{stepID, w.TableName, w.RowKey, w.Op, spanner.CommitTimestamp},
			))
		}
		all = append(all, bizMuts...)
		return txn.BufferWrite(all)
	})
	if err != nil {
		t.Fatalf("commitRawStep(%s): %v", agentID, err)
	}
	return stepID, commitTs
}

// TestM7_1_I6_I7_I8_I12_PerTablePolicies exercises all five M7.1 recovery
// policies against real Cloud Spanner in a dedicated temporary database:
//   - APPEND_REVERSAL (ROW mode inline & sidecar with D22 re-stamp, byte-identical
//     poisoned row, I8 resume non-double-posting, ACTION mode, live-child
//     REFERENTIAL_CONFLICT on poisoned parent, 409 on restore_base, and apply_policy)
//   - DELTA_RECONCILE (concurrent healthy deposit racing NUMERIC reconciliation,
//     CHECK constraint violation routed to CONSTRAINT_VIOLATION review)
//   - REVIEW_ALWAYS (undo row -> POLICY_REVIEW; no-op row -> NOOP without review)
//   - READ_ONLY_TRACKED (recorded write -> POLICY_REVIEW, never mutated, 409 on restore_base)
//   - Preview (I12) showing every policy with zero mutations, plus GET /v1/policies
//     and GET /v1/tables policy field.
func TestM7_1_I6_I7_I8_I12_PerTablePolicies(t *testing.T) {
	project := strings.TrimSpace(os.Getenv("RETCON_SPANNER_PROJECT"))
	instance := strings.TrimSpace(os.Getenv("RETCON_SPANNER_INSTANCE"))
	if project == "" || instance == "" {
		t.Fatal("RETCON_SPANNER_PROJECT and RETCON_SPANNER_INSTANCE must be set for integration tests")
	}

	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Minute)
	defer cancel()

	dbID := randomPolicyDBID(t)
	t.Cleanup(func() {
		dropCtx, dropCancel := context.WithTimeout(context.Background(), 2*time.Minute)
		defer dropCancel()
		if err := migrate.DropDatabase(dropCtx, project, instance, dbID); err != nil {
			t.Logf("warning: drop database %s: %v", dbID, err)
		}
	})

	stmts := migrate.EmbeddedCoreStatements(dbID)
	stmts = append(stmts,
		`CREATE TABLE Accounts (
			AccountId STRING(36) NOT NULL,
			Balance NUMERIC NOT NULL,
			Status STRING(32),
			RetconStepId STRING(36),
			RetconCommitTs TIMESTAMP OPTIONS (allow_commit_timestamp = true),
			CONSTRAINT BalanceNonNeg CHECK (Balance >= 0)
		) PRIMARY KEY (AccountId)`,
		`CREATE TABLE LedgerEntries (
			EntryId STRING(36) NOT NULL,
			AccountId STRING(36) NOT NULL,
			Amount NUMERIC NOT NULL,
			EntryType STRING(16) NOT NULL,
			ReversesEntryId STRING(36),
			RetconIncidentId STRING(36),
			PostedAt TIMESTAMP NOT NULL,
			RetconStepId STRING(36),
			RetconCommitTs TIMESTAMP OPTIONS (allow_commit_timestamp = true),
			CONSTRAINT FK_Ledger_Account FOREIGN KEY (AccountId) REFERENCES Accounts(AccountId)
		) PRIMARY KEY (EntryId)`,
		`CREATE TABLE SidecarLedger (
			EntryId STRING(36) NOT NULL,
			Amount INT64 NOT NULL,
			EntryType STRING(16) NOT NULL,
			ReversesEntryId STRING(36),
			RetconIncidentId STRING(36)
		) PRIMARY KEY (EntryId)`,
		`CREATE TABLE ExternalLedger (
			EntryId STRING(36) NOT NULL,
			Amount INT64 NOT NULL,
			RetconStepId STRING(36),
			RetconCommitTs TIMESTAMP OPTIONS (allow_commit_timestamp = true)
		) PRIMARY KEY (EntryId)`,
		`CREATE TABLE AuditConfig (
			KeyId STRING(36) NOT NULL,
			Val STRING(128),
			RetconStepId STRING(36),
			RetconCommitTs TIMESTAMP OPTIONS (allow_commit_timestamp = true)
		) PRIMARY KEY (KeyId)`,
		`CREATE TABLE ReferenceRates (
			Code STRING(16) NOT NULL,
			Rate NUMERIC NOT NULL,
			RetconStepId STRING(36),
			RetconCommitTs TIMESTAMP OPTIONS (allow_commit_timestamp = true)
		) PRIMARY KEY (Code)`,
	)

	if err := migrate.CreateDatabaseRaw(ctx, project, instance, dbID, stmts); err != nil {
		t.Fatalf("CreateDatabaseRaw(%s): %v", dbID, err)
	}

	dbPath := fmt.Sprintf("projects/%s/instances/%s/databases/%s", project, instance, dbID)
	client, err := spanner.NewClient(ctx, dbPath)
	if err != nil {
		t.Fatalf("spanner.NewClient: %v", err)
	}
	defer client.Close()

	// Register SidecarLedger in retcon.TrackedTables and configure all five policies.
	ledgerRevCfg := map[string]any{
		"mode":             "ROW",
		"negate_columns":   []string{"Amount"},
		"key_columns":      map[string]string{"EntryId": "GENERATE_UUID", "PostedAt": "COMMIT_TIMESTAMP"},
		"set_columns":      map[string]any{"EntryType": "REVERSAL"},
		"reference_column": "ReversesEntryId",
		"incident_column":  "RetconIncidentId",
	}
	sidecarRevCfg := map[string]any{
		"mode":             "ROW",
		"negate_columns":   []string{"Amount"},
		"key_columns":      map[string]string{"EntryId": "GENERATE_UUID"},
		"set_columns":      map[string]any{"EntryType": "REVERSAL"},
		"reference_column": "ReversesEntryId",
		"incident_column":  "RetconIncidentId",
	}
	actionRevCfg := map[string]any{
		"mode":        "ACTION",
		"action_type": "ledger.reverse",
	}

	if _, err := client.Apply(ctx, []*spanner.Mutation{
		spanner.Insert(store.TableTrackedTables,
			[]string{"TableName", "TrackingMode", "AttachedAt"},
			[]any{"SidecarLedger", store.TrackingModeSidecar, spanner.CommitTimestamp}),
		spanner.Insert(store.TableEscrowPolicies,
			[]string{"ActionType", "RiskTier", "HoldSeconds"},
			[]any{"ledger.reverse", store.RiskTierMedium, int64(60)}),
		spanner.Insert(store.TableTablePolicies,
			[]string{"TableName", "Policy", "DeltaColumns", "ReversalConfig", "UpdatedAt"},
			[]any{"Accounts", store.PolicyDeltaReconcile, []string{"Balance"}, spanner.NullJSON{}, spanner.CommitTimestamp}),
		spanner.Insert(store.TableTablePolicies,
			[]string{"TableName", "Policy", "DeltaColumns", "ReversalConfig", "UpdatedAt"},
			[]any{"LedgerEntries", store.PolicyAppendReversal, nil, spanner.NullJSON{Value: ledgerRevCfg, Valid: true}, spanner.CommitTimestamp}),
		spanner.Insert(store.TableTablePolicies,
			[]string{"TableName", "Policy", "DeltaColumns", "ReversalConfig", "UpdatedAt"},
			[]any{"SidecarLedger", store.PolicyAppendReversal, nil, spanner.NullJSON{Value: sidecarRevCfg, Valid: true}, spanner.CommitTimestamp}),
		spanner.Insert(store.TableTablePolicies,
			[]string{"TableName", "Policy", "DeltaColumns", "ReversalConfig", "UpdatedAt"},
			[]any{"ExternalLedger", store.PolicyAppendReversal, nil, spanner.NullJSON{Value: actionRevCfg, Valid: true}, spanner.CommitTimestamp}),
		spanner.Insert(store.TableTablePolicies,
			[]string{"TableName", "Policy", "DeltaColumns", "ReversalConfig", "UpdatedAt"},
			[]any{"AuditConfig", store.PolicyReviewAlways, nil, spanner.NullJSON{}, spanner.CommitTimestamp}),
		spanner.Insert(store.TableTablePolicies,
			[]string{"TableName", "Policy", "DeltaColumns", "ReversalConfig", "UpdatedAt"},
			[]any{"ReferenceRates", store.PolicyReadOnlyTracked, nil, spanner.NullJSON{}, spanner.CommitTimestamp}),
	}); err != nil {
		t.Fatalf("seed policies: %v", err)
	}

	// Verify GET /v1/policies and GET /v1/tables policy field via api.Server.
	srv := api.NewServer(client)
	{
		rec := httptest.NewRecorder()
		srv.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/v1/policies", nil))
		if rec.Code != http.StatusOK {
			t.Fatalf("GET /v1/policies = %d: %s", rec.Code, rec.Body.String())
		}
		var resp struct {
			Policies []store.TablePolicy `json:"policies"`
		}
		if err := json.Unmarshal(rec.Body.Bytes(), &resp); err != nil {
			t.Fatalf("decode /v1/policies: %v", err)
		}
		byTbl := map[string]store.TablePolicy{}
		for _, p := range resp.Policies {
			byTbl[p.TableName] = p
		}
		if byTbl["Accounts"].Policy != store.PolicyDeltaReconcile ||
			byTbl["LedgerEntries"].Policy != store.PolicyAppendReversal ||
			byTbl["AuditConfig"].Policy != store.PolicyReviewAlways ||
			byTbl["ReferenceRates"].Policy != store.PolicyReadOnlyTracked {
			t.Fatalf("unexpected /v1/policies map: %+v", byTbl)
		}

		recT := httptest.NewRecorder()
		srv.ServeHTTP(recT, httptest.NewRequest(http.MethodGet, "/v1/tables", nil))
		if recT.Code != http.StatusOK {
			t.Fatalf("GET /v1/tables = %d: %s", recT.Code, recT.Body.String())
		}
		var tResp dashboard.TableList
		if err := json.Unmarshal(recT.Body.Bytes(), &tResp); err != nil {
			t.Fatalf("decode /v1/tables: %v", err)
		}
		tblPolicies := map[string]string{}
		for _, tbl := range tResp.Tables {
			tblPolicies[tbl.Name] = tbl.Policy
		}
		if tblPolicies["Accounts"] != store.PolicyDeltaReconcile || tblPolicies["SidecarLedger"] != store.PolicyAppendReversal {
			t.Fatalf("unexpected /v1/tables policies: %+v", tblPolicies)
		}
	}

	// Seed base rows before poison:
	// - acc-1: Balance=100.00 (will get poisoned -30, then healthy +50 -> RECONCILE to 150)
	// - acc-chk: Balance=100.00 (will get poisoned +50 -> 150, then healthy -120 -> 30 -> RECONCILE -50 -> -20 violates CHECK!)
	// - cfg-change, cfg-noop: AuditConfig (REVIEW_ALWAYS)
	// - rate-1: ReferenceRates (READ_ONLY_TRACKED)
	rat := func(s string) *big.Rat {
		r, ok := new(big.Rat).SetString(s)
		if !ok {
			t.Fatalf("bad rat %q", s)
		}
		return r
	}
	baseRun := uuid.NewString()
	commitRawStep(t, ctx, client, "seed", baseRun, 0, func(stepID string) ([]*spanner.Mutation, []store.Write) {
		return []*spanner.Mutation{
			spanner.InsertMap("Accounts", map[string]any{
				"AccountId": "acc-1", "Balance": rat("100.00"), "Status": "OPEN",
				store.ColRetconStepID: stepID, store.ColRetconCommitTs: spanner.CommitTimestamp,
			}),
			spanner.InsertMap("Accounts", map[string]any{
				"AccountId": "acc-chk", "Balance": rat("100.00"), "Status": "OPEN",
				store.ColRetconStepID: stepID, store.ColRetconCommitTs: spanner.CommitTimestamp,
			}),
			spanner.InsertMap("AuditConfig", map[string]any{
				"KeyId": "cfg-change", "Val": "v0",
				store.ColRetconStepID: stepID, store.ColRetconCommitTs: spanner.CommitTimestamp,
			}),
			spanner.InsertMap("AuditConfig", map[string]any{
				"KeyId": "cfg-noop", "Val": "same",
				store.ColRetconStepID: stepID, store.ColRetconCommitTs: spanner.CommitTimestamp,
			}),
			spanner.InsertMap("ReferenceRates", map[string]any{
				"Code": "USD", "Rate": rat("1.00"),
				store.ColRetconStepID: stepID, store.ColRetconCommitTs: spanner.CommitTimestamp,
			}),
		}, []store.Write{
			{TableName: "Accounts", RowKey: `["acc-1"]`, Op: store.OpInsert},
			{TableName: "Accounts", RowKey: `["acc-chk"]`, Op: store.OpInsert},
			{TableName: "AuditConfig", RowKey: `["cfg-change"]`, Op: store.OpInsert},
			{TableName: "AuditConfig", RowKey: `["cfg-noop"]`, Op: store.OpInsert},
			{TableName: "ReferenceRates", RowKey: `["USD"]`, Op: store.OpInsert},
		}
	})

	// Poison step writes across ALL policy modes in one turn:
	// 1. Accounts(acc-1): 100 -> 70 (delta -30)
	// 2. Accounts(acc-chk): 100 -> 150 (delta +50)
	// 3. Accounts(acc-parent): INSERT new parent account (MVCC DELETE fallback, will be blocked by LedgerEntries child!)
	// 4. LedgerEntries(le-1): INSERT under acc-1 (APPEND_REVERSAL ROW inline)
	// 5. LedgerEntries(le-child): INSERT under acc-parent (APPEND_REVERSAL ROW -> retained child blocks acc-parent DELETE!)
	// 6. SidecarLedger(sl-1): INSERT (APPEND_REVERSAL ROW sidecar)
	// 7. ExternalLedger(el-1): INSERT (APPEND_REVERSAL ACTION)
	// 8. AuditConfig(cfg-change): v0 -> v1 (REVIEW_ALWAYS -> POLICY_REVIEW)
	// 9. AuditConfig(cfg-noop): same -> same (REVIEW_ALWAYS no-op -> NOOP)
	// 10. ReferenceRates(USD): 1.00 -> 2.50 (READ_ONLY_TRACKED -> POLICY_REVIEW)
	postedTs := time.Now().UTC().Truncate(time.Microsecond)
	poisonRun := uuid.NewString()
	poisonStepID, _ := commitRawStep(t, ctx, client, "poison-agent", poisonRun, 0, func(stepID string) ([]*spanner.Mutation, []store.Write) {
		return []*spanner.Mutation{
			spanner.UpdateMap("Accounts", map[string]any{
				"AccountId": "acc-1", "Balance": rat("70.00"),
				store.ColRetconStepID: stepID, store.ColRetconCommitTs: spanner.CommitTimestamp,
			}),
			spanner.UpdateMap("Accounts", map[string]any{
				"AccountId": "acc-chk", "Balance": rat("150.00"),
				store.ColRetconStepID: stepID, store.ColRetconCommitTs: spanner.CommitTimestamp,
			}),
			spanner.InsertMap("Accounts", map[string]any{
				"AccountId": "acc-parent", "Balance": rat("50.00"), "Status": "NEW",
				store.ColRetconStepID: stepID, store.ColRetconCommitTs: spanner.CommitTimestamp,
			}),
			spanner.InsertMap("LedgerEntries", map[string]any{
				"EntryId": "le-1", "AccountId": "acc-1", "Amount": rat("30.00"),
				"EntryType": "DEBIT", "PostedAt": postedTs,
				store.ColRetconStepID: stepID, store.ColRetconCommitTs: spanner.CommitTimestamp,
			}),
			spanner.InsertMap("LedgerEntries", map[string]any{
				"EntryId": "le-child", "AccountId": "acc-parent", "Amount": rat("50.00"),
				"EntryType": "CREDIT", "PostedAt": postedTs,
				store.ColRetconStepID: stepID, store.ColRetconCommitTs: spanner.CommitTimestamp,
			}),
			spanner.InsertMap("SidecarLedger", map[string]any{
				"EntryId": "sl-1", "Amount": int64(250), "EntryType": "CHARGE",
			}),
			store.RowHeadUpsert("SidecarLedger", `["sl-1"]`, stepID),
			spanner.InsertMap("ExternalLedger", map[string]any{
				"EntryId": "el-1", "Amount": int64(500),
				store.ColRetconStepID: stepID, store.ColRetconCommitTs: spanner.CommitTimestamp,
			}),
			spanner.UpdateMap("AuditConfig", map[string]any{
				"KeyId": "cfg-change", "Val": "v1",
				store.ColRetconStepID: stepID, store.ColRetconCommitTs: spanner.CommitTimestamp,
			}),
			spanner.UpdateMap("AuditConfig", map[string]any{
				"KeyId": "cfg-noop", "Val": "same",
				store.ColRetconStepID: stepID, store.ColRetconCommitTs: spanner.CommitTimestamp,
			}),
			spanner.UpdateMap("ReferenceRates", map[string]any{
				"Code": "USD", "Rate": rat("2.50"),
				store.ColRetconStepID: stepID, store.ColRetconCommitTs: spanner.CommitTimestamp,
			}),
		}, []store.Write{
			{TableName: "Accounts", RowKey: `["acc-1"]`, Op: store.OpUpdate},
			{TableName: "Accounts", RowKey: `["acc-chk"]`, Op: store.OpUpdate},
			{TableName: "Accounts", RowKey: `["acc-parent"]`, Op: store.OpInsert},
			{TableName: "LedgerEntries", RowKey: `["le-1"]`, Op: store.OpInsert},
			{TableName: "LedgerEntries", RowKey: `["le-child"]`, Op: store.OpInsert},
			{TableName: "SidecarLedger", RowKey: `["sl-1"]`, Op: store.OpInsert},
			{TableName: "ExternalLedger", RowKey: `["el-1"]`, Op: store.OpInsert},
			{TableName: "AuditConfig", RowKey: `["cfg-change"]`, Op: store.OpUpdate},
			{TableName: "AuditConfig", RowKey: `["cfg-noop"]`, Op: store.OpUpdate},
			{TableName: "ReferenceRates", RowKey: `["USD"]`, Op: store.OpUpdate},
		}
	})

	// Healthy concurrent writes land on acc-1 (+50 -> 120) and acc-chk (-120 -> 30).
	healthyRun := uuid.NewString()
	commitRawStep(t, ctx, client, "healthy-deposit", healthyRun, 0, func(stepID string) ([]*spanner.Mutation, []store.Write) {
		return []*spanner.Mutation{
			spanner.UpdateMap("Accounts", map[string]any{
				"AccountId": "acc-1", "Balance": rat("120.00"),
				store.ColRetconStepID: stepID, store.ColRetconCommitTs: spanner.CommitTimestamp,
			}),
			spanner.UpdateMap("Accounts", map[string]any{
				"AccountId": "acc-chk", "Balance": rat("30.00"),
				store.ColRetconStepID: stepID, store.ColRetconCommitTs: spanner.CommitTimestamp,
			}),
		}, []store.Write{
			{TableName: "Accounts", RowKey: `["acc-1"]`, Op: store.OpUpdate},
			{TableName: "Accounts", RowKey: `["acc-chk"]`, Op: store.OpUpdate},
		}
	})

	// 1. Dry-run Preview (I12): verify each policy is shown, counts include
	//    RowsToReverse and RowsToReconcile, and ZERO rows are modified!
	preview, err := resolve.Preview(ctx, client, poisonStepID)
	if err != nil {
		t.Fatalf("resolve.Preview: %v", err)
	}
	if preview.Summary.RowsToReverse != 4 || preview.Summary.RowsToReconcile != 2 {
		t.Fatalf("preview summary = %+v, want RowsToReverse=4 RowsToReconcile=2", preview.Summary)
	}
	planByRow := map[string]resolve.RowPlan{}
	for _, rp := range preview.Rows {
		planByRow[rp.TableName+":"+rp.RowKey] = rp
	}
	if planByRow[`Accounts:["acc-1"]`].Action != resolve.PlanReconcile ||
		planByRow[`Accounts:["acc-1"]`].Policy != store.PolicyDeltaReconcile ||
		planByRow[`LedgerEntries:["le-1"]`].Action != resolve.PlanReverse ||
		planByRow[`SidecarLedger:["sl-1"]`].Action != resolve.PlanReverse ||
		planByRow[`ExternalLedger:["el-1"]`].Action != resolve.PlanReverse ||
		planByRow[`AuditConfig:["cfg-change"]`].Action != resolve.PlanReview ||
		planByRow[`AuditConfig:["cfg-noop"]`].Action != resolve.PlanNoop ||
		planByRow[`ReferenceRates:["USD"]`].Action != resolve.PlanReview {
		t.Fatalf("unexpected preview row plans: %+v", planByRow)
	}
	// Assert preview wrote nothing (I12): LedgerEntries still has exactly 2 rows.
	var leCountBefore int64
	iter := client.Single().Query(ctx, spanner.Statement{SQL: "SELECT COUNT(*) FROM LedgerEntries"})
	r0, err := iter.Next()
	iter.Stop()
	if err != nil || r0.Columns(&leCountBefore) != nil || leCountBefore != 2 {
		t.Fatalf("preview mutated LedgerEntries: count=%d err=%v", leCountBefore, err)
	}

	// 2. Contain and Resolve.
	runner := contain.NewRunner(client)
	inc, err := runner.FlagAndContain(ctx, contain.FlagRequest{
		StepID:    poisonStepID,
		Reason:    "M7.1 per-table policies integration test",
		FlaggedBy: "test@example.com",
	})
	if err != nil {
		t.Fatalf("FlagAndContain: %v", err)
	}

	res, err := resolve.Resolve(ctx, client, inc.IncidentID)
	if err != nil {
		t.Fatalf("resolve.Resolve: %v", err)
	}
	if res.Phase != store.IncidentPhaseReview {
		t.Fatalf("resolve phase = %s, want REVIEW (open_reviews=%d)", res.Phase, res.OpenReviews)
	}

	// 3. Verify DELTA_RECONCILE on Accounts(acc-1): 120 - (-30) = 150 (D21 / I7)!
	var acc1Bal big.Rat
	row, err := client.Single().ReadRow(ctx, "Accounts", spanner.Key{"acc-1"}, []string{"Balance"})
	if err != nil || row.Columns(&acc1Bal) != nil {
		t.Fatalf("read Accounts(acc-1): %v", err)
	}
	if acc1Bal.Cmp(rat("150")) != 0 {
		t.Fatalf("Accounts(acc-1).Balance = %s, want 150", acc1Bal.FloatString(2))
	}

	// 4. Verify CHECK violation on Accounts(acc-chk): Balance stays 30, review opened with CONSTRAINT_VIOLATION!
	var accChkBal big.Rat
	row, err = client.Single().ReadRow(ctx, "Accounts", spanner.Key{"acc-chk"}, []string{"Balance"})
	if err != nil || row.Columns(&accChkBal) != nil {
		t.Fatalf("read Accounts(acc-chk): %v", err)
	}
	if accChkBal.Cmp(rat("30")) != 0 {
		t.Fatalf("Accounts(acc-chk).Balance = %s, want 30 (untouched on CHECK violation)", accChkBal.FloatString(2))
	}

	// 5. Verify APPEND_REVERSAL ROW (inline LedgerEntries):
	//    - Original row le-1 is byte-identical in business columns, re-stamped to clean RETCON step (D22).
	//    - Exactly one reversal row exists referencing le-1 with Amount=-30, EntryType=REVERSAL, RetconIncidentId=inc.IncidentID.
	var le1Amt big.Rat
	var le1Type, le1Step string
	var le1Posted time.Time
	row, err = client.Single().ReadRow(ctx, "LedgerEntries", spanner.Key{"le-1"}, []string{"Amount", "EntryType", "PostedAt", store.ColRetconStepID})
	if err != nil || row.Columns(&le1Amt, &le1Type, &le1Posted, &le1Step) != nil {
		t.Fatalf("read LedgerEntries(le-1): %v", err)
	}
	if le1Amt.Cmp(rat("30")) != 0 || le1Type != "DEBIT" || !le1Posted.Equal(postedTs) {
		t.Fatalf("LedgerEntries(le-1) business columns mutated: amt=%s type=%s posted=%v", le1Amt.FloatString(2), le1Type, le1Posted)
	}
	if le1Step == poisonStepID || le1Step == "" {
		t.Fatalf("LedgerEntries(le-1) tracking column not re-stamped (D22): step=%q", le1Step)
	}

	revIter := client.Single().Query(ctx, spanner.Statement{
		SQL:    `SELECT EntryId, Amount, EntryType, RetconIncidentId FROM LedgerEntries WHERE ReversesEntryId = 'le-1'`,
		Params: nil,
	})
	var revRows int
	if err := revIter.Do(func(r *spanner.Row) error {
		revRows++
		var eid, etype, rinc string
		var amt big.Rat
		if err := r.Columns(&eid, &amt, &etype, &rinc); err != nil {
			return err
		}
		if eid == "le-1" || amt.Cmp(rat("-30")) != 0 || etype != "REVERSAL" || rinc != inc.IncidentID {
			t.Errorf("unexpected reversal row: id=%s amt=%s type=%s inc=%s", eid, amt.FloatString(2), etype, rinc)
		}
		return nil
	}); err != nil {
		t.Fatalf("query LedgerEntries reversal: %v", err)
	}
	if revRows != 1 {
		t.Fatalf("expected 1 reversal row for le-1, got %d", revRows)
	}

	// 6. Verify APPEND_REVERSAL ROW (SIDECAR SidecarLedger):
	//    - Original row sl-1 untouched, RowHeads re-stamped to RETCON step, reversal row inserted with Amount=-250.
	var sl1Amt int64
	var sl1Type string
	row, err = client.Single().ReadRow(ctx, "SidecarLedger", spanner.Key{"sl-1"}, []string{"Amount", "EntryType"})
	if err != nil || row.Columns(&sl1Amt, &sl1Type) != nil || sl1Amt != 250 || sl1Type != "CHARGE" {
		t.Fatalf("SidecarLedger(sl-1) altered: amt=%d type=%s err=%v", sl1Amt, sl1Type, err)
	}
	var slHeadStep string
	row, err = client.Single().ReadRow(ctx, store.TableRowHeads, spanner.Key{"SidecarLedger", `["sl-1"]`}, []string{"LastStepId"})
	if err != nil || row.Columns(&slHeadStep) != nil || slHeadStep == poisonStepID {
		t.Fatalf("SidecarLedger(sl-1) RowHeads not re-stamped (D22): step=%q err=%v", slHeadStep, err)
	}
	var slRevAmt int64
	var slRevType, slRevInc string
	slIter := client.Single().Query(ctx, spanner.Statement{
		SQL: `SELECT Amount, EntryType, RetconIncidentId FROM SidecarLedger WHERE ReversesEntryId = 'sl-1'`,
	})
	slRow, err := slIter.Next()
	slIter.Stop()
	if err != nil || slRow.Columns(&slRevAmt, &slRevType, &slRevInc) != nil || slRevAmt != -250 || slRevType != "REVERSAL" || slRevInc != inc.IncidentID {
		t.Fatalf("SidecarLedger reversal mismatch: amt=%d type=%s inc=%s err=%v", slRevAmt, slRevType, slRevInc, err)
	}

	// 7. Verify APPEND_REVERSAL ACTION (ExternalLedger):
	//    - Original row el-1 intact & re-stamped; PENDING action enqueued with ActionType='ledger.reverse'.
	var elAmt int64
	var elStep string
	row, err = client.Single().ReadRow(ctx, "ExternalLedger", spanner.Key{"el-1"}, []string{"Amount", store.ColRetconStepID})
	if err != nil || row.Columns(&elAmt, &elStep) != nil || elAmt != 500 || elStep == poisonStepID {
		t.Fatalf("ExternalLedger(el-1) mismatch: amt=%d step=%q err=%v", elAmt, elStep, err)
	}
	var actCount int64
	aIter := client.Single().Query(ctx, spanner.Statement{
		SQL:    `SELECT COUNT(*) FROM retcon.Actions WHERE ActionType = 'ledger.reverse' AND Status = 'PENDING' AND StepId = @step`,
		Params: map[string]any{"step": elStep},
	})
	aRow, err := aIter.Next()
	aIter.Stop()
	if err != nil || aRow.Columns(&actCount) != nil || actCount != 1 {
		t.Fatalf("expected 1 enqueued ledger.reverse action for step %s, got %d (err=%v)", elStep, actCount, err)
	}

	// 8. Verify I8 resume idempotency: re-running Resolve when already in REVIEW /
	//    forced RESOLVING does NOT double-post any reversal row!
	if _, err := client.Apply(ctx, []*spanner.Mutation{
		spanner.UpdateMap(store.TableIncidents, map[string]any{
			"IncidentId": inc.IncidentID,
			"Phase":      store.IncidentPhaseResolving,
		}),
	}); err != nil {
		t.Fatalf("reset incident to RESOLVING for I8 resume test: %v", err)
	}
	resResume, err := resolve.Resolve(ctx, client, inc.IncidentID)
	if err != nil || resResume.Phase != store.IncidentPhaseReview {
		t.Fatalf("resume Resolve = (%+v, %v), want REVIEW", resResume, err)
	}
	var revCountAfterResume int64
	cIter := client.Single().Query(ctx, spanner.Statement{SQL: `SELECT COUNT(*) FROM LedgerEntries WHERE ReversesEntryId = 'le-1'`})
	cRow, err := cIter.Next()
	cIter.Stop()
	if err != nil || cRow.Columns(&revCountAfterResume) != nil || revCountAfterResume != 1 {
		t.Fatalf("I8 resume double-posted reversal rows: count=%d err=%v", revCountAfterResume, err)
	}

	// 9. Verify ReviewItems created:
	//    - Accounts(acc-chk): CONSTRAINT_VIOLATION
	//    - Accounts(acc-parent): REFERENTIAL_CONFLICT (retained le-child blocks parent delete!)
	//    - AuditConfig(cfg-change): POLICY_REVIEW (while cfg-noop closed with NO review item!)
	//    - ReferenceRates(USD): POLICY_REVIEW (rate untouched at 2.50!)
	reviews, err := resolve.ListReviews(ctx, client, inc.IncidentID)
	if err != nil {
		t.Fatalf("ListReviews: %v", err)
	}
	revByKey := map[string]resolve.ReviewItem{}
	for _, r := range reviews {
		revByKey[r.TableName+":"+r.RowKey] = r
	}
	if len(reviews) != 4 {
		t.Fatalf("expected 4 review items, got %d: %+v", len(reviews), reviews)
	}
	if revByKey[`Accounts:["acc-chk"]`].Reason != store.ReviewReasonConstraintViolation ||
		revByKey[`Accounts:["acc-parent"]`].Reason != store.ReviewReasonReferentialConflict ||
		revByKey[`AuditConfig:["cfg-change"]`].Reason != store.ReviewReasonPolicyReview ||
		revByKey[`ReferenceRates:["USD"]`].Reason != store.ReviewReasonPolicyReview {
		t.Fatalf("unexpected review reasons: %+v", revByKey)
	}

	// Verify ReferenceRates(USD) was NOT written by resolver.
	var usdRate big.Rat
	var usdStep string
	row, err = client.Single().ReadRow(ctx, "ReferenceRates", spanner.Key{"USD"}, []string{"Rate", store.ColRetconStepID})
	if err != nil || row.Columns(&usdRate, &usdStep) != nil || usdRate.Cmp(rat("2.5")) != 0 || usdStep != poisonStepID {
		t.Fatalf("READ_ONLY_TRACKED table was unexpectedly mutated: rate=%s step=%s err=%v", usdRate.FloatString(2), usdStep, err)
	}

	// 10. Verify restore_base returns ErrConflict (409) on READ_ONLY_TRACKED!
	if _, err := resolve.ResolveReview(ctx, client, inc.IncidentID, resolve.ResolveReviewRequest{
		TableName:  "ReferenceRates",
		RowKey:     `["USD"]`,
		Choice:     store.ReviewChoiceRestoreBase,
		ResolvedBy: "op@example.com",
	}); !errors.Is(err, resolve.ErrConflict) {
		t.Fatalf("restore_base on READ_ONLY_TRACKED err = %v, want ErrConflict", err)
	}
	// Resolve ReferenceRates with keep_current -> succeeds WITHOUT mutating the table!
	if _, err := resolve.ResolveReview(ctx, client, inc.IncidentID, resolve.ResolveReviewRequest{
		TableName:  "ReferenceRates",
		RowKey:     `["USD"]`,
		Choice:     store.ReviewChoiceKeepCurrent,
		ResolvedBy: "op@example.com",
	}); err != nil {
		t.Fatalf("keep_current on READ_ONLY_TRACKED: %v", err)
	}
	row, err = client.Single().ReadRow(ctx, "ReferenceRates", spanner.Key{"USD"}, []string{store.ColRetconStepID})
	if err != nil || row.Columns(&usdStep) != nil || usdStep != poisonStepID {
		t.Fatalf("keep_current mutated READ_ONLY_TRACKED table: step=%s err=%v", usdStep, err)
	}

	// 11. Test APPEND_REVERSAL review: edited insert -> EDITED_INSERT review ->
	//     restore_base returns ErrConflict (409), apply_policy executes reversal!
	poison2Run := uuid.NewString()
	p2StepID, _ := commitRawStep(t, ctx, client, "poison-edited", poison2Run, 0, func(stepID string) ([]*spanner.Mutation, []store.Write) {
		return []*spanner.Mutation{
			spanner.InsertMap("LedgerEntries", map[string]any{
				"EntryId": "le-edited", "AccountId": "acc-1", "Amount": rat("40.00"),
				"EntryType": "DEBIT", "PostedAt": postedTs,
				store.ColRetconStepID: stepID, store.ColRetconCommitTs: spanner.CommitTimestamp,
			}),
		}, []store.Write{
			{TableName: "LedgerEntries", RowKey: `["le-edited"]`, Op: store.OpInsert},
		}
	})
	commitRawStep(t, ctx, client, "healthy-edit", uuid.NewString(), 0, func(stepID string) ([]*spanner.Mutation, []store.Write) {
		return []*spanner.Mutation{
			spanner.UpdateMap("LedgerEntries", map[string]any{
				"EntryId": "le-edited", "EntryType": "DEBIT_EDITED",
				store.ColRetconStepID: stepID, store.ColRetconCommitTs: spanner.CommitTimestamp,
			}),
		}, []store.Write{
			{TableName: "LedgerEntries", RowKey: `["le-edited"]`, Op: store.OpUpdate},
		}
	})
	inc2, err := runner.FlagAndContain(ctx, contain.FlagRequest{
		StepID:    p2StepID,
		Reason:    "APPEND_REVERSAL apply_policy test",
		FlaggedBy: "test@example.com",
	})
	if err != nil {
		t.Fatalf("FlagAndContain(2): %v", err)
	}
	res2, err := resolve.Resolve(ctx, client, inc2.IncidentID)
	if err != nil || res2.Phase != store.IncidentPhaseReview {
		t.Fatalf("Resolve(2) = (%+v, %v), want REVIEW", res2, err)
	}
	// restore_base must return ErrConflict (409) on APPEND_REVERSAL!
	if _, err := resolve.ResolveReview(ctx, client, inc2.IncidentID, resolve.ResolveReviewRequest{
		TableName:  "LedgerEntries",
		RowKey:     `["le-edited"]`,
		Choice:     store.ReviewChoiceRestoreBase,
		ResolvedBy: "op@example.com",
	}); !errors.Is(err, resolve.ErrConflict) {
		t.Fatalf("restore_base on APPEND_REVERSAL err = %v, want ErrConflict", err)
	}
	// apply_policy runs the reversal under human approval and resolves the incident!
	revRes2, err := resolve.ResolveReview(ctx, client, inc2.IncidentID, resolve.ResolveReviewRequest{
		TableName:  "LedgerEntries",
		RowKey:     `["le-edited"]`,
		Choice:     store.ReviewChoiceApplyPolicy,
		ResolvedBy: "op@example.com",
	})
	if err != nil || revRes2.IncidentPhase != store.IncidentPhaseResolved {
		t.Fatalf("apply_policy on APPEND_REVERSAL = (%+v, %v), want RESOLVED", revRes2, err)
	}
	var edRevAmt big.Rat
	edIter := client.Single().Query(ctx, spanner.Statement{
		SQL: `SELECT Amount FROM LedgerEntries WHERE ReversesEntryId = 'le-edited'`,
	})
	edRow, err := edIter.Next()
	edIter.Stop()
	if err != nil || edRow.Columns(&edRevAmt) != nil || edRevAmt.Cmp(rat("-40")) != 0 {
		t.Fatalf("apply_policy reversal row mismatch: amt=%s err=%v", edRevAmt.FloatString(2), err)
	}
}

// TestI7_DeltaReconcileApplyPolicy_RestoresNonDeltaAndRejectsOverlap reproduces
// audit finding F2 (and adds the DELTA_RECONCILE apply_policy coverage from F7
// item 3) on real Cloud Spanner:
//   - Case A: poison updates Balance (delta) and Status (non-delta), healthy
//     withdrawal triggers CHECK violation -> CONSTRAINT_VIOLATION review.
//     Calling apply_policy before deposit still hits CHECK (409, review stays
//     OPEN). After a healthy deposit, apply_policy re-plans via PlanRow and
//     restores BOTH Balance and Status atomically with RETCON step, RowWrites,
//     and RestoredTs.
//   - Case B: after the same CONSTRAINT_VIOLATION review, a healthy edit also
//     modifies Status (overlapping poisoned non-delta column). Calling
//     apply_policy returns 409 Conflict instructing the operator to choose
//     keep_current or restore_base, leaving business data, review, quarantine,
//     and incident completely unchanged (I7).
func TestI7_DeltaReconcileApplyPolicy_RestoresNonDeltaAndRejectsOverlap(t *testing.T) {
	project := strings.TrimSpace(os.Getenv("RETCON_SPANNER_PROJECT"))
	instance := strings.TrimSpace(os.Getenv("RETCON_SPANNER_INSTANCE"))
	if project == "" || instance == "" {
		t.Fatal("RETCON_SPANNER_PROJECT and RETCON_SPANNER_INSTANCE must be set for integration tests")
	}

	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Minute)
	defer cancel()

	dbID := randomPolicyDBID(t)
	t.Cleanup(func() {
		dropCtx, dropCancel := context.WithTimeout(context.Background(), 2*time.Minute)
		defer dropCancel()
		if err := migrate.DropDatabase(dropCtx, project, instance, dbID); err != nil {
			t.Logf("warning: drop database %s: %v", dbID, err)
		}
	})

	stmts := migrate.EmbeddedCoreStatements(dbID)
	stmts = append(stmts,
		`CREATE TABLE Accounts (
			AccountId STRING(36) NOT NULL,
			Balance NUMERIC NOT NULL,
			Status STRING(32) NOT NULL,
			RetconStepId STRING(36),
			RetconCommitTs TIMESTAMP OPTIONS (allow_commit_timestamp = true),
			CONSTRAINT BalanceNonNeg CHECK (Balance >= 0)
		) PRIMARY KEY (AccountId)`,
	)
	if err := migrate.CreateDatabaseRaw(ctx, project, instance, dbID, stmts); err != nil {
		t.Fatalf("CreateDatabaseRaw(%s): %v", dbID, err)
	}

	dbPath := fmt.Sprintf("projects/%s/instances/%s/databases/%s", project, instance, dbID)
	client, err := spanner.NewClient(ctx, dbPath)
	if err != nil {
		t.Fatalf("spanner.NewClient: %v", err)
	}
	defer client.Close()

	if _, err := client.Apply(ctx, []*spanner.Mutation{
		spanner.Insert(store.TableTablePolicies,
			[]string{"TableName", "Policy", "DeltaColumns", "ReversalConfig", "UpdatedAt"},
			[]any{"Accounts", store.PolicyDeltaReconcile, []string{"Balance"}, spanner.NullJSON{}, spanner.CommitTimestamp}),
	}); err != nil {
		t.Fatalf("seed TablePolicies: %v", err)
	}

	rat := func(s string) *big.Rat {
		r, ok := new(big.Rat).SetString(s)
		if !ok {
			t.Fatalf("bad rat %q", s)
		}
		return r
	}

	runner := contain.NewRunner(client)
	srv := api.NewServer(client)

	postReview := func(incidentID, rowKey, choice string) *httptest.ResponseRecorder {
		body, _ := json.Marshal(map[string]any{
			"table":       "Accounts",
			"row_key":     rowKey,
			"choice":      choice,
			"resolved_by": "op@example.com",
		})
		rec := httptest.NewRecorder()
		req := httptest.NewRequest(http.MethodPost, "/v1/incidents/"+incidentID+"/reviews", bytes.NewReader(body))
		req.Header.Set("Content-Type", "application/json")
		srv.ServeHTTP(rec, req)
		return rec
	}

	// --- Case A: F2 exact scenario (delta + non-delta poisoned, CHECK -> deposit -> apply_policy) ---
	commitRawStep(t, ctx, client, "seed", uuid.NewString(), 0, func(stepID string) ([]*spanner.Mutation, []store.Write) {
		return []*spanner.Mutation{
			spanner.InsertMap("Accounts", map[string]any{
				"AccountId": "acc-f2", "Balance": rat("100"), "Status": "OPEN",
				store.ColRetconStepID: stepID, store.ColRetconCommitTs: spanner.CommitTimestamp,
			}),
		}, []store.Write{
			{TableName: "Accounts", RowKey: `["acc-f2"]`, Op: store.OpInsert},
		}
	})

	// Poison updates Balance 100 -> 200 AND Status "OPEN" -> "FROZEN".
	poisonStepA, _ := commitRawStep(t, ctx, client, "poison-a", uuid.NewString(), 0, func(stepID string) ([]*spanner.Mutation, []store.Write) {
		return []*spanner.Mutation{
			spanner.UpdateMap("Accounts", map[string]any{
				"AccountId": "acc-f2", "Balance": rat("200"), "Status": "FROZEN",
				store.ColRetconStepID: stepID, store.ColRetconCommitTs: spanner.CommitTimestamp,
			}),
		}, []store.Write{
			{TableName: "Accounts", RowKey: `["acc-f2"]`, Op: store.OpUpdate},
		}
	})

	// Healthy withdrawal updates Balance 200 -> 50 (Status untouched).
	commitRawStep(t, ctx, client, "healthy-withdraw-a", uuid.NewString(), 0, func(stepID string) ([]*spanner.Mutation, []store.Write) {
		return []*spanner.Mutation{
			spanner.UpdateMap("Accounts", map[string]any{
				"AccountId": "acc-f2", "Balance": rat("50"),
				store.ColRetconStepID: stepID, store.ColRetconCommitTs: spanner.CommitTimestamp,
			}),
		}, []store.Write{
			{TableName: "Accounts", RowKey: `["acc-f2"]`, Op: store.OpUpdate},
		}
	})

	incA, err := runner.FlagAndContain(ctx, contain.FlagRequest{
		StepID:    poisonStepA,
		Reason:    "F2 delta reconcile apply_policy test",
		FlaggedBy: "test@example.com",
	})
	if err != nil {
		t.Fatalf("FlagAndContain(A): %v", err)
	}
	resA, err := resolve.Resolve(ctx, client, incA.IncidentID)
	if err != nil {
		t.Fatalf("Resolve(A): %v", err)
	}
	if resA.Phase != store.IncidentPhaseReview || resA.OpenReviews != 1 {
		t.Fatalf("Resolve(A) = (%s, open=%d), want (REVIEW, 1)", resA.Phase, resA.OpenReviews)
	}

	// Before deposit: reconciled Balance = 50 - 100 = -50 violates CHECK -> 409 and review stays OPEN.
	recChk := postReview(incA.IncidentID, `["acc-f2"]`, store.ReviewChoiceApplyPolicy)
	if recChk.Code != http.StatusConflict {
		t.Fatalf("apply_policy before deposit status = %d, want 409: %s", recChk.Code, recChk.Body.String())
	}
	reviewsA, err := resolve.ListReviews(ctx, client, incA.IncidentID)
	if err != nil || len(reviewsA) != 1 || reviewsA[0].Status != store.ReviewStatusOpen || reviewsA[0].Reason != store.ReviewReasonConstraintViolation {
		t.Fatalf("review after CHECK violation = (%+v, %v), want single OPEN CONSTRAINT_VIOLATION", reviewsA, err)
	}

	// Healthy deposit arrives: Balance 50 -> 150 (Status still untouched).
	commitRawStep(t, ctx, client, "healthy-deposit-a", uuid.NewString(), 0, func(stepID string) ([]*spanner.Mutation, []store.Write) {
		return []*spanner.Mutation{
			spanner.UpdateMap("Accounts", map[string]any{
				"AccountId": "acc-f2", "Balance": rat("150"),
				store.ColRetconStepID: stepID, store.ColRetconCommitTs: spanner.CommitTimestamp,
			}),
		}, []store.Write{
			{TableName: "Accounts", RowKey: `["acc-f2"]`, Op: store.OpUpdate},
		}
	})

	// Operator calls apply_policy: must restore BOTH Balance=50 AND Status="OPEN",
	// with RETCON step, RowWrites, and RestoredTs committed atomically.
	recOK := postReview(incA.IncidentID, `["acc-f2"]`, store.ReviewChoiceApplyPolicy)
	if recOK.Code != http.StatusOK {
		t.Fatalf("apply_policy after deposit status = %d, want 200: %s", recOK.Code, recOK.Body.String())
	}
	var rrA resolve.ResolveReviewResult
	if err := json.Unmarshal(recOK.Body.Bytes(), &rrA); err != nil {
		t.Fatalf("decode apply_policy response: %v", err)
	}
	if rrA.IncidentPhase != store.IncidentPhaseResolved || rrA.RetconStepID == "" {
		t.Fatalf("apply_policy result = %+v, want RESOLVED with RetconStepID", rrA)
	}

	var gotBalA big.Rat
	var gotStatusA, gotStepA string
	row, err := client.Single().ReadRow(ctx, "Accounts", spanner.Key{"acc-f2"}, []string{"Balance", "Status", store.ColRetconStepID})
	if err != nil || row.Columns(&gotBalA, &gotStatusA, &gotStepA) != nil {
		t.Fatalf("read Accounts(acc-f2): %v", err)
	}
	if gotBalA.Cmp(rat("50")) != 0 {
		t.Fatalf("Accounts(acc-f2).Balance = %s, want 50", gotBalA.FloatString(2))
	}
	if gotStatusA != "OPEN" {
		t.Fatalf("Accounts(acc-f2).Status = %q, want %q (poisoned non-delta column must be restored)", gotStatusA, "OPEN")
	}
	if gotStepA != rrA.RetconStepID {
		t.Fatalf("Accounts(acc-f2).RetconStepId = %q, want %q", gotStepA, rrA.RetconStepID)
	}
	// Verify RETCON step, RowWrites, and QuarantinedRows.RestoredTs.
	var stepKind string
	row, err = client.Single().ReadRow(ctx, store.TableAgentSteps, spanner.Key{rrA.RetconStepID}, []string{"Kind"})
	if err != nil || row.Columns(&stepKind) != nil || stepKind != store.StepKindRetcon {
		t.Fatalf("AgentSteps(%s).Kind = %q err=%v, want RETCON", rrA.RetconStepID, stepKind, err)
	}
	var rwOp string
	row, err = client.Single().ReadRow(ctx, store.TableRowWrites, spanner.Key{rrA.RetconStepID, "Accounts", `["acc-f2"]`}, []string{"Op"})
	if err != nil || row.Columns(&rwOp) != nil || rwOp != store.OpUpdate {
		t.Fatalf("RowWrites(%s, Accounts, acc-f2) = %q err=%v, want UPDATE", rrA.RetconStepID, rwOp, err)
	}
	var restoredTsA spanner.NullTime
	row, err = client.Single().ReadRow(ctx, store.TableQuarantinedRows, spanner.Key{"Accounts", `["acc-f2"]`, incA.IncidentID}, []string{"RestoredTs"})
	if err != nil || row.Columns(&restoredTsA) != nil || !restoredTsA.Valid {
		t.Fatalf("QuarantinedRows(acc-f2).RestoredTs valid=%v err=%v, want true", restoredTsA.Valid, err)
	}

	// --- Case B: Healthy edit overlaps poisoned non-delta column -> apply_policy returns 409, changes nothing (I7) ---
	commitRawStep(t, ctx, client, "seed-b", uuid.NewString(), 0, func(stepID string) ([]*spanner.Mutation, []store.Write) {
		return []*spanner.Mutation{
			spanner.InsertMap("Accounts", map[string]any{
				"AccountId": "acc-f2-ov", "Balance": rat("100"), "Status": "OPEN",
				store.ColRetconStepID: stepID, store.ColRetconCommitTs: spanner.CommitTimestamp,
			}),
		}, []store.Write{
			{TableName: "Accounts", RowKey: `["acc-f2-ov"]`, Op: store.OpInsert},
		}
	})
	poisonStepB, _ := commitRawStep(t, ctx, client, "poison-b", uuid.NewString(), 0, func(stepID string) ([]*spanner.Mutation, []store.Write) {
		return []*spanner.Mutation{
			spanner.UpdateMap("Accounts", map[string]any{
				"AccountId": "acc-f2-ov", "Balance": rat("200"), "Status": "FROZEN",
				store.ColRetconStepID: stepID, store.ColRetconCommitTs: spanner.CommitTimestamp,
			}),
		}, []store.Write{
			{TableName: "Accounts", RowKey: `["acc-f2-ov"]`, Op: store.OpUpdate},
		}
	})
	commitRawStep(t, ctx, client, "healthy-withdraw-b", uuid.NewString(), 0, func(stepID string) ([]*spanner.Mutation, []store.Write) {
		return []*spanner.Mutation{
			spanner.UpdateMap("Accounts", map[string]any{
				"AccountId": "acc-f2-ov", "Balance": rat("50"),
				store.ColRetconStepID: stepID, store.ColRetconCommitTs: spanner.CommitTimestamp,
			}),
		}, []store.Write{
			{TableName: "Accounts", RowKey: `["acc-f2-ov"]`, Op: store.OpUpdate},
		}
	})

	incB, err := runner.FlagAndContain(ctx, contain.FlagRequest{
		StepID:    poisonStepB,
		Reason:    "F2 delta reconcile overlap test",
		FlaggedBy: "test@example.com",
	})
	if err != nil {
		t.Fatalf("FlagAndContain(B): %v", err)
	}
	resB, err := resolve.Resolve(ctx, client, incB.IncidentID)
	if err != nil || resB.Phase != store.IncidentPhaseReview {
		t.Fatalf("Resolve(B) = (%+v, %v), want REVIEW", resB, err)
	}

	// Healthy step deposits Balance 50 -> 150 AND edits Status "FROZEN" -> "LOCKED_BY_FRAUD".
	healthyStepB, _ := commitRawStep(t, ctx, client, "healthy-overlap-b", uuid.NewString(), 0, func(stepID string) ([]*spanner.Mutation, []store.Write) {
		return []*spanner.Mutation{
			spanner.UpdateMap("Accounts", map[string]any{
				"AccountId": "acc-f2-ov", "Balance": rat("150"), "Status": "LOCKED_BY_FRAUD",
				store.ColRetconStepID: stepID, store.ColRetconCommitTs: spanner.CommitTimestamp,
			}),
		}, []store.Write{
			{TableName: "Accounts", RowKey: `["acc-f2-ov"]`, Op: store.OpUpdate},
		}
	})

	recOv := postReview(incB.IncidentID, `["acc-f2-ov"]`, store.ReviewChoiceApplyPolicy)
	if recOv.Code != http.StatusConflict {
		t.Fatalf("apply_policy on non-delta overlap status = %d, want 409: %s", recOv.Code, recOv.Body.String())
	}
	bodyLower := strings.ToLower(recOv.Body.String())
	if !strings.Contains(bodyLower, "keep_current") || !strings.Contains(bodyLower, "restore_base") {
		t.Fatalf("409 body should tell operator to choose keep_current or restore_base, got: %s", recOv.Body.String())
	}

	// Verify nothing changed in Spanner (I7).
	var gotBalB big.Rat
	var gotStatusB, gotStepB string
	row, err = client.Single().ReadRow(ctx, "Accounts", spanner.Key{"acc-f2-ov"}, []string{"Balance", "Status", store.ColRetconStepID})
	if err != nil || row.Columns(&gotBalB, &gotStatusB, &gotStepB) != nil {
		t.Fatalf("read Accounts(acc-f2-ov): %v", err)
	}
	if gotBalB.Cmp(rat("150")) != 0 || gotStatusB != "LOCKED_BY_FRAUD" || gotStepB != healthyStepB {
		t.Fatalf("Accounts(acc-f2-ov) mutated on 409: bal=%s status=%q step=%q", gotBalB.FloatString(2), gotStatusB, gotStepB)
	}
	reviewsB, err := resolve.ListReviews(ctx, client, incB.IncidentID)
	if err != nil || len(reviewsB) != 1 || reviewsB[0].Status != store.ReviewStatusOpen || reviewsB[0].Choice != "" {
		t.Fatalf("review mutated on 409: %+v err=%v", reviewsB, err)
	}
	var restoredTsB spanner.NullTime
	row, err = client.Single().ReadRow(ctx, store.TableQuarantinedRows, spanner.Key{"Accounts", `["acc-f2-ov"]`, incB.IncidentID}, []string{"RestoredTs"})
	if err != nil || row.Columns(&restoredTsB) != nil || restoredTsB.Valid {
		t.Fatalf("QuarantinedRows(acc-f2-ov).RestoredTs valid=%v err=%v, want NULL", restoredTsB.Valid, err)
	}
	var incBPhase string
	row, err = client.Single().ReadRow(ctx, store.TableIncidents, spanner.Key{incB.IncidentID}, []string{"Phase"})
	if err != nil || row.Columns(&incBPhase) != nil || incBPhase != store.IncidentPhaseReview {
		t.Fatalf("Incident(B).Phase = %q err=%v, want REVIEW", incBPhase, err)
	}
}

// TestI9_ReversalModeAction_HoldRulesAndApproval_RealSpanner reproduces audit
// finding F4 (resolve half) on real Cloud Spanner: APPEND_REVERSAL with
// mode="ACTION" evaluates HoldRules via escrow.ParseHoldRules / EvaluateHoldRules
// during both Resolve and ResolveReview(apply_policy). HoldUntil reflects the
// evaluated hold, and when approval is required the action is inserted with
// ApprovalStatus='REQUIRED' and is NOT sent to retcon_ActionQueue until
// approved (I9).
func TestI9_ReversalModeAction_HoldRulesAndApproval_RealSpanner(t *testing.T) {
	project := strings.TrimSpace(os.Getenv("RETCON_SPANNER_PROJECT"))
	instance := strings.TrimSpace(os.Getenv("RETCON_SPANNER_INSTANCE"))
	if project == "" || instance == "" {
		t.Fatal("RETCON_SPANNER_PROJECT and RETCON_SPANNER_INSTANCE must be set for integration tests")
	}

	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Minute)
	defer cancel()

	dbID := randomPolicyDBID(t)
	t.Cleanup(func() {
		dropCtx, dropCancel := context.WithTimeout(context.Background(), 2*time.Minute)
		defer dropCancel()
		if err := migrate.DropDatabase(dropCtx, project, instance, dbID); err != nil {
			t.Logf("warning: drop database %s: %v", dbID, err)
		}
	})

	stmts := migrate.EmbeddedCoreStatements(dbID)
	stmts = append(stmts,
		`CREATE TABLE ExternalLedger (
			EntryId STRING(36) NOT NULL,
			Amount INT64 NOT NULL,
			Memo STRING(64),
			RetconStepId STRING(36),
			RetconCommitTs TIMESTAMP OPTIONS (allow_commit_timestamp = true)
		) PRIMARY KEY (EntryId)`,
	)
	if err := migrate.CreateDatabaseRaw(ctx, project, instance, dbID, stmts); err != nil {
		t.Fatalf("CreateDatabaseRaw(%s): %v", dbID, err)
	}

	dbPath := fmt.Sprintf("projects/%s/instances/%s/databases/%s", project, instance, dbID)
	client, err := spanner.NewClient(ctx, dbPath)
	if err != nil {
		t.Fatalf("spanner.NewClient: %v", err)
	}
	defer client.Close()

	holdRules := []map[string]any{
		{
			"path":             "original_row.Amount",
			"op":               ">=",
			"value":            1000,
			"hold_seconds":     3600,
			"require_approval": true,
		},
		{
			"path":             "original_row.Amount",
			"op":               ">=",
			"value":            500,
			"hold_seconds":     300,
			"require_approval": false,
		},
	}
	actionRevCfg := map[string]any{
		"mode":        "ACTION",
		"action_type": "ledger.reverse.gated",
	}

	if _, err := client.Apply(ctx, []*spanner.Mutation{
		spanner.Insert(store.TableEscrowPolicies,
			[]string{"ActionType", "RiskTier", "HoldSeconds", "HoldRules"},
			[]any{"ledger.reverse.gated", store.RiskTierHigh, int64(60), spanner.NullJSON{Value: holdRules, Valid: true}}),
		spanner.Insert(store.TableTablePolicies,
			[]string{"TableName", "Policy", "DeltaColumns", "ReversalConfig", "UpdatedAt"},
			[]any{"ExternalLedger", store.PolicyAppendReversal, nil, spanner.NullJSON{Value: actionRevCfg, Valid: true}, spanner.CommitTimestamp}),
	}); err != nil {
		t.Fatalf("seed policies: %v", err)
	}

	// Helper to inspect the reversal action created for a given ExternalLedger EntryId.
	type actionState struct {
		ActionID       string
		Status         string
		ApprovalStatus string
		HoldUntil      time.Time
		CreatedAt      time.Time
		QueueCount     int64
	}
	lookupActionByEntry := func(entryID string) actionState {
		t.Helper()
		iter := client.Single().Query(ctx, spanner.Statement{
			SQL: `SELECT ActionId, Status, ApprovalStatus, HoldUntil, CreatedAt
			      FROM retcon.Actions
			      WHERE ActionType = 'ledger.reverse.gated'
			        AND JSON_VALUE(Payload, '$.original_row.EntryId') = @entryID`,
			Params: map[string]any{"entryID": entryID},
		})
		defer iter.Stop()
		row, err := iter.Next()
		if err != nil {
			t.Fatalf("lookup action for entry %s: %v", entryID, err)
		}
		var st actionState
		var appr spanner.NullString
		if err := row.Columns(&st.ActionID, &st.Status, &appr, &st.HoldUntil, &st.CreatedAt); err != nil {
			t.Fatalf("scan action for entry %s: %v", entryID, err)
		}
		if appr.Valid {
			st.ApprovalStatus = appr.StringVal
		}

		qIter := client.Single().Query(ctx, spanner.Statement{
			SQL:    `SELECT COUNT(*) FROM retcon_ActionQueue WHERE ActionId = @id`,
			Params: map[string]any{"id": st.ActionID},
		})
		qRow, err := qIter.Next()
		qIter.Stop()
		if err != nil || qRow.Columns(&st.QueueCount) != nil {
			t.Fatalf("count retcon_ActionQueue(%s): %v", st.ActionID, err)
		}
		return st
	}

	runner := contain.NewRunner(client)
	srv := api.NewServer(client)

	// 1. Poison inserts high-value (2500 -> approval REQUIRED, hold 3600s) and
	//    medium-value (750 -> no approval, hold 300s) rows, resolved automatically.
	poisonStep1, _ := commitRawStep(t, ctx, client, "poison-ext-1", uuid.NewString(), 0, func(stepID string) ([]*spanner.Mutation, []store.Write) {
		return []*spanner.Mutation{
			spanner.InsertMap("ExternalLedger", map[string]any{
				"EntryId": "el-high", "Amount": int64(2500), "Memo": "big",
				store.ColRetconStepID: stepID, store.ColRetconCommitTs: spanner.CommitTimestamp,
			}),
			spanner.InsertMap("ExternalLedger", map[string]any{
				"EntryId": "el-med", "Amount": int64(750), "Memo": "mid",
				store.ColRetconStepID: stepID, store.ColRetconCommitTs: spanner.CommitTimestamp,
			}),
		}, []store.Write{
			{TableName: "ExternalLedger", RowKey: `["el-high"]`, Op: store.OpInsert},
			{TableName: "ExternalLedger", RowKey: `["el-med"]`, Op: store.OpInsert},
		}
	})

	inc1, err := runner.FlagAndContain(ctx, contain.FlagRequest{
		StepID:    poisonStep1,
		Reason:    "F4 reversal mode ACTION hold rules test",
		FlaggedBy: "test@example.com",
	})
	if err != nil {
		t.Fatalf("FlagAndContain(1): %v", err)
	}
	res1, err := resolve.Resolve(ctx, client, inc1.IncidentID)
	if err != nil || res1.Phase != store.IncidentPhaseResolved {
		t.Fatalf("Resolve(1) = (%+v, %v), want RESOLVED", res1, err)
	}

	highAct := lookupActionByEntry("el-high")
	if highAct.Status != store.ActionStatusPending || highAct.ApprovalStatus != "REQUIRED" {
		t.Fatalf("el-high action = (%s, approval=%q), want (PENDING, REQUIRED)", highAct.Status, highAct.ApprovalStatus)
	}
	if highAct.QueueCount != 0 {
		t.Fatalf("el-high approval-required action must NOT be queued in retcon_ActionQueue (I9), got %d messages", highAct.QueueCount)
	}
	if holdDur := highAct.HoldUntil.Sub(highAct.CreatedAt); holdDur < 3590*time.Second || holdDur > 3610*time.Second {
		t.Fatalf("el-high HoldUntil - CreatedAt = %v, want ~3600s", holdDur)
	}

	// Verify GET /v1/actions?approval_status=REQUIRED surfaces el-high and POST /v1/actions/{id}/approval works.
	{
		recList := httptest.NewRecorder()
		srv.ServeHTTP(recList, httptest.NewRequest(http.MethodGet, "/v1/actions?approval_status=REQUIRED", nil))
		if recList.Code != http.StatusOK || !strings.Contains(recList.Body.String(), highAct.ActionID) {
			t.Fatalf("GET /v1/actions?approval_status=REQUIRED = %d %s, want %s", recList.Code, recList.Body.String(), highAct.ActionID)
		}

		approveBody := bytes.NewBufferString(`{"decision":"approve","decided_by":"approver@example.com"}`)
		recApprove := httptest.NewRecorder()
		reqApprove := httptest.NewRequest(http.MethodPost, "/v1/actions/"+highAct.ActionID+"/approval", approveBody)
		reqApprove.Header.Set("Content-Type", "application/json")
		srv.ServeHTTP(recApprove, reqApprove)
		if recApprove.Code != http.StatusOK {
			t.Fatalf("POST /v1/actions/%s/approval = %d: %s", highAct.ActionID, recApprove.Code, recApprove.Body.String())
		}

		afterApprove := lookupActionByEntry("el-high")
		if afterApprove.ApprovalStatus != "APPROVED" || afterApprove.QueueCount != 1 {
			t.Fatalf("el-high after approval = (approval=%q, queue=%d), want (APPROVED, 1)", afterApprove.ApprovalStatus, afterApprove.QueueCount)
		}
	}

	medAct := lookupActionByEntry("el-med")
	if medAct.Status != store.ActionStatusPending || medAct.ApprovalStatus != "" {
		t.Fatalf("el-med action = (%s, approval=%q), want (PENDING, empty)", medAct.Status, medAct.ApprovalStatus)
	}
	if medAct.QueueCount != 1 {
		t.Fatalf("el-med non-approval action should be queued once, got %d", medAct.QueueCount)
	}
	if holdDur := medAct.HoldUntil.Sub(medAct.CreatedAt); holdDur < 290*time.Second || holdDur > 310*time.Second {
		t.Fatalf("el-med HoldUntil - CreatedAt = %v, want ~300s", holdDur)
	}

	// 2. Also verify ResolveReview(choice="apply_policy") on an edited ExternalLedger insert.
	poisonStep2, _ := commitRawStep(t, ctx, client, "poison-ext-2", uuid.NewString(), 0, func(stepID string) ([]*spanner.Mutation, []store.Write) {
		return []*spanner.Mutation{
			spanner.InsertMap("ExternalLedger", map[string]any{
				"EntryId": "el-review-high", "Amount": int64(5000), "Memo": "orig",
				store.ColRetconStepID: stepID, store.ColRetconCommitTs: spanner.CommitTimestamp,
			}),
		}, []store.Write{
			{TableName: "ExternalLedger", RowKey: `["el-review-high"]`, Op: store.OpInsert},
		}
	})
	commitRawStep(t, ctx, client, "healthy-edit-ext", uuid.NewString(), 0, func(stepID string) ([]*spanner.Mutation, []store.Write) {
		return []*spanner.Mutation{
			spanner.UpdateMap("ExternalLedger", map[string]any{
				"EntryId": "el-review-high", "Memo": "edited",
				store.ColRetconStepID: stepID, store.ColRetconCommitTs: spanner.CommitTimestamp,
			}),
		}, []store.Write{
			{TableName: "ExternalLedger", RowKey: `["el-review-high"]`, Op: store.OpUpdate},
		}
	})
	inc2, err := runner.FlagAndContain(ctx, contain.FlagRequest{
		StepID:    poisonStep2,
		Reason:    "F4 review apply_policy reversal mode ACTION test",
		FlaggedBy: "test@example.com",
	})
	if err != nil {
		t.Fatalf("FlagAndContain(2): %v", err)
	}
	res2, err := resolve.Resolve(ctx, client, inc2.IncidentID)
	if err != nil || res2.Phase != store.IncidentPhaseReview {
		t.Fatalf("Resolve(2) = (%+v, %v), want REVIEW", res2, err)
	}
	rr2, err := resolve.ResolveReview(ctx, client, inc2.IncidentID, resolve.ResolveReviewRequest{
		TableName:  "ExternalLedger",
		RowKey:     `["el-review-high"]`,
		Choice:     store.ReviewChoiceApplyPolicy,
		ResolvedBy: "op@example.com",
	})
	if err != nil || rr2.IncidentPhase != store.IncidentPhaseResolved {
		t.Fatalf("ResolveReview(apply_policy) = (%+v, %v), want RESOLVED", rr2, err)
	}
	revHighAct := lookupActionByEntry("el-review-high")
	if revHighAct.Status != store.ActionStatusPending || revHighAct.ApprovalStatus != "REQUIRED" || revHighAct.QueueCount != 0 {
		t.Fatalf("el-review-high action = (%s, approval=%q, queue=%d), want (PENDING, REQUIRED, 0)",
			revHighAct.Status, revHighAct.ApprovalStatus, revHighAct.QueueCount)
	}
	if holdDur := revHighAct.HoldUntil.Sub(revHighAct.CreatedAt); holdDur < 3590*time.Second || holdDur > 3610*time.Second {
		t.Fatalf("el-review-high HoldUntil - CreatedAt = %v, want ~3600s", holdDur)
	}
}
