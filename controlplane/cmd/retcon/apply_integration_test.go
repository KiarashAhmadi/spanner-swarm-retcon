//go:build integration

package main

import (
	"bytes"
	"context"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"math/big"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"cloud.google.com/go/spanner"
	"github.com/google/uuid"

	"github.com/KiarashAhmadi/spanner-swarm-retcon/controlplane/internal/attach"
	"github.com/KiarashAhmadi/spanner-swarm-retcon/controlplane/internal/config"
	"github.com/KiarashAhmadi/spanner-swarm-retcon/controlplane/internal/migrate"
	"github.com/KiarashAhmadi/spanner-swarm-retcon/controlplane/internal/store"
)

func randomConfigDBID(t *testing.T) string {
	t.Helper()
	var b [8]byte
	if _, err := rand.Read(b[:]); err != nil {
		t.Fatalf("rand.Read: %v", err)
	}
	return "rt_cfg_" + hex.EncodeToString(b[:])
}

func TestM8_2_I6_I12_RetconApplyDryRunApplyIdempotencyAndPrune(t *testing.T) {
	project := strings.TrimSpace(os.Getenv("RETCON_SPANNER_PROJECT"))
	instance := strings.TrimSpace(os.Getenv("RETCON_SPANNER_INSTANCE"))
	if project == "" || instance == "" {
		t.Fatal("RETCON_SPANNER_PROJECT and RETCON_SPANNER_INSTANCE must be set for integration tests")
	}

	ctx, cancel := context.WithTimeout(context.Background(), 12*time.Minute)
	defer cancel()

	dbID := randomConfigDBID(t)
	plainDDL := []string{
		`CREATE TABLE Accounts (
			AccountId UUID NOT NULL,
			HolderName STRING(256),
			Balance NUMERIC NOT NULL
		) PRIMARY KEY (AccountId)`,
		`CREATE TABLE LegacyAudit (
			AuditId INT64 NOT NULL,
			Payload STRING(MAX)
		) PRIMARY KEY (AuditId)`,
		`CREATE SCHEMA ledger`,
		`CREATE TABLE ledger.LedgerEntries (
			AccountId UUID NOT NULL,
			PostedAt TIMESTAMP NOT NULL,
			EntryId UUID NOT NULL,
			Delta NUMERIC NOT NULL,
			Memo STRING(256)
		) PRIMARY KEY (AccountId, PostedAt, EntryId)`,
		`CREATE TABLE ledger.ComplianceTags (
			TagKey BYTES(16) NOT NULL,
			EffectiveDate DATE NOT NULL,
			Active BOOL NOT NULL,
			Label STRING(128)
		) PRIMARY KEY (TagKey, EffectiveDate, Active)`,
	}

	t.Cleanup(func() {
		dropCtx, dropCancel := context.WithTimeout(context.Background(), 2*time.Minute)
		defer dropCancel()
		if err := migrate.DropDatabase(dropCtx, project, instance, dbID); err != nil {
			t.Logf("warning: drop database %s: %v", dbID, err)
		}
	})
	if err := migrate.CreateDatabaseRaw(ctx, project, instance, dbID, plainDDL); err != nil {
		t.Fatalf("CreateDatabaseRaw(%s): %v", dbID, err)
	}

	dbPath := fmt.Sprintf("projects/%s/instances/%s/databases/%s", project, instance, dbID)
	client, err := spanner.NewClient(ctx, dbPath)
	if err != nil {
		t.Fatalf("spanner.NewClient: %v", err)
	}
	defer client.Close()

	acctID := uuid.New()
	if _, err := client.Apply(ctx, []*spanner.Mutation{
		spanner.Insert("Accounts", []string{"AccountId", "HolderName", "Balance"}, []any{acctID, "Alice", big.NewRat(50000, 100)}),
		spanner.Insert("LegacyAudit", []string{"AuditId", "Payload"}, []any{int64(1), "untouched"}),
	}); err != nil {
		t.Fatalf("seed brownfield rows: %v", err)
	}

	dir := t.TempDir()
	manifestPath := filepath.Join(dir, "retcon.yaml")
	env := envMap(map[string]string{
		"RETCON_SPANNER_PROJECT":  project,
		"RETCON_SPANNER_INSTANCE": instance,
		"TEST_DB_NAME":            dbID,
	})

	manifestV1 := `apiVersion: retcon.dev/v1
databases:
  - id: brownfield-test
    project: ${RETCON_SPANNER_PROJECT}
    instance: ${RETCON_SPANNER_INSTANCE}
    database: ${TEST_DB_NAME}
    tables:
      - name: Accounts
        tracking: inline
        policy: DELTA_RECONCILE
        delta_columns: [Balance]
        clean_view: true
      - name: ledger.LedgerEntries
        tracking: sidecar
        policy: APPEND_REVERSAL
        reversal:
          mode: ROW
          negate_columns: [Delta]
          key_columns:
            EntryId: GENERATE_UUID
            PostedAt: COMMIT_TIMESTAMP
          set_columns:
            Memo: REVERSAL
      - name: ledger.ComplianceTags
        tracking: sidecar
        policy: READ_ONLY_TRACKED
    guards:
      - name: neg-balance
        sql: "SELECT StepId FROM retcon.AgentSteps WHERE Status = 'CLEAN'"
        interval: 60s
        mode: contain
    queries:
      - name: account_entries
        description: Join an account with its sidecar ledger entries.
        sql: >-
          SELECT a.AccountId, a.HolderName, a.RetconStepId AS AccountStepId,
                 e.PostedAt, e.EntryId, e.Delta
          FROM Accounts AS a
          JOIN ledger.LedgerEntries AS e ON e.AccountId = a.AccountId
          WHERE a.AccountId = @aid
        params:
          - {name: aid, type: UUID}
        sources:
          - {table: Accounts, key: [AccountId], step: AccountStepId}
          - {table: ledger.LedgerEntries, key: [AccountId, PostedAt, EntryId]}
        max_rows: 100
      - name: all_tags
        sql: "SELECT TagKey, EffectiveDate, Active, Label FROM ledger.ComplianceTags"
        sources:
          - {table: ledger.ComplianceTags, key: [TagKey, EffectiveDate, Active]}
  - id: other-unreached
    project: ${RETCON_SPANNER_PROJECT}
    instance: ${RETCON_SPANNER_INSTANCE}
    database: nonexistent-db-never-touched
`
	if err := os.WriteFile(manifestPath, []byte(manifestV1), 0o600); err != nil {
		t.Fatalf("WriteFile v1: %v", err)
	}

	// 1. retcon registry -f retcon.yaml via main dispatch table
	var stdout, stderr bytes.Buffer
	if code := run([]string{"registry", "-f", manifestPath}, env, &stdout, &stderr); code != 0 {
		t.Fatalf("retcon registry exit=%d stderr=%q", code, stderr.String())
	}
	var regEntries []config.RegistryEntry
	if err := json.Unmarshal(stdout.Bytes(), &regEntries); err != nil {
		t.Fatalf("unmarshal registry: %v", err)
	}
	if len(regEntries) != 2 || regEntries[0].ID != "brownfield-test" || regEntries[0].Database != dbID || regEntries[1].ID != "other-unreached" {
		t.Fatalf("unexpected registry entries: %+v", regEntries)
	}

	// 1b. retcon apply rejects a manifest containing the removed drift: block with migration guidance.
	driftManifestPath := filepath.Join(dir, "retcon-drift.yaml")
	driftManifest := `apiVersion: retcon.dev/v1
databases:
  - id: brownfield-test
    project: ${RETCON_SPANNER_PROJECT}
    instance: ${RETCON_SPANNER_INSTANCE}
    database: ${TEST_DB_NAME}
    drift:
      trusted_tags:
        - tag: core-batch
          tables: ["*"]
`
	if err := os.WriteFile(driftManifestPath, []byte(driftManifest), 0o600); err != nil {
		t.Fatalf("WriteFile drift manifest: %v", err)
	}
	stdout.Reset()
	stderr.Reset()
	if code := run([]string{"apply", "-f", driftManifestPath, "--dry-run"}, env, &stdout, &stderr); code == 0 {
		t.Fatalf("expected retcon apply to reject drift: block, got exit=0 stdout=%q", stdout.String())
	}
	if errOut := stderr.String(); !strings.Contains(errOut, "databases[0].drift is no longer supported") ||
		!strings.Contains(errOut, "M12 (D36)") ||
		!strings.Contains(errOut, "infra/README.md") {
		t.Fatalf("expected M12 migration guidance in stderr, got %q", errOut)
	}

	// 2. First --dry-run (filtered to --database=brownfield-test) must report DDL + metadata adds and write nothing (I12).
	stdout.Reset()
	stderr.Reset()
	if code := run([]string{"apply", "-f", manifestPath, "--database=brownfield-test", "--dry-run"}, env, &stdout, &stderr); code != 0 {
		t.Fatalf("retcon apply dry-run 1 exit=%d stderr=%q", code, stderr.String())
	}
	dry1 := stdout.String()
	for _, want := range []string{
		"CREATE SCHEMA retcon",
		"ALTER TABLE `Accounts` ADD COLUMN RetconStepId",
		"CREATE OR REPLACE VIEW `Accounts_Clean`",
		"+ [add] retcon.TrackedTables Accounts",
		"+ [add] retcon.TablePolicies Accounts",
		"+ [add] retcon.GuardRules neg-balance",
		"+ [add] retcon.NamedQueries account_entries",
		"+ [add] retcon.NamedQueries all_tags",
	} {
		if !strings.Contains(dry1, want) {
			t.Errorf("dry-run 1 output missing %q:\n%s", want, dry1)
		}
	}
	if strings.Contains(dry1, "] retcon.DriftRules") {
		t.Errorf("dry-run 1 metadata diff must not reconcile retcon.DriftRules:\n%s", dry1)
	}
	repAfterDry1, err := attach.Inspect(ctx, project, instance, dbID)
	if err != nil {
		t.Fatalf("Inspect after dry-run 1: %v", err)
	}
	if repAfterDry1.Retcon.SchemaExists {
		t.Fatal("I12 violation: --dry-run created retcon schema")
	}

	// 3. First --apply.
	stdout.Reset()
	stderr.Reset()
	if code := run([]string{"apply", "-f", manifestPath, "--database=brownfield-test", "--apply"}, env, &stdout, &stderr); code != 0 {
		t.Fatalf("retcon apply 1 exit=%d stderr=%q", code, stderr.String())
	}

	// Verify customer rows untouched (I6) and Accounts_Clean view works.
	var auditPayload string
	if row, err := client.Single().ReadRow(ctx, "LegacyAudit", spanner.Key{int64(1)}, []string{"Payload"}); err != nil {
		t.Fatalf("read LegacyAudit: %v", err)
	} else if err := row.Columns(&auditPayload); err != nil || auditPayload != "untouched" {
		t.Fatalf("LegacyAudit row = %q (err=%v), want untouched", auditPayload, err)
	}
	iter := client.Single().Query(ctx, spanner.Statement{SQL: `SELECT HolderName FROM Accounts_Clean`})
	row, err := iter.Next()
	iter.Stop()
	if err != nil {
		t.Fatalf("query Accounts_Clean: %v", err)
	}
	var holder string
	if err := row.Columns(&holder); err != nil || holder != "Alice" {
		t.Fatalf("Accounts_Clean returned %q (err=%v), want Alice", holder, err)
	}

	// 4. Second --dry-run after --apply MUST print no changes (I12).
	stdout.Reset()
	stderr.Reset()
	if code := run([]string{"apply", "-f", manifestPath, "--database=brownfield-test", "--dry-run"}, env, &stdout, &stderr); code != 0 {
		t.Fatalf("retcon apply dry-run 2 exit=%d stderr=%q", code, stderr.String())
	}
	dry2 := stdout.String()
	if !strings.Contains(dry2, "no changes required") {
		t.Fatalf("second --dry-run after --apply must print no changes, got:\n%s", dry2)
	}
	for _, forbidden := range []string{"+ [add]", "~ [change]", "- [remove]", "DDL:"} {
		if strings.Contains(dry2, forbidden) {
			t.Fatalf("second --dry-run must not contain %q, got:\n%s", forbidden, dry2)
		}
	}

	// 5. Seed GuardRules.LastRunAt, a legacy DriftRules row, and an unmanaged NamedQueries row (I6),
	// then update manifest to change guard interval and named query max_rows.
	lastRunTs := time.Now().UTC().Truncate(time.Microsecond)
	if _, err := client.Apply(ctx, []*spanner.Mutation{
		spanner.UpdateMap("retcon.GuardRules", map[string]any{
			"RuleName":  "neg-balance",
			"LastRunAt": lastRunTs,
		}),
		spanner.InsertOrUpdateMap("retcon.DriftRules", map[string]any{
			"TableName":      "*",
			"TransactionTag": "manual-tag",
			"Disposition":    "TRUSTED",
			"UpdatedAt":      spanner.CommitTimestamp,
		}),
		spanner.InsertMap(store.TableNamedQueries, map[string]any{
			"QueryName":   "manual_query",
			"Description": spanner.NullString{},
			"Statement":   "SELECT AccountId, RetconStepId FROM Accounts",
			"Params":      spanner.NullJSON{Value: []any{}, Valid: true},
			"Sources":     spanner.NullJSON{Value: []any{map[string]any{"table": "Accounts", "key": []any{"AccountId"}, "step": "RetconStepId"}}, Valid: true},
			"MaxRows":     int64(50),
			"Enabled":     true,
		}),
	}); err != nil {
		t.Fatalf("seed update scenario: %v", err)
	}

	manifestV2 := strings.Replace(manifestV1, "interval: 60s", "interval: 120s", 1)
	manifestV2 = strings.Replace(manifestV2, "max_rows: 100", "max_rows: 250", 1)
	if err := os.WriteFile(manifestPath, []byte(manifestV2), 0o600); err != nil {
		t.Fatalf("WriteFile v2: %v", err)
	}

	// Dry-run v2: must show guard and named query changes and NOT delete manual-tag (I6).
	stdout.Reset()
	stderr.Reset()
	if code := run([]string{"apply", "-f", manifestPath, "--database=brownfield-test", "--dry-run"}, env, &stdout, &stderr); code != 0 {
		t.Fatalf("retcon apply dry-run v2 exit=%d stderr=%q", code, stderr.String())
	}
	dryV2 := stdout.String()
	if strings.Contains(dryV2, "manual-tag") {
		t.Errorf("I6: dry-run without --prune must not remove unmanaged manual-tag:\n%s", dryV2)
	}
	if strings.Contains(dryV2, "manual_query") {
		t.Errorf("I6: dry-run without --prune must not remove unmanaged manual_query:\n%s", dryV2)
	}
	if !strings.Contains(dryV2, "~ [change] retcon.NamedQueries account_entries") {
		t.Errorf("expected NamedQueries account_entries update in dry-run v2:\n%s", dryV2)
	}

	// Apply v2: preserves LastRunAt and manual-tag.
	stdout.Reset()
	stderr.Reset()
	if code := run([]string{"apply", "-f", manifestPath, "--database=brownfield-test", "--apply"}, env, &stdout, &stderr); code != 0 {
		t.Fatalf("retcon apply v2 exit=%d stderr=%q", code, stderr.String())
	}

	// Verify GuardRules.LastRunAt was preserved.
	var gotLastRun spanner.NullTime
	if row, err := client.Single().ReadRow(ctx, store.TableGuardRules, spanner.Key{"neg-balance"}, []string{"LastRunAt"}); err != nil {
		t.Fatalf("read GuardRules.LastRunAt: %v", err)
	} else if err := row.Columns(&gotLastRun); err != nil || !gotLastRun.Valid || !gotLastRun.Time.Equal(lastRunTs) {
		t.Fatalf("GuardRules.LastRunAt = %+v, want %v (must not be clobbered)", gotLastRun, lastRunTs)
	}

	// Verify manual-tag and manual_query still exist without --prune (I6), and account_entries updated.
	if _, err := client.Single().ReadRow(ctx, store.TableDriftRules, spanner.Key{"*", "manual-tag"}, []string{"Disposition"}); err != nil {
		t.Fatalf("I6: unmanaged DriftRules row manual-tag should remain without --prune: %v", err)
	}
	if _, err := client.Single().ReadRow(ctx, store.TableNamedQueries, spanner.Key{"manual_query"}, []string{"MaxRows"}); err != nil {
		t.Fatalf("I6: unmanaged NamedQueries row manual_query should remain without --prune: %v", err)
	}
	var gotMaxRows int64
	if row, err := client.Single().ReadRow(ctx, store.TableNamedQueries, spanner.Key{"account_entries"}, []string{"MaxRows"}); err != nil {
		t.Fatalf("read NamedQueries account_entries: %v", err)
	} else if err := row.Columns(&gotMaxRows); err != nil || gotMaxRows != 250 {
		t.Fatalf("NamedQueries account_entries.MaxRows = %d (err=%v), want 250", gotMaxRows, err)
	}

	// Second dry-run after v2 apply must print no changes.
	stdout.Reset()
	stderr.Reset()
	if code := run([]string{"apply", "-f", manifestPath, "--database=brownfield-test", "--dry-run"}, env, &stdout, &stderr); code != 0 {
		t.Fatalf("retcon apply dry-run v2 post-apply exit=%d stderr=%q", code, stderr.String())
	}
	if !strings.Contains(stdout.String(), "no changes required") {
		t.Fatalf("expected no changes after v2 apply, got:\n%s", stdout.String())
	}

	// 6. --prune removes unmanaged manual_query while leaving the legacy DriftRules row untouched,
	// and subsequent --dry-run --prune prints no changes.
	stdout.Reset()
	stderr.Reset()
	if code := run([]string{"apply", "-f", manifestPath, "--database=brownfield-test", "--dry-run", "--prune"}, env, &stdout, &stderr); code != 0 {
		t.Fatalf("retcon apply dry-run --prune exit=%d stderr=%q", code, stderr.String())
	}
	if strings.Contains(stdout.String(), "retcon.DriftRules") || strings.Contains(stdout.String(), "manual-tag") {
		t.Fatalf("legacy DriftRules row must not be read or pruned with --prune:\n%s", stdout.String())
	}
	if !strings.Contains(stdout.String(), "- [remove] retcon.NamedQueries manual_query") {
		t.Fatalf("expected manual_query removal with --prune:\n%s", stdout.String())
	}

	stdout.Reset()
	stderr.Reset()
	if code := run([]string{"apply", "-f", manifestPath, "--database=brownfield-test", "--apply", "--prune"}, env, &stdout, &stderr); code != 0 {
		t.Fatalf("retcon apply --prune exit=%d stderr=%q", code, stderr.String())
	}

	// Verify legacy DriftRules row survived --apply --prune untouched.
	var gotDisp string
	if row, err := client.Single().ReadRow(ctx, store.TableDriftRules, spanner.Key{"*", "manual-tag"}, []string{"Disposition"}); err != nil {
		t.Fatalf("legacy DriftRules row manual-tag must remain untouched after --prune: %v", err)
	} else if err := row.Columns(&gotDisp); err != nil || gotDisp != "TRUSTED" {
		t.Fatalf("legacy DriftRules disposition = %q (err=%v), want TRUSTED", gotDisp, err)
	}

	stdout.Reset()
	stderr.Reset()
	if code := run([]string{"apply", "-f", manifestPath, "--database=brownfield-test", "--dry-run", "--prune"}, env, &stdout, &stderr); code != 0 {
		t.Fatalf("retcon apply dry-run post-prune exit=%d stderr=%q", code, stderr.String())
	}
	if !strings.Contains(stdout.String(), "no changes required") {
		t.Fatalf("expected no changes after --prune apply, got:\n%s", stdout.String())
	}
}
