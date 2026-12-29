package config

import (
	"encoding/json"
	"path/filepath"
	"reflect"
	"strings"
	"testing"

	"github.com/KiarashAhmadi/spanner-swarm-retcon/controlplane/internal/attach"
	"github.com/KiarashAhmadi/spanner-swarm-retcon/controlplane/internal/store"
)

func mapEnv(m map[string]string) func(string) string {
	return func(k string) string { return m[k] }
}

func TestParse_ValidManifestEnvInterpolationAndDefaults(t *testing.T) {
	yamlSrc := `
# Comment with ${UNSET_COMMENT_VAR} must be ignored.
apiVersion: retcon.dev/v1
databases:
  - id: brownfield-db
    project: ${RETCON_SPANNER_PROJECT}
    instance: ${RETCON_SPANNER_INSTANCE}
    database: brownfield-db
    service_account: ${RETCON_SA:-}
    tables:
      - {name: Accounts, tracking: inline, policy: MVCC_RESTORE}
      - {name: AccountBalances, policy: delta_reconcile, delta_columns: [Balance], clean_view: true}
      - name: ledger.LedgerEntries
        tracking: sidecar
        policy: APPEND_REVERSAL
        reversal:
          mode: row
          negate_columns: [Delta]
          key_columns: {EntryId: generate_uuid, PostedAt: commit_timestamp}
          set_columns: {Memo: REVERSAL}
          reference_column: ReversesEntryId
          incident_column: RetconIncidentId
      - {name: ledger.ComplianceTags, tracking: sidecar, policy: READ_ONLY_TRACKED}
    guards:
      - name: refund-velocity
        sql: "SELECT StepId FROM retcon.AgentSteps WHERE Status = 'CLEAN'"
        interval: 60s
        mode: contain
        alert_channels: [pagerduty, slack]
    queries:
      - name: " account_lookup "
        description: " Look up an account by holder. "
        sql: "SELECT AccountId, HolderName, RetconStepId FROM Accounts WHERE HolderName = @holder"
        params:
          - {name: holder, type: string}
          - {name: active, type: bool, required: false}
        sources:
          - {table: Accounts, key: [AccountId], step: RetconStepId}
      - name: ledger_entries
        sql: "SELECT AccountId, PostedAt, EntryId, Delta FROM ledger.LedgerEntries"
        sources:
          - {table: ledger.LedgerEntries, key: [AccountId, PostedAt, EntryId]}
        max_rows: 500
        enabled: false
`
	env := mapEnv(map[string]string{
		"RETCON_SPANNER_PROJECT":  "test-project",
		"RETCON_SPANNER_INSTANCE": "test-instance",
	})

	cfg, err := Parse([]byte(yamlSrc), env)
	if err != nil {
		t.Fatalf("Parse valid manifest: %v", err)
	}
	if len(cfg.Databases) != 1 {
		t.Fatalf("databases len = %d, want 1", len(cfg.Databases))
	}
	db := cfg.Databases[0]
	if db.Project != "test-project" || db.Instance != "test-instance" || db.ServiceAccount != "" {
		t.Fatalf("unexpected interpolated fields: %+v", db)
	}
	if db.Retention != attach.DefaultAttachRetention || db.HiddenColumns != "auto" {
		t.Fatalf("unexpected defaults: retention=%q hidden=%q", db.Retention, db.HiddenColumns)
	}
	if db.Tables[1].Tracking != store.TrackingModeInline || db.Tables[1].Policy != PolicyDeltaReconcile || !db.Tables[1].CleanView {
		t.Fatalf("unexpected table[1]: %+v", db.Tables[1])
	}
	if db.Tables[2].Reversal.Mode != ReversalModeRow || db.Tables[2].Reversal.KeyColumns["EntryId"] != KeyGenUUID {
		t.Fatalf("unexpected reversal normalization: %+v", db.Tables[2].Reversal)
	}
	if db.Guards[0].IntervalSeconds != 60 || db.Guards[0].Mode != GuardModeContain || db.Guards[0].Enabled == nil || !*db.Guards[0].Enabled {
		t.Fatalf("unexpected guard normalization: %+v", db.Guards[0])
	}
	if len(db.Queries) != 2 {
		t.Fatalf("queries len = %d, want 2", len(db.Queries))
	}
	q0 := db.Queries[0]
	if q0.Name != "account_lookup" || q0.Description != "Look up an account by holder." ||
		q0.MaxRows == nil || *q0.MaxRows != DefaultQueryMaxRows ||
		q0.Enabled == nil || !*q0.Enabled ||
		len(q0.Params) != 2 || q0.Params[0].Type != "STRING" || q0.Params[0].Required == nil || !*q0.Params[0].Required ||
		q0.Params[1].Type != "BOOL" || q0.Params[1].Required == nil || *q0.Params[1].Required ||
		len(q0.Sources) != 1 || q0.Sources[0].Step == nil || *q0.Sources[0].Step != "RetconStepId" {
		t.Fatalf("unexpected query[0] normalization: %+v", q0)
	}
	q1 := db.Queries[1]
	if q1.Name != "ledger_entries" || q1.Sources[0].Step != nil ||
		q1.MaxRows == nil || *q1.MaxRows != 500 ||
		q1.Enabled == nil || *q1.Enabled {
		t.Fatalf("unexpected query[1] normalization: %+v", q1)
	}
}

func TestParse_RejectsUnknownKeysDuplicateKeysAndInvalidConfigs(t *testing.T) {
	baseEnv := mapEnv(map[string]string{
		"RETCON_SPANNER_PROJECT":  "p",
		"RETCON_SPANNER_INSTANCE": "i",
	})

	cases := []struct {
		name    string
		yaml    string
		wantErr string
	}{
		{
			name:    "unknown top-level key",
			yaml:    "apiVersion: retcon.dev/v1\nextra: true\ndatabases:\n  - {id: a, project: p, instance: i, database: db1}\n",
			wantErr: "field extra not found",
		},
		{
			name:    "unknown nested table key",
			yaml:    "apiVersion: retcon.dev/v1\ndatabases:\n  - id: a\n    project: p\n    instance: i\n    database: db1\n    tables:\n      - {name: T, bogus: 1}\n",
			wantErr: "field bogus not found",
		},
		{
			name:    "duplicate key",
			yaml:    "apiVersion: retcon.dev/v1\ndatabases:\n  - id: a\n    project: p\n    project: p2\n    instance: i\n    database: db1\n",
			wantErr: "duplicate key",
		},
		{
			name:    "unresolved env var",
			yaml:    "apiVersion: retcon.dev/v1\ndatabases:\n  - id: a\n    project: ${MISSING_PROJ}\n    instance: i\n    database: db1\n",
			wantErr: "unresolved environment variable",
		},
		{
			name:    "unresolved env var in flow mapping",
			yaml:    "apiVersion: retcon.dev/v1\ndatabases:\n  - {id: a, project: \"${MISSING_PROJ}\", instance: i, database: db1}\n",
			wantErr: "unresolved environment variable",
		},
		{
			name:    "wrong apiVersion",
			yaml:    "apiVersion: retcon.dev/v2\ndatabases:\n  - {id: a, project: p, instance: i, database: db1}\n",
			wantErr: "unsupported apiVersion",
		},
		{
			name:    "empty databases",
			yaml:    "apiVersion: retcon.dev/v1\ndatabases: []\n",
			wantErr: "at least one entry",
		},
		{
			name:    "duplicate database id",
			yaml:    "apiVersion: retcon.dev/v1\ndatabases:\n  - {id: a, project: p, instance: i, database: db1}\n  - {id: a, project: p, instance: i, database: db2}\n",
			wantErr: "duplicate database id",
		},
		{
			name:    "delta_reconcile missing delta_columns",
			yaml:    "apiVersion: retcon.dev/v1\ndatabases:\n  - id: a\n    project: p\n    instance: i\n    database: db1\n    tables:\n      - {name: Accounts, policy: DELTA_RECONCILE}\n",
			wantErr: "delta_columns is required",
		},
		{
			name:    "append_reversal missing reversal",
			yaml:    "apiVersion: retcon.dev/v1\ndatabases:\n  - id: a\n    project: p\n    instance: i\n    database: db1\n    tables:\n      - {name: Ledger, policy: APPEND_REVERSAL}\n",
			wantErr: "reversal is required",
		},
		{
			name:    "mvcc_restore forbids delta_columns",
			yaml:    "apiVersion: retcon.dev/v1\ndatabases:\n  - id: a\n    project: p\n    instance: i\n    database: db1\n    tables:\n      - {name: Accounts, policy: MVCC_RESTORE, delta_columns: [Balance]}\n",
			wantErr: "delta_columns is not allowed",
		},
		{
			name:    "retcon internal table forbidden",
			yaml:    "apiVersion: retcon.dev/v1\ndatabases:\n  - id: a\n    project: p\n    instance: i\n    database: db1\n    tables:\n      - {name: retcon.AgentSteps}\n",
			wantErr: "cannot manage internal table",
		},
		{
			name:    "invalid reversal mode",
			yaml:    "apiVersion: retcon.dev/v1\ndatabases:\n  - id: a\n    project: p\n    instance: i\n    database: db1\n    tables:\n      - {name: Ledger, policy: APPEND_REVERSAL, reversal: {mode: BOGUS}}\n",
			wantErr: "expected ROW",
		},
		{
			name:    "guard fractional second interval",
			yaml:    "apiVersion: retcon.dev/v1\ndatabases:\n  - id: a\n    project: p\n    instance: i\n    database: db1\n    guards:\n      - {name: g1, sql: 'SELECT 1 AS StepId', interval: 500ms, mode: contain}\n",
			wantErr: "positive whole number of seconds",
		},
		{
			name:    "multi-document YAML rejected",
			yaml:    "apiVersion: retcon.dev/v1\ndatabases:\n  - {id: a, project: p, instance: i, database: db1}\n---\napiVersion: retcon.dev/v1\n",
			wantErr: "multiple YAML documents",
		},
		{
			name:    "query invalid name starting with digit",
			yaml:    "apiVersion: retcon.dev/v1\ndatabases:\n  - id: a\n    project: p\n    instance: i\n    database: db1\n    tables: [{name: T}]\n    queries: [{name: 1bad, sql: 'SELECT 1', sources: [{table: T, key: [Id], step: RetconStepId}]}]\n",
			wantErr: "invalid name",
		},
		{
			name:    "query invalid name with hyphen",
			yaml:    "apiVersion: retcon.dev/v1\ndatabases:\n  - id: a\n    project: p\n    instance: i\n    database: db1\n    tables: [{name: T}]\n    queries: [{name: bad-name, sql: 'SELECT 1', sources: [{table: T, key: [Id], step: RetconStepId}]}]\n",
			wantErr: "invalid name",
		},
		{
			name:    "query name longer than 48 chars",
			yaml:    "apiVersion: retcon.dev/v1\ndatabases:\n  - id: a\n    project: p\n    instance: i\n    database: db1\n    tables: [{name: T}]\n    queries: [{name: " + strings.Repeat("a", 49) + ", sql: 'SELECT 1', sources: [{table: T, key: [Id], step: RetconStepId}]}]\n",
			wantErr: "invalid name",
		},
		{
			name:    "query duplicate name",
			yaml:    "apiVersion: retcon.dev/v1\ndatabases:\n  - id: a\n    project: p\n    instance: i\n    database: db1\n    tables: [{name: T}]\n    queries:\n      - {name: q1, sql: 'SELECT 1', sources: [{table: T, key: [Id], step: RetconStepId}]}\n      - {name: q1, sql: 'SELECT 1', sources: [{table: T, key: [Id], step: RetconStepId}]}\n",
			wantErr: "duplicate query name",
		},
		{
			name:    "query description too long",
			yaml:    "apiVersion: retcon.dev/v1\ndatabases:\n  - id: a\n    project: p\n    instance: i\n    database: db1\n    tables: [{name: T}]\n    queries: [{name: q1, description: '" + strings.Repeat("x", 1025) + "', sql: 'SELECT 1', sources: [{table: T, key: [Id], step: RetconStepId}]}]\n",
			wantErr: "description must be at most 1024",
		},
		{
			name:    "query empty sql",
			yaml:    "apiVersion: retcon.dev/v1\ndatabases:\n  - id: a\n    project: p\n    instance: i\n    database: db1\n    tables: [{name: T}]\n    queries: [{name: q1, sql: '   ', sources: [{table: T, key: [Id], step: RetconStepId}]}]\n",
			wantErr: "sql is required",
		},
		{
			name:    "query invalid param name",
			yaml:    "apiVersion: retcon.dev/v1\ndatabases:\n  - id: a\n    project: p\n    instance: i\n    database: db1\n    tables: [{name: T}]\n    queries: [{name: q1, sql: 'SELECT 1', params: [{name: bad-p, type: STRING}], sources: [{table: T, key: [Id], step: RetconStepId}]}]\n",
			wantErr: "params[0]: invalid name",
		},
		{
			name:    "query duplicate param name",
			yaml:    "apiVersion: retcon.dev/v1\ndatabases:\n  - id: a\n    project: p\n    instance: i\n    database: db1\n    tables: [{name: T}]\n    queries: [{name: q1, sql: 'SELECT 1', params: [{name: p1, type: STRING}, {name: p1, type: INT64}], sources: [{table: T, key: [Id], step: RetconStepId}]}]\n",
			wantErr: "duplicate param name",
		},
		{
			name:    "query invalid param type",
			yaml:    "apiVersion: retcon.dev/v1\ndatabases:\n  - id: a\n    project: p\n    instance: i\n    database: db1\n    tables: [{name: T}]\n    queries: [{name: q1, sql: 'SELECT 1', params: [{name: p1, type: 'ARRAY<STRING>'}], sources: [{table: T, key: [Id], step: RetconStepId}]}]\n",
			wantErr: "invalid scalar type",
		},
		{
			name:    "query empty sources",
			yaml:    "apiVersion: retcon.dev/v1\ndatabases:\n  - id: a\n    project: p\n    instance: i\n    database: db1\n    tables: [{name: T}]\n    queries: [{name: q1, sql: 'SELECT 1', sources: []}]\n",
			wantErr: "sources must contain at least one entry",
		},
		{
			name:    "query unknown source table",
			yaml:    "apiVersion: retcon.dev/v1\ndatabases:\n  - id: a\n    project: p\n    instance: i\n    database: db1\n    tables: [{name: T}]\n    queries: [{name: q1, sql: 'SELECT 1', sources: [{table: Unknown, key: [Id], step: RetconStepId}]}]\n",
			wantErr: "not declared in tables",
		},
		{
			name:    "query empty source key",
			yaml:    "apiVersion: retcon.dev/v1\ndatabases:\n  - id: a\n    project: p\n    instance: i\n    database: db1\n    tables: [{name: T}]\n    queries: [{name: q1, sql: 'SELECT 1', sources: [{table: T, key: [], step: RetconStepId}]}]\n",
			wantErr: "key must contain at least one column",
		},
		{
			name:    "query empty key column name",
			yaml:    "apiVersion: retcon.dev/v1\ndatabases:\n  - id: a\n    project: p\n    instance: i\n    database: db1\n    tables: [{name: T}]\n    queries: [{name: q1, sql: 'SELECT 1', sources: [{table: T, key: ['  '], step: RetconStepId}]}]\n",
			wantErr: "key column name must be non-empty",
		},
		{
			name:    "query duplicate key column",
			yaml:    "apiVersion: retcon.dev/v1\ndatabases:\n  - id: a\n    project: p\n    instance: i\n    database: db1\n    tables: [{name: T}]\n    queries: [{name: q1, sql: 'SELECT 1', sources: [{table: T, key: [Id, Id], step: RetconStepId}]}]\n",
			wantErr: "duplicate key column",
		},
		{
			name:    "query inline source missing step",
			yaml:    "apiVersion: retcon.dev/v1\ndatabases:\n  - id: a\n    project: p\n    instance: i\n    database: db1\n    tables: [{name: T}]\n    queries: [{name: q1, sql: 'SELECT 1', sources: [{table: T, key: [Id]}]}]\n",
			wantErr: "step is required for INLINE table",
		},
		{
			name:    "query inline source blank step",
			yaml:    "apiVersion: retcon.dev/v1\ndatabases:\n  - id: a\n    project: p\n    instance: i\n    database: db1\n    tables: [{name: T, tracking: inline}]\n    queries: [{name: q1, sql: 'SELECT 1', sources: [{table: T, key: [Id], step: '   '}]}]\n",
			wantErr: "step is required for INLINE table",
		},
		{
			name:    "query max_rows zero",
			yaml:    "apiVersion: retcon.dev/v1\ndatabases:\n  - id: a\n    project: p\n    instance: i\n    database: db1\n    tables: [{name: T}]\n    queries: [{name: q1, sql: 'SELECT 1', sources: [{table: T, key: [Id], step: RetconStepId}], max_rows: 0}]\n",
			wantErr: "max_rows must be between 1 and 1000",
		},
		{
			name:    "query max_rows over 1000",
			yaml:    "apiVersion: retcon.dev/v1\ndatabases:\n  - id: a\n    project: p\n    instance: i\n    database: db1\n    tables: [{name: T}]\n    queries: [{name: q1, sql: 'SELECT 1', sources: [{table: T, key: [Id], step: RetconStepId}], max_rows: 1001}]\n",
			wantErr: "max_rows must be between 1 and 1000",
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			_, err := Parse([]byte(tc.yaml), baseEnv)
			if err == nil {
				t.Fatalf("expected error containing %q, got nil", tc.wantErr)
			}
			if !strings.Contains(err.Error(), tc.wantErr) {
				t.Fatalf("error = %q, want substring %q", err.Error(), tc.wantErr)
			}
		})
	}
}

func TestParse_RejectsObsoleteExternalActionFieldsWithMigrationGuidance(t *testing.T) {
	env := mapEnv(map[string]string{
		"REV_MODE": "action",
	})

	cases := []struct {
		name string
		yaml string
		want string
	}{
		{
			name: "databases.escrow block",
			yaml: "apiVersion: retcon.dev/v1\ndatabases:\n  - id: a\n    project: p\n    instance: i\n    database: db1\n    escrow:\n      routes: []\n",
			want: `retcon.yaml: databases[0].escrow is no longer supported; external actions were removed in M11 (D34); remove the escrow block — see infra/README.md, "Removing external actions (M11 cutover runbook)"`,
		},
		{
			name: "databases[1].escrow null",
			yaml: "apiVersion: retcon.dev/v1\ndatabases:\n  - {id: a, project: p, instance: i, database: db1}\n  - {id: b, project: p, instance: i, database: db2, escrow: null}\n",
			want: `retcon.yaml: databases[1].escrow is no longer supported; external actions were removed in M11 (D34); remove the escrow block — see infra/README.md, "Removing external actions (M11 cutover runbook)"`,
		},
		{
			name: "reversal.action_type",
			yaml: "apiVersion: retcon.dev/v1\ndatabases:\n  - id: a\n    project: p\n    instance: i\n    database: db1\n    tables:\n      - {name: Ledger, policy: APPEND_REVERSAL, reversal: {mode: ROW, action_type: refund.issue}}\n",
			want: `retcon.yaml: databases[0].tables[0].reversal.action_type is no longer supported; external actions were removed in M11 (D34); migrate to mode: ROW or another recovery policy — see infra/README.md, "Removing external actions (M11 cutover runbook)"`,
		},
		{
			name: "reversal.mode ACTION uppercase",
			yaml: "apiVersion: retcon.dev/v1\ndatabases:\n  - id: a\n    project: p\n    instance: i\n    database: db1\n    tables:\n      - {name: Accounts}\n      - {name: Ledger, policy: APPEND_REVERSAL, reversal: {mode: ACTION}}\n",
			want: `retcon.yaml: databases[0].tables[1].reversal.mode "ACTION" is no longer supported; external actions were removed in M11 (D34); migrate to mode: ROW or another recovery policy — see infra/README.md, "Removing external actions (M11 cutover runbook)"`,
		},
		{
			name: "reversal.mode action case-insensitive and env interpolated",
			yaml: "apiVersion: retcon.dev/v1\ndatabases:\n  - id: a\n    project: p\n    instance: i\n    database: db1\n    tables:\n      - {name: Ledger, policy: APPEND_REVERSAL, reversal: {mode: \"${REV_MODE}\"}}\n",
			want: `retcon.yaml: databases[0].tables[0].reversal.mode "ACTION" is no longer supported; external actions were removed in M11 (D34); migrate to mode: ROW or another recovery policy — see infra/README.md, "Removing external actions (M11 cutover runbook)"`,
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			_, err := Parse([]byte(tc.yaml), env)
			if err == nil {
				t.Fatalf("expected error %q, got nil", tc.want)
			}
			if err.Error() != tc.want {
				t.Fatalf("error = %q, want %q", err.Error(), tc.want)
			}
		})
	}
}

func TestParse_RejectsObsoleteDriftFieldWithMigrationGuidance(t *testing.T) {
	cases := []struct {
		name string
		yaml string
		want string
	}{
		{
			name: "databases[0].drift trusted_tags",
			yaml: "apiVersion: retcon.dev/v1\ndatabases:\n  - id: a\n    project: p\n    instance: i\n    database: db1\n    drift:\n      trusted_tags:\n        - {tag: erp-sync, tables: ['*']}\n",
			want: `retcon.yaml: databases[0].drift is no longer supported; the drift detector was removed in M12 (D36); remove the drift block — see infra/README.md, "Removing the drift detector (M12 cutover runbook)"`,
		},
		{
			name: "databases[0].drift rules",
			yaml: "apiVersion: retcon.dev/v1\ndatabases:\n  - id: a\n    project: p\n    instance: i\n    database: db1\n    drift:\n      rules:\n        - {table: Accounts, tag: rogue-job, disposition: drift}\n",
			want: `retcon.yaml: databases[0].drift is no longer supported; the drift detector was removed in M12 (D36); remove the drift block — see infra/README.md, "Removing the drift detector (M12 cutover runbook)"`,
		},
		{
			name: "databases[1].drift null",
			yaml: "apiVersion: retcon.dev/v1\ndatabases:\n  - {id: a, project: p, instance: i, database: db1}\n  - {id: b, project: p, instance: i, database: db2, drift: null}\n",
			want: `retcon.yaml: databases[1].drift is no longer supported; the drift detector was removed in M12 (D36); remove the drift block — see infra/README.md, "Removing the drift detector (M12 cutover runbook)"`,
		},
		{
			name: "databases[0].stream",
			yaml: "apiVersion: retcon.dev/v1\ndatabases:\n  - {id: a, project: p, instance: i, database: db1, stream: RetconChanges}\n",
			want: `retcon.yaml: databases[0].stream is no longer supported; the drift detector and Change Stream requirement were removed in M12 (D36); remove the stream field — see infra/README.md, "Removing the drift detector (M12 cutover runbook)"`,
		},
		{
			name: "databases[1].stream custom",
			yaml: "apiVersion: retcon.dev/v1\ndatabases:\n  - {id: a, project: p, instance: i, database: db1}\n  - {id: b, project: p, instance: i, database: db2, stream: CustomStream}\n",
			want: `retcon.yaml: databases[1].stream is no longer supported; the drift detector and Change Stream requirement were removed in M12 (D36); remove the stream field — see infra/README.md, "Removing the drift detector (M12 cutover runbook)"`,
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			_, err := Parse([]byte(tc.yaml), mapEnv(nil))
			if err == nil {
				t.Fatalf("expected error %q, got nil", tc.want)
			}
			if err.Error() != tc.want {
				t.Fatalf("error = %q, want %q", err.Error(), tc.want)
			}
		})
	}
}

func TestExampleManifestAndRegistryJSON(t *testing.T) {
	examplePath := filepath.Join("..", "..", "..", "infra", "retcon.example.yaml")
	env := mapEnv(map[string]string{
		"RETCON_SPANNER_PROJECT":  "demo-proj",
		"RETCON_SPANNER_INSTANCE": "demo-inst",
	})
	cfg, err := LoadFile(examplePath, env)
	if err != nil {
		t.Fatalf("LoadFile(%s): %v", examplePath, err)
	}
	if len(cfg.Databases) != 2 {
		t.Fatalf("expected 2 databases in example manifest, got %d", len(cfg.Databases))
	}
	if cfg.Databases[0].ID != "support-swarm" || cfg.Databases[1].ID != "brownfield-db" {
		t.Fatalf("unexpected database IDs: %s, %s", cfg.Databases[0].ID, cfg.Databases[1].ID)
	}
	wantQueries := []string{"customer_links", "demo_customer_tier", "demo_support_links"}
	gotQueries := make([]string, 0, len(cfg.Databases[0].Queries))
	for _, q := range cfg.Databases[0].Queries {
		gotQueries = append(gotQueries, q.Name)
	}
	if !reflect.DeepEqual(gotQueries, wantQueries) {
		t.Fatalf("expected support-swarm queries %v, got %v (%+v)", wantQueries, gotQueries, cfg.Databases[0].Queries)
	}
	qTier := cfg.Databases[0].Queries[1]
	if qTier.MaxRows == nil || *qTier.MaxRows != 1 || len(qTier.Sources) != 1 || len(qTier.Params) != 1 {
		t.Fatalf("unexpected demo_customer_tier config: %+v", qTier)
	}
	qLinks := cfg.Databases[0].Queries[2]
	if qLinks.MaxRows == nil || *qLinks.MaxRows != 200 || len(qLinks.Sources) != 3 || len(qLinks.Params) != 2 {
		t.Fatalf("unexpected demo_support_links config: %+v", qLinks)
	}

	raw, err := FormatRegistryJSON(cfg)
	if err != nil {
		t.Fatalf("FormatRegistryJSON: %v", err)
	}
	var entries []RegistryEntry
	if err := json.Unmarshal(raw, &entries); err != nil {
		t.Fatalf("unmarshal registry json: %v", err)
	}
	want := []RegistryEntry{
		{ID: "support-swarm", Project: "demo-proj", Instance: "demo-inst", Database: "support-swarm"},
		{ID: "brownfield-db", Project: "demo-proj", Instance: "demo-inst", Database: "brownfield-db"},
	}
	if !reflect.DeepEqual(entries, want) {
		t.Fatalf("registry entries = %+v, want %+v", entries, want)
	}
}

func TestI6_I12_DiffMetadata_AddChangeRemovePruneAndJSONCanonicalization(t *testing.T) {
	desired := NewMetadataState()
	desired.TrackedTables["Accounts"] = TrackedTableRow{TableName: "Accounts", TrackingMode: store.TrackingModeInline}
	desired.TablePolicies["Accounts"] = TablePolicyRow{
		TableName:    "Accounts",
		Policy:       PolicyDeltaReconcile,
		DeltaColumns: []string{"Balance"},
	}
	desired.TablePolicies["Ledger"] = TablePolicyRow{
		TableName:      "Ledger",
		Policy:         PolicyAppendReversal,
		ReversalConfig: `{"mode":"ROW","negate_columns":["Delta"]}`,
	}
	desired.GuardRules["g1"] = GuardRuleRow{
		RuleName: "g1", Query: "SELECT StepId FROM retcon.AgentSteps", IntervalSeconds: 60, Mode: GuardModeContain, Enabled: true,
	}
	desired.NamedQueries["q_new"] = NamedQueryRow{
		QueryName: "q_new", Description: "New query", Statement: "SELECT Id, RetconStepId FROM Accounts",
		ParamsJSON: `[]`, SourcesJSON: `[{"key":["Id"],"step":"RetconStepId","table":"Accounts"}]`,
		MaxRows: 200, Enabled: true,
	}
	desired.NamedQueries["q_same"] = NamedQueryRow{
		QueryName: "q_same", Description: "Unchanged", Statement: "SELECT Id, RetconStepId FROM Accounts WHERE Id = @id",
		ParamsJSON:  `[{"name":"id","required":true,"type":"STRING"}]`,
		SourcesJSON: `[{"key":["Id"],"step":"RetconStepId","table":"Accounts"}]`,
		MaxRows:     100, Enabled: true,
	}
	desired.NamedQueries["q_mod"] = NamedQueryRow{
		QueryName: "q_mod", Description: "Updated", Statement: "SELECT Id FROM Ledger",
		ParamsJSON: `[]`, SourcesJSON: `[{"key":["Id"],"step":null,"table":"Ledger"}]`,
		MaxRows: 50, Enabled: false,
	}

	// Current state has:
	// - Ledger with differently-ordered JSON keys/spaces (must produce ZERO diff!)
	// - extra unmanaged rows in every table (must be untouched when prune=false, removed when prune=true!)
	current := NewMetadataState()
	current.TrackedTables["Accounts"] = TrackedTableRow{TableName: "Accounts", TrackingMode: store.TrackingModeInline}
	current.TrackedTables["ExtraTable"] = TrackedTableRow{TableName: "ExtraTable", TrackingMode: store.TrackingModeSidecar}
	current.TablePolicies["Ledger"] = TablePolicyRow{
		TableName:      "Ledger",
		Policy:         PolicyAppendReversal,
		ReversalConfig: `{ "negate_columns" : ["Delta"], "mode" : "ROW" }`,
	}
	current.TablePolicies["ExtraTable"] = TablePolicyRow{TableName: "ExtraTable", Policy: PolicyReviewAlways}
	current.GuardRules["g1"] = GuardRuleRow{
		RuleName: "g1", Query: "SELECT StepId FROM retcon.AgentSteps", IntervalSeconds: 120, Mode: GuardModeContain, Enabled: true,
	}
	current.GuardRules["old-guard"] = GuardRuleRow{
		RuleName: "old-guard", Query: "SELECT 1", IntervalSeconds: 60, Mode: GuardModePreview, Enabled: true,
	}
	current.NamedQueries["q_same"] = NamedQueryRow{
		QueryName: "q_same", Description: "Unchanged", Statement: "SELECT Id, RetconStepId FROM Accounts WHERE Id = @id",
		ParamsJSON:  `[{"type": "STRING", "name": "id", "required": true}]`,
		SourcesJSON: `[{"table": "Accounts", "step": "RetconStepId", "key": ["Id"]}]`,
		MaxRows:     100, Enabled: true,
	}
	current.NamedQueries["q_mod"] = NamedQueryRow{
		QueryName: "q_mod", Description: "Old", Statement: "SELECT Id FROM Ledger",
		ParamsJSON: `[]`, SourcesJSON: `[{"key":["Id"],"step":null,"table":"Ledger"}]`,
		MaxRows: 200, Enabled: true,
	}
	current.NamedQueries["old_query"] = NamedQueryRow{
		QueryName: "old_query", Statement: "SELECT 1",
		ParamsJSON: `[]`, SourcesJSON: `[{"key":["Id"],"step":null,"table":"Ledger"}]`,
		MaxRows: 200, Enabled: true,
	}

	// 1. Without --prune: unmanaged rows are left alone (I6).
	diffNoPrune := DiffMetadata(current, desired, false)
	if len(diffNoPrune.TrackedDeletes) != 0 || len(diffNoPrune.PolicyDeletes) != 0 ||
		len(diffNoPrune.GuardDeletes) != 0 || len(diffNoPrune.QueryDeletes) != 0 {
		t.Fatalf("prune=false must not delete unmanaged rows: %+v", diffNoPrune)
	}
	// Ledger JSON was semantically equal -> only Accounts should be in PolicyUpserts.
	if len(diffNoPrune.PolicyUpserts) != 1 || diffNoPrune.PolicyUpserts[0].TableName != "Accounts" {
		t.Fatalf("expected only Accounts policy upsert (Ledger JSON should match), got %+v", diffNoPrune.PolicyUpserts)
	}
	// g1 existed with different interval -> GuardUpdates (not GuardInserts, so LastRunAt is preserved).
	if len(diffNoPrune.GuardInserts) != 0 || len(diffNoPrune.GuardUpdates) != 1 || diffNoPrune.GuardUpdates[0].RuleName != "g1" {
		t.Fatalf("expected g1 in GuardUpdates, got inserts=%+v updates=%+v", diffNoPrune.GuardInserts, diffNoPrune.GuardUpdates)
	}
	// q_same JSON was semantically equal -> only q_new inserted and q_mod updated.
	if len(diffNoPrune.QueryInserts) != 1 || diffNoPrune.QueryInserts[0].QueryName != "q_new" ||
		len(diffNoPrune.QueryUpdates) != 1 || diffNoPrune.QueryUpdates[0].QueryName != "q_mod" {
		t.Fatalf("unexpected query diff: inserts=%+v updates=%+v", diffNoPrune.QueryInserts, diffNoPrune.QueryUpdates)
	}

	// 2. With --prune: unmanaged rows are marked removed.
	diffPrune := DiffMetadata(current, desired, true)
	if !reflect.DeepEqual(diffPrune.TrackedDeletes, []string{"ExtraTable"}) ||
		!reflect.DeepEqual(diffPrune.PolicyDeletes, []string{"ExtraTable"}) ||
		!reflect.DeepEqual(diffPrune.GuardDeletes, []string{"old-guard"}) ||
		!reflect.DeepEqual(diffPrune.QueryDeletes, []string{"old_query"}) {
		t.Fatalf("prune=true expected deletes across all 4 tables: %+v", diffPrune)
	}

	// 3. Matching state produces an empty diff (I12 idempotency).
	emptyDiff := DiffMetadata(desired, desired, true)
	if !emptyDiff.IsEmpty() {
		t.Fatalf("identical state should produce empty diff, got %+v", emptyDiff.Changes)
	}
}

func TestI6_I12_BuildApplyPlan_MixedInlineSidecarCleanViewAndIdempotency(t *testing.T) {
	yamlSrc := `
apiVersion: retcon.dev/v1
databases:
  - id: brownfield-db
    project: proj
    instance: inst
    database: brownfield-db
    tables:
      - {name: Accounts, tracking: inline, policy: DELTA_RECONCILE, delta_columns: [Balance], clean_view: true}
      - name: ledger.LedgerEntries
        tracking: sidecar
        policy: APPEND_REVERSAL
        reversal: {mode: ROW, negate_columns: [Delta], key_columns: {EntryId: GENERATE_UUID}}
`
	cfg, err := Parse([]byte(yamlSrc), mapEnv(nil))
	if err != nil {
		t.Fatalf("Parse: %v", err)
	}
	db := &cfg.Databases[0]

	// Unattached brownfield database report.
	report := &attach.InspectReport{
		Project:          "proj",
		Instance:         "inst",
		Database:         "brownfield-db",
		Edition:          attach.EditionEnterprise,
		QueuesSupported:  true,
		GraphSupported:   true,
		Dialect:          attach.DialectGoogleSQL,
		VersionRetention: "1h",
		Tables: []attach.TableReport{
			{
				Name:         "Accounts",
				RawName:      "Accounts",
				PrimaryKeys:  []attach.PKColumnInfo{{Name: "AccountId", SpannerType: "UUID", BaseType: "UUID", Supported: true}},
				TrackingMode: attach.TrackingModeNone,
			},
			{
				Name:         "ledger.LedgerEntries",
				Schema:       "ledger",
				RawName:      "LedgerEntries",
				PrimaryKeys:  []attach.PKColumnInfo{{Name: "EntryId", SpannerType: "UUID", BaseType: "UUID", Supported: true}},
				TrackingMode: attach.TrackingModeNone,
			},
		},
		Retcon: attach.RetconStatus{},
	}

	initSnap := &DatabaseSnapshot{
		Metadata: NewMetadataState(),
		Views:    map[string]string{},
		TableColumns: map[string][]string{
			"Accounts":             {"AccountId", "HolderName", "Balance"},
			"ledger.LedgerEntries": {"EntryId", "Delta"},
		},
	}
	plan, err := BuildApplyPlan(report, initSnap, db, false)
	if err != nil {
		t.Fatalf("BuildApplyPlan: %v", err)
	}
	if plan.IsNoop() {
		t.Fatal("expected non-empty plan for unattached DB")
	}
	if len(plan.DDLBatches) != 2 {
		t.Fatalf("expected 2 DDL batches (base + clean view), got %d", len(plan.DDLBatches))
	}

	// Verify Accounts gets HIDDEN tracking columns, ledger.LedgerEntries does NOT (SIDECAR),
	// zero CHANGE STREAM statements are emitted, and Accounts_Clean view is planned.
	joined := strings.Join(plan.DDL, "\n")
	if !strings.Contains(joined, "ALTER TABLE `Accounts` ADD COLUMN RetconStepId STRING(36) HIDDEN") {
		t.Errorf("missing inline column DDL for Accounts:\n%s", joined)
	}
	if strings.Contains(joined, "ALTER TABLE `ledger`.`LedgerEntries` ADD COLUMN") {
		t.Errorf("SIDECAR table must not receive ALTER TABLE ADD COLUMN:\n%s", joined)
	}
	if strings.Contains(joined, "CHANGE STREAM") {
		t.Errorf("BuildApplyPlan must not emit CHANGE STREAM DDL, got:\n%s", joined)
	}
	if !strings.Contains(joined, "CREATE OR REPLACE VIEW `Accounts_Clean` SQL SECURITY INVOKER AS SELECT t.`AccountId`, t.`HolderName`, t.`Balance` FROM `Accounts`") {
		t.Errorf("missing Accounts_Clean view DDL:\n%s", joined)
	}

	// Simulate post-apply state: second dry-run must be a complete no-op (I12).
	_, viewBody, _, err := buildCleanViewSQL(report.Tables[0], initSnap.TableColumns["Accounts"])
	if err != nil {
		t.Fatalf("buildCleanViewSQL: %v", err)
	}
	afterReport := &attach.InspectReport{
		Project:          "proj",
		Instance:         "inst",
		Database:         "brownfield-db",
		Edition:          attach.EditionEnterprise,
		QueuesSupported:  true,
		GraphSupported:   true,
		Dialect:          attach.DialectGoogleSQL,
		VersionRetention: "7d",
		Tables: []attach.TableReport{
			{
				Name:            "Accounts",
				RawName:         "Accounts",
				PrimaryKeys:     report.Tables[0].PrimaryKeys,
				TrackingMode:    store.TrackingModeInline,
				InTrackedTables: true,
				HasStepIDCol:    true,
				HasCommitTsCol:  true,
				ColumnsHidden:   true,
			},
			{
				Name:            "ledger.LedgerEntries",
				Schema:          "ledger",
				RawName:         "LedgerEntries",
				PrimaryKeys:     report.Tables[1].PrimaryKeys,
				TrackingMode:    store.TrackingModeSidecar,
				InTrackedTables: true,
			},
		},
		Retcon: attach.RetconStatus{
			SchemaExists: true,
			ExistingTables: []string{
				store.TableAgentSteps, store.TableAlerts,
				store.TableGuardRules, store.TableGuardTriggers,
				store.TableHandoffs, store.TableIncidents, store.TableNamedQueries, store.TablePendingTurns,
				store.TableQuarantinedRows, store.TableReviewItems, store.TableRowHeads,
				store.TableRowWrites, store.TableStepInputs, store.TableStepScopes,
				store.TableTablePolicies, store.TableTrackedTables,
			},
			ExistingIndexes: []string{
				store.IndexAgentStepsByConversation, store.IndexAgentStepsByIncident,
				store.IndexHandoffsByConsumer, store.IndexHandoffsByReplayOf,
				store.IndexHandoffsByStep, store.IndexIncidentsByStep,
				store.IndexQuarantinedRowsByIncident, store.IndexRowWritesByRow,
				store.IndexStepInputsByRow, store.IndexStepInputsByStep,
			},
			ExistingQueues: []string{store.QueueHandoff},
			GraphExists:    true,
		},
	}
	desiredMeta, err := DesiredMetadata(db)
	if err != nil {
		t.Fatalf("DesiredMetadata: %v", err)
	}
	afterSnap := &DatabaseSnapshot{
		Metadata:     desiredMeta,
		Views:        map[string]string{"Accounts_Clean": viewBody},
		TableColumns: initSnap.TableColumns,
	}
	secondPlan, err := BuildApplyPlan(afterReport, afterSnap, db, false)
	if err != nil {
		t.Fatalf("second BuildApplyPlan: %v", err)
	}
	if !secondPlan.IsNoop() {
		t.Fatalf("expected second dry-run to be no-op, got:\n%s", FormatApplyPlan(secondPlan))
	}
	if out := FormatApplyPlan(secondPlan); !strings.Contains(out, "no changes required") {
		t.Fatalf("expected 'no changes required' in output, got %q", out)
	}
}

func TestBuildApplyPlan_RefusesLegacyActionObjects(t *testing.T) {
	yamlSrc := `
apiVersion: retcon.dev/v1
databases:
  - id: legacy-db
    project: proj
    instance: inst
    database: legacy-db
    tables:
      - {name: Accounts, tracking: inline}
`
	cfg, err := Parse([]byte(yamlSrc), mapEnv(nil))
	if err != nil {
		t.Fatalf("Parse: %v", err)
	}
	report := &attach.InspectReport{
		Project:  "proj",
		Instance: "inst",
		Database: "legacy-db",
		Dialect:  attach.DialectGoogleSQL,
		Retcon: attach.RetconStatus{
			SchemaExists: true,
			LegacyActionObjects: &attach.LegacyActionObjects{
				Tables: []string{"retcon.Actions", "retcon.EscrowPolicies"},
				Queues: []string{"retcon_ActionQueue"},
			},
		},
	}
	if _, err := BuildApplyPlan(report, nil, &cfg.Databases[0], false); err == nil {
		t.Fatal("expected BuildApplyPlan to refuse database with legacy action objects")
	} else if !strings.Contains(err.Error(), "database contains legacy external-action objects") ||
		!strings.Contains(err.Error(), "retcon retire-actions") ||
		!strings.Contains(err.Error(), `infra/README.md, "Removing external actions (M11 cutover runbook)"`) {
		t.Fatalf("unexpected refusal error: %v", err)
	}
}

func TestParseAndMutations_NamedQueriesAllScalarTypesAndEmptyParams(t *testing.T) {
	yamlSrc := `
apiVersion: retcon.dev/v1
databases:
  - id: db
    project: p
    instance: i
    database: db1
    tables:
      - {name: Items, tracking: sidecar}
    queries:
      - name: all_scalars
        sql: "SELECT Id FROM Items WHERE Id = @s"
        params:
          - {name: s, type: string}
          - {name: i, type: int64}
          - {name: b, type: bool}
          - {name: f64, type: float64}
          - {name: f32, type: float32}
          - {name: by, type: bytes}
          - {name: d, type: date}
          - {name: ts, type: timestamp}
          - {name: j, type: json}
          - {name: n, type: numeric}
          - {name: u, type: uuid}
        sources:
          - {table: Items, key: [Id], step: "   "}
        max_rows: 1
      - name: no_params
        sql: "SELECT Id FROM Items"
        sources:
          - {table: Items, key: [Id]}
        max_rows: 1000
`
	cfg, err := Parse([]byte(yamlSrc), mapEnv(nil))
	if err != nil {
		t.Fatalf("Parse all scalar types: %v", err)
	}
	if cfg.Databases[0].Queries[0].Sources[0].Step != nil {
		t.Fatalf("expected blank sidecar step to normalize to nil, got %v", *cfg.Databases[0].Queries[0].Sources[0].Step)
	}
	desired, err := DesiredMetadata(&cfg.Databases[0])
	if err != nil {
		t.Fatalf("DesiredMetadata: %v", err)
	}
	noParams := desired.NamedQueries["no_params"]
	if noParams.ParamsJSON != "[]" {
		t.Fatalf("empty params JSON = %q, want []", noParams.ParamsJSON)
	}
	if noParams.SourcesJSON != `[{"key":["Id"],"step":null,"table":"Items"}]` {
		t.Fatalf("sources JSON = %q", noParams.SourcesJSON)
	}
	diff := DiffMetadata(NewMetadataState(), desired, false)
	muts, err := buildMetadataMutations(diff)
	if err != nil {
		t.Fatalf("buildMetadataMutations: %v", err)
	}
	if len(muts) == 0 {
		t.Fatal("expected non-empty mutations")
	}
	vals, err := namedQueryMutationMap(noParams)
	if err != nil {
		t.Fatalf("namedQueryMutationMap: %v", err)
	}
	if desc, ok := vals["Description"]; !ok || desc == nil {
		t.Fatalf("missing Description in mutation map: %+v", vals)
	}
}
