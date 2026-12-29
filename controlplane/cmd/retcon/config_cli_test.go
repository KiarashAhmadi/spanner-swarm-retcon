package main

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"reflect"
	"regexp"
	"strings"
	"testing"

	"github.com/KiarashAhmadi/spanner-swarm-retcon/controlplane/internal/attach"
	"github.com/KiarashAhmadi/spanner-swarm-retcon/controlplane/internal/config"
	"github.com/KiarashAhmadi/spanner-swarm-retcon/controlplane/internal/store"
)

func TestParseApplyAndRegistryArgs(t *testing.T) {
	// apply defaults to --dry-run and --json=false, supports -f and --file, --database, --prune, --json.
	a, err := parseApplyArgs([]string{"-f", "retcon.yaml", "--database=brownfield-db", "--prune"})
	if err != nil {
		t.Fatalf("parseApplyArgs: %v", err)
	}
	if a.file != "retcon.yaml" || a.databaseID != "brownfield-db" || !a.dryRun || a.apply || !a.prune || a.jsonOutput {
		t.Fatalf("unexpected applyArgs: %+v", a)
	}

	a, err = parseApplyArgs([]string{"--file", "retcon.yaml", "--apply", "--json"})
	if err != nil {
		t.Fatalf("parseApplyArgs --apply --json: %v", err)
	}
	if a.dryRun || !a.apply || !a.jsonOutput {
		t.Fatalf("expected apply=true dryRun=false jsonOutput=true, got %+v", a)
	}

	for _, bad := range [][]string{
		nil,
		{"--dry-run"},
		{"--json"},
		{"-f", "retcon.yaml", "--dry-run=true", "--apply=true"},
		{"-f", "retcon.yaml", "--dry-run=true", "--apply=true", "--json"},
		{"-f", "retcon.yaml", "extra-pos"},
	} {
		if _, err := parseApplyArgs(bad); err == nil {
			t.Errorf("parseApplyArgs(%v) succeeded, want error", bad)
		}
	}

	// registry args.
	r, err := parseRegistryArgs([]string{"-f", "retcon.yaml"})
	if err != nil || r.file != "retcon.yaml" {
		t.Fatalf("parseRegistryArgs: r=%+v err=%v", r, err)
	}
	for _, bad := range [][]string{nil, {"--unknown"}, {"-f", "retcon.yaml", "extra"}} {
		if _, err := parseRegistryArgs(bad); err == nil {
			t.Errorf("parseRegistryArgs(%v) succeeded, want error", bad)
		}
	}
}

func TestRunRegistry_OutputsJSONAndHandlesErrors(t *testing.T) {
	dir := t.TempDir()
	manifest := filepath.Join(dir, "retcon.yaml")
	content := `apiVersion: retcon.dev/v1
databases:
  - id: primary
    project: ${P}
    instance: ${I}
    database: db-one
    service_account: sa-one@example.iam.gserviceaccount.com
  - id: secondary
    project: ${P}
    instance: ${I}
    database: db-two
`
	if err := os.WriteFile(manifest, []byte(content), 0o600); err != nil {
		t.Fatalf("WriteFile: %v", err)
	}

	env := envMap(map[string]string{"P": "proj-x", "I": "inst-y"})
	var stdout, stderr bytes.Buffer
	code := run([]string{"registry", "-f", manifest}, env, &stdout, &stderr)
	if code != 0 {
		t.Fatalf("retcon registry exit=%d stderr=%q", code, stderr.String())
	}

	var entries []config.RegistryEntry
	if err := json.Unmarshal(stdout.Bytes(), &entries); err != nil {
		t.Fatalf("json.Unmarshal stdout: %v (raw=%q)", err, stdout.String())
	}
	want := []config.RegistryEntry{
		{ID: "primary", Project: "proj-x", Instance: "inst-y", Database: "db-one", ServiceAccount: "sa-one@example.iam.gserviceaccount.com"},
		{ID: "secondary", Project: "proj-x", Instance: "inst-y", Database: "db-two"},
	}
	if !reflect.DeepEqual(entries, want) {
		t.Fatalf("registry = %+v, want %+v", entries, want)
	}

	// Unknown database id in apply returns exit 2 before touching Spanner.
	stdout.Reset()
	stderr.Reset()
	if code := run([]string{"apply", "-f", manifest, "--database=nonexistent"}, env, &stdout, &stderr); code != 2 {
		t.Fatalf("retcon apply unknown db exit=%d, want 2 (stderr=%q)", code, stderr.String())
	}

	// Missing env var returns exit 1 with clear error.
	stdout.Reset()
	stderr.Reset()
	if code := run([]string{"registry", "-f", manifest}, envMap(nil), &stdout, &stderr); code != 1 || !strings.Contains(stderr.String(), "unresolved environment variable") {
		t.Fatalf("retcon registry missing env exit=%d stderr=%q", code, stderr.String())
	}
}

func TestI12_RetconApplyJSONAndDefaultText(t *testing.T) {
	dir := t.TempDir()
	manifest := filepath.Join(dir, "retcon.yaml")
	content := `apiVersion: retcon.dev/v1
databases:
  - id: primary
    project: proj-x
    instance: inst-y
    database: db-one
`
	if err := os.WriteFile(manifest, []byte(content), 0o600); err != nil {
		t.Fatalf("WriteFile: %v", err)
	}

	multiManifest := filepath.Join(dir, "retcon-multi.yaml")
	multiContent := `apiVersion: retcon.dev/v1
databases:
  - id: db-b
    project: proj-x
    instance: inst-y
    database: two
  - id: db-a
    project: proj-x
    instance: inst-y
    database: one
`
	if err := os.WriteFile(multiManifest, []byte(multiContent), 0o600); err != nil {
		t.Fatalf("WriteFile multi: %v", err)
	}

	hex16 := regexp.MustCompile(`^[0-9a-f]{16}$`)
	baseReport := func() *attach.InspectReport {
		return &attach.InspectReport{
			Project:  "proj-x",
			Instance: "inst-y",
			Database: "db-one",
			Tables: []attach.TableReport{
				{
					Name: "Customers",
					PrimaryKeys: []attach.PKColumnInfo{
						{Name: "CustomerId", SpannerType: "STRING(64)", BaseType: "STRING", Supported: true},
					},
				},
			},
		}
	}

	firstPlan := func() *config.ApplyPlan {
		return &config.ApplyPlan{
			DatabaseID: "primary",
			Project:    "proj-x",
			Instance:   "inst-y",
			Database:   "db-one",
			DDL:        []string{"CREATE SCHEMA retcon"},
			Metadata: &config.MetadataDiff{
				TrackedUpserts: []config.TrackedTableRow{{TableName: "Customers", TrackingMode: "INLINE"}},
				PolicyUpserts:  []config.TablePolicyRow{{TableName: "Customers", Policy: "MVCC_RESTORE"}},
				QueryInserts: []config.NamedQueryRow{{
					QueryName:   "customer_by_id",
					Description: "Fetch customer",
					Statement:   "SELECT CustomerId, RetconStepId FROM Customers WHERE CustomerId = @id",
					ParamsJSON:  "",
					SourcesJSON: `[{"key":["CustomerId"],"step":"RetconStepId","table":"Customers"}]`,
					MaxRows:     100,
					Enabled:     true,
				}},
				Changes: []config.RowChange{
					{Table: store.TableTrackedTables, Key: "Customers", Op: config.DiffAdd},
					{Table: store.TableTablePolicies, Key: "Customers", Op: config.DiffAdd},
					{Table: store.TableNamedQueries, Key: "customer_by_id", Op: config.DiffAdd},
				},
			},
		}
	}

	postSnap := func() *config.DatabaseSnapshot {
		st := config.NewMetadataState()
		st.TrackedTables["Customers"] = config.TrackedTableRow{TableName: "Customers", TrackingMode: "INLINE"}
		st.TablePolicies["Customers"] = config.TablePolicyRow{TableName: "Customers", Policy: "MVCC_RESTORE", DeltaColumns: []string{}}
		st.NamedQueries["customer_by_id"] = config.NamedQueryRow{
			QueryName:   "customer_by_id",
			Description: "Fetch customer",
			Statement:   "SELECT CustomerId, RetconStepId FROM Customers WHERE CustomerId = @id",
			ParamsJSON:  "[]",
			SourcesJSON: `[{"key":["CustomerId"],"step":"RetconStepId","table":"Customers"}]`,
			MaxRows:     100,
			Enabled:     true,
		}
		return &config.DatabaseSnapshot{
			Metadata:     st,
			TableColumns: map[string][]string{"Customers": {"CustomerId", "Name"}},
		}
	}

	noopPlan := func() *config.ApplyPlan {
		return &config.ApplyPlan{
			DatabaseID: "primary",
			Project:    "proj-x",
			Instance:   "inst-y",
			Database:   "db-one",
			Metadata:   &config.MetadataDiff{},
		}
	}

	runJSON := func(args []string, ops applyOps) (int, applyJSONOutput, string, string) {
		t.Helper()
		var stdout, stderr bytes.Buffer
		code := runApplyWithOps(args, envMap(nil), &stdout, &stderr, ops)
		var out applyJSONOutput
		if code == 0 {
			if err := json.Unmarshal(stdout.Bytes(), &out); err != nil {
				t.Fatalf("json.Unmarshal stdout: %v (raw=%q)", err, stdout.String())
			}
		}
		return code, out, stdout.String(), stderr.String()
	}

	// 1. Default text output is unchanged for dry-run, apply changed, and apply noop.
	applyCalls := 0
	textOps := applyOps{
		inspect: func(context.Context, string, string, string) (*attach.InspectReport, error) { return baseReport(), nil },
		readState: func(context.Context, *config.DatabaseConfig, *attach.InspectReport) (*config.DatabaseSnapshot, error) {
			return &config.DatabaseSnapshot{
				Metadata:     config.NewMetadataState(),
				TableColumns: map[string][]string{"Customers": {"CustomerId", "Name"}},
			}, nil
		},
		buildPlan: func(*attach.InspectReport, *config.DatabaseSnapshot, *config.DatabaseConfig, bool) (*config.ApplyPlan, error) {
			return firstPlan(), nil
		},
		applyPlan: func(context.Context, *config.ApplyPlan) error {
			applyCalls++
			return nil
		},
	}

	var stdout, stderr bytes.Buffer
	if code := runApplyWithOps([]string{"-f", manifest, "--dry-run"}, envMap(nil), &stdout, &stderr, textOps); code != 0 {
		t.Fatalf("default dry-run exit=%d stderr=%q", code, stderr.String())
	}
	if applyCalls != 0 {
		t.Fatalf("I12 violation: default --dry-run invoked applyPlan %d time(s)", applyCalls)
	}
	if want := config.FormatApplyPlan(firstPlan()); stdout.String() != want {
		t.Fatalf("default dry-run stdout changed:\ngot:  %q\nwant: %q", stdout.String(), want)
	}

	stdout.Reset()
	stderr.Reset()
	if code := runApplyWithOps([]string{"-f", manifest, "--apply"}, envMap(nil), &stdout, &stderr, textOps); code != 0 {
		t.Fatalf("default apply exit=%d stderr=%q", code, stderr.String())
	}
	if applyCalls != 1 {
		t.Fatalf("expected 1 applyPlan call, got %d", applyCalls)
	}
	if want := "Applied primary (1 DDL statement(s), 3 metadata change(s)).\n"; stdout.String() != want {
		t.Fatalf("default apply stdout = %q, want %q", stdout.String(), want)
	}

	noopOps := textOps
	noopOps.readState = func(context.Context, *config.DatabaseConfig, *attach.InspectReport) (*config.DatabaseSnapshot, error) {
		return postSnap(), nil
	}
	noopOps.buildPlan = func(*attach.InspectReport, *config.DatabaseSnapshot, *config.DatabaseConfig, bool) (*config.ApplyPlan, error) {
		return noopPlan(), nil
	}
	stdout.Reset()
	stderr.Reset()
	if code := runApplyWithOps([]string{"-f", manifest, "--apply"}, envMap(nil), &stdout, &stderr, noopOps); code != 0 {
		t.Fatalf("default apply noop exit=%d stderr=%q", code, stderr.String())
	}
	if applyCalls != 1 {
		t.Fatalf("apply noop must not call applyPlan, got %d", applyCalls)
	}
	if want := "Database primary: no changes required.\n"; stdout.String() != want {
		t.Fatalf("default apply noop stdout = %q, want %q", stdout.String(), want)
	}

	// 2. --dry-run --json never calls applyPlan (I12) and reports planned digest + counts.
	applyCalls = 0
	code, dryOut, rawDry, errDry := runJSON([]string{"-f", manifest, "--dry-run", "--json"}, textOps)
	if code != 0 || errDry != "" {
		t.Fatalf("dry-run --json exit=%d stderr=%q", code, errDry)
	}
	if applyCalls != 0 {
		t.Fatalf("I12 violation: --dry-run --json invoked applyPlan %d time(s)", applyCalls)
	}
	if dryOut.Mode != "dry-run" || !dryOut.Changed || dryOut.Applied || !dryOut.MCPCatalogChanged ||
		dryOut.DDLCount != 1 || dryOut.MetadataChangeCount != 3 || !hex16.MatchString(dryOut.MCPCatalogDigest) {
		t.Fatalf("unexpected dry-run --json output: %+v", dryOut)
	}
	if !strings.Contains(rawDry, `"warnings": []`) {
		t.Fatalf("expected non-null empty warnings array in JSON:\n%s", rawDry)
	}
	if len(dryOut.Databases) != 1 || dryOut.Databases[0].Applied || dryOut.Databases[0].MCPCatalogDigest != dryOut.MCPCatalogDigest {
		t.Fatalf("unexpected databases entry: %+v", dryOut.Databases)
	}

	// 3. --apply --json on first apply matches subsequent no-op digest (including empty vs [] normalization).
	code, firstOut, _, errFirst := runJSON([]string{"-f", manifest, "--apply", "--json"}, textOps)
	if code != 0 || errFirst != "" || applyCalls != 1 {
		t.Fatalf("first apply --json exit=%d calls=%d stderr=%q", code, applyCalls, errFirst)
	}
	if firstOut.Mode != "apply" || !firstOut.Changed || !firstOut.Applied || !firstOut.MCPCatalogChanged {
		t.Fatalf("unexpected first apply --json: %+v", firstOut)
	}
	if firstOut.MCPCatalogDigest != dryOut.MCPCatalogDigest {
		t.Fatalf("digest mismatch between dry-run (%s) and apply (%s)", dryOut.MCPCatalogDigest, firstOut.MCPCatalogDigest)
	}

	code, noopOut, _, errNoop := runJSON([]string{"-f", manifest, "--apply", "--json"}, noopOps)
	if code != 0 || errNoop != "" || applyCalls != 1 {
		t.Fatalf("noop apply --json exit=%d calls=%d stderr=%q", code, applyCalls, errNoop)
	}
	if noopOut.Mode != "apply" || noopOut.Changed || noopOut.Applied || noopOut.MCPCatalogChanged ||
		noopOut.DDLCount != 0 || noopOut.MetadataChangeCount != 0 {
		t.Fatalf("unexpected noop apply --json: %+v", noopOut)
	}
	if noopOut.MCPCatalogDigest != firstOut.MCPCatalogDigest {
		t.Fatalf("digest mismatch between first apply (%s) and subsequent noop (%s)", firstOut.MCPCatalogDigest, noopOut.MCPCatalogDigest)
	}

	// 4. GuardRules-only change sets changed=true, applied=true, mcp_catalog_changed=false, same digest.
	guardOps := noopOps
	guardOps.buildPlan = func(*attach.InspectReport, *config.DatabaseSnapshot, *config.DatabaseConfig, bool) (*config.ApplyPlan, error) {
		return &config.ApplyPlan{
			DatabaseID: "primary",
			Database:   "db-one",
			Metadata: &config.MetadataDiff{
				GuardUpdates: []config.GuardRuleRow{{RuleName: "refund-velocity", IntervalSeconds: 120, Mode: "preview", Enabled: true}},
				Changes:      []config.RowChange{{Table: store.TableGuardRules, Key: "refund-velocity", Op: config.DiffChange}},
			},
		}, nil
	}
	code, guardOut, _, _ := runJSON([]string{"-f", manifest, "--apply", "--json"}, guardOps)
	if code != 0 || !guardOut.Changed || !guardOut.Applied || guardOut.MCPCatalogChanged || guardOut.MetadataChangeCount != 1 {
		t.Fatalf("unexpected guard-only --json: %+v", guardOut)
	}
	if guardOut.MCPCatalogDigest != firstOut.MCPCatalogDigest {
		t.Fatalf("guard-only change altered mcp_catalog_digest: %s != %s", guardOut.MCPCatalogDigest, firstOut.MCPCatalogDigest)
	}

	// 5. DDL-only change sets mcp_catalog_changed=true.
	ddlOps := noopOps
	ddlOps.buildPlan = func(*attach.InspectReport, *config.DatabaseSnapshot, *config.DatabaseConfig, bool) (*config.ApplyPlan, error) {
		return &config.ApplyPlan{
			DatabaseID: "primary",
			Database:   "db-one",
			DDL:        []string{"CREATE OR REPLACE VIEW `Customers_Clean` AS SELECT CustomerId FROM Customers"},
			Metadata:   &config.MetadataDiff{},
		}, nil
	}
	code, ddlOut, _, _ := runJSON([]string{"-f", manifest, "--apply", "--json"}, ddlOps)
	if code != 0 || !ddlOut.Changed || !ddlOut.Applied || !ddlOut.MCPCatalogChanged || ddlOut.DDLCount != 1 {
		t.Fatalf("unexpected ddl-only --json: %+v", ddlOut)
	}

	// 6. NamedQueries update changes digest; tracking columns do not; real column and PK changes do.
	queryOps := noopOps
	queryOps.buildPlan = func(*attach.InspectReport, *config.DatabaseSnapshot, *config.DatabaseConfig, bool) (*config.ApplyPlan, error) {
		updated := postSnap().Metadata.NamedQueries["customer_by_id"]
		updated.MaxRows = 250
		return &config.ApplyPlan{
			DatabaseID: "primary",
			Database:   "db-one",
			Metadata: &config.MetadataDiff{
				QueryUpdates: []config.NamedQueryRow{updated},
				Changes:      []config.RowChange{{Table: store.TableNamedQueries, Key: "customer_by_id", Op: config.DiffChange}},
			},
		}, nil
	}
	code, queryOut, _, _ := runJSON([]string{"-f", manifest, "--apply", "--json"}, queryOps)
	if code != 0 || !queryOut.MCPCatalogChanged || queryOut.MCPCatalogDigest == firstOut.MCPCatalogDigest {
		t.Fatalf("expected named query update to change mcp_catalog_digest: %+v", queryOut)
	}

	trackColOps := noopOps
	trackColOps.readState = func(context.Context, *config.DatabaseConfig, *attach.InspectReport) (*config.DatabaseSnapshot, error) {
		s := postSnap()
		s.TableColumns["Customers"] = []string{"CustomerId", "Name", store.ColRetconStepID, store.ColRetconCommitTs}
		return s, nil
	}
	_, trackColOut, _, _ := runJSON([]string{"-f", manifest, "--apply", "--json"}, trackColOps)
	if trackColOut.MCPCatalogDigest != firstOut.MCPCatalogDigest {
		t.Fatalf("tracking columns must not alter digest: %s != %s", trackColOut.MCPCatalogDigest, firstOut.MCPCatalogDigest)
	}

	addColOps := noopOps
	addColOps.readState = func(context.Context, *config.DatabaseConfig, *attach.InspectReport) (*config.DatabaseSnapshot, error) {
		s := postSnap()
		s.TableColumns["Customers"] = []string{"CustomerId", "Name", "Tier"}
		return s, nil
	}
	_, addColOut, _, _ := runJSON([]string{"-f", manifest, "--apply", "--json"}, addColOps)
	if addColOut.MCPCatalogDigest == firstOut.MCPCatalogDigest {
		t.Fatalf("new business column must alter digest")
	}

	pkOps := noopOps
	pkOps.inspect = func(context.Context, string, string, string) (*attach.InspectReport, error) {
		r := baseReport()
		r.Tables[0].PrimaryKeys[0].SpannerType = "STRING(128)"
		return r, nil
	}
	_, pkOut, _, _ := runJSON([]string{"-f", manifest, "--apply", "--json"}, pkOps)
	if pkOut.MCPCatalogDigest == firstOut.MCPCatalogDigest {
		t.Fatalf("primary key change must alter digest")
	}

	// Reordered DeltaColumns match in DiffMetadata (sorted set) and must keep the same digest.
	deltaOps := func(cols []string) applyOps {
		o := noopOps
		o.readState = func(context.Context, *config.DatabaseConfig, *attach.InspectReport) (*config.DatabaseSnapshot, error) {
			s := postSnap()
			s.Metadata.TablePolicies["Customers"] = config.TablePolicyRow{
				TableName: "Customers", Policy: "DELTA_RECONCILE", DeltaColumns: cols,
			}
			return s, nil
		}
		return o
	}
	_, deltaOutA, _, _ := runJSON([]string{"-f", manifest, "--dry-run", "--json"}, deltaOps([]string{"Balance", "Credits"}))
	_, deltaOutB, _, _ := runJSON([]string{"-f", manifest, "--dry-run", "--json"}, deltaOps([]string{"Credits", "Balance"}))
	if deltaOutA.MCPCatalogDigest != deltaOutB.MCPCatalogDigest {
		t.Fatalf("reordered DeltaColumns altered digest: %s != %s", deltaOutA.MCPCatalogDigest, deltaOutB.MCPCatalogDigest)
	}

	// 7. Unmanaged NamedQueries row is kept without --prune and removed with --prune.
	unmanagedOps := noopOps
	unmanagedOps.readState = func(context.Context, *config.DatabaseConfig, *attach.InspectReport) (*config.DatabaseSnapshot, error) {
		s := postSnap()
		s.Metadata.NamedQueries["manual_q"] = config.NamedQueryRow{
			QueryName: "manual_q", Statement: "SELECT 1", ParamsJSON: "[]", SourcesJSON: "[]", MaxRows: 10, Enabled: true,
		}
		return s, nil
	}
	_, keptOut, _, _ := runJSON([]string{"-f", manifest, "--dry-run", "--json"}, unmanagedOps)
	if keptOut.MCPCatalogDigest == firstOut.MCPCatalogDigest {
		t.Fatalf("unmanaged query must affect post-plan digest when not pruned")
	}
	unmanagedOps.buildPlan = func(*attach.InspectReport, *config.DatabaseSnapshot, *config.DatabaseConfig, bool) (*config.ApplyPlan, error) {
		return &config.ApplyPlan{
			DatabaseID: "primary",
			Database:   "db-one",
			Metadata: &config.MetadataDiff{
				QueryDeletes: []string{"manual_q"},
				Changes:      []config.RowChange{{Table: store.TableNamedQueries, Key: "manual_q", Op: config.DiffRemove}},
			},
		}, nil
	}
	_, prunedOut, _, _ := runJSON([]string{"-f", manifest, "--dry-run", "--prune", "--json"}, unmanagedOps)
	if prunedOut.MCPCatalogDigest != firstOut.MCPCatalogDigest {
		t.Fatalf("pruned digest = %s, want %s", prunedOut.MCPCatalogDigest, firstOut.MCPCatalogDigest)
	}

	// 8. Multi-database digest is deterministic across manifest ordering and error leaves stdout empty.
	multiOps := noopOps
	multiOps.buildPlan = func(_ *attach.InspectReport, _ *config.DatabaseSnapshot, db *config.DatabaseConfig, _ bool) (*config.ApplyPlan, error) {
		if db.ID == "db-a" {
			return &config.ApplyPlan{DatabaseID: db.ID, Database: db.Database, Warnings: []string{"w1"}, Metadata: &config.MetadataDiff{}}, nil
		}
		return &config.ApplyPlan{
			DatabaseID: db.ID,
			Database:   db.Database,
			Metadata: &config.MetadataDiff{
				GuardInserts: []config.GuardRuleRow{{RuleName: "g1"}},
				Changes:      []config.RowChange{{Table: store.TableGuardRules, Key: "g1", Op: config.DiffAdd}},
			},
		}, nil
	}
	code, multiOut, _, _ := runJSON([]string{"-f", multiManifest, "--dry-run", "--json"}, multiOps)
	if code != 0 || len(multiOut.Databases) != 2 || !multiOut.Changed || multiOut.MCPCatalogChanged || !hex16.MatchString(multiOut.MCPCatalogDigest) {
		t.Fatalf("unexpected multi-db --json: %+v", multiOut)
	}
	reversed := []applyDatabaseResult{multiOut.Databases[1], multiOut.Databases[0]}
	if combineMCPCatalogDigests(reversed) != multiOut.MCPCatalogDigest {
		t.Fatalf("combineMCPCatalogDigests is order-dependent")
	}

	failOps := multiOps
	failOps.applyPlan = func(_ context.Context, plan *config.ApplyPlan) error {
		return errors.New("simulated failure on " + plan.DatabaseID)
	}
	code, _, rawFail, errFail := runJSON([]string{"-f", multiManifest, "--apply", "--json"}, failOps)
	if code != 1 || rawFail != "" || !strings.Contains(errFail, "simulated failure") {
		t.Fatalf("expected exit 1 with empty stdout on error; got code=%d stdout=%q stderr=%q", code, rawFail, errFail)
	}

	// 9. Usage errors with --json return exit 2 and empty stdout.
	stdout.Reset()
	stderr.Reset()
	if code := runApplyWithOps([]string{"--json"}, envMap(nil), &stdout, &stderr, noopOps); code != 2 || stdout.Len() != 0 {
		t.Fatalf("missing -f with --json: code=%d stdout=%q stderr=%q", code, stdout.String(), stderr.String())
	}
	stdout.Reset()
	stderr.Reset()
	if code := runApplyWithOps([]string{"-f", manifest, "--database=missing", "--json"}, envMap(nil), &stdout, &stderr, noopOps); code != 2 || stdout.Len() != 0 {
		t.Fatalf("unknown db with --json: code=%d stdout=%q stderr=%q", code, stdout.String(), stderr.String())
	}
}
