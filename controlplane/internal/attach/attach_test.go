package attach

import (
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"testing"
	"time"

	"github.com/KiarashAhmadi/spanner-swarm-retcon/controlplane/internal/migrate"
	"github.com/KiarashAhmadi/spanner-swarm-retcon/controlplane/internal/store"
)

func TestParseRetentionDuration(t *testing.T) {
	valid := map[string]time.Duration{
		"15m":  15 * time.Minute,
		"1h":   time.Hour,
		"24h":  24 * time.Hour,
		"7d":   7 * 24 * time.Hour,
		" 2d ": 48 * time.Hour,
	}
	for raw, want := range valid {
		got, err := ParseRetentionDuration(raw)
		if err != nil {
			t.Errorf("ParseRetentionDuration(%q) unexpected error: %v", raw, err)
		} else if got != want {
			t.Errorf("ParseRetentionDuration(%q) = %v, want %v", raw, got, want)
		}
	}
	for _, bad := range []string{"", "0d", "-1h", "7w", "abc", "10s", "1.5d"} {
		if _, err := ParseRetentionDuration(bad); err == nil {
			t.Errorf("ParseRetentionDuration(%q) succeeded, want error", bad)
		}
	}
}

func samplePlainReport() *InspectReport {
	return &InspectReport{
		Project:          "proj-1",
		Instance:         "inst-1",
		Database:         "app-db",
		Edition:          EditionEnterprise,
		QueuesSupported:  true,
		GraphSupported:   true,
		Dialect:          DialectGoogleSQL,
		VersionRetention: "1h",
		Schemas:          []string{"", "ext"},
		Tables: []TableReport{
			{
				Name:         "PrimaryItems",
				Schema:       "",
				RawName:      "PrimaryItems",
				PrimaryKeys:  []PKColumnInfo{{Name: "ItemId", SpannerType: "STRING(64)", BaseType: "STRING", Supported: true}},
				TrackingMode: TrackingModeNone,
			},
			{
				Name:         "ext.SubItems",
				Schema:       "ext",
				RawName:      "SubItems",
				PrimaryKeys:  []PKColumnInfo{{Name: "SubId", SpannerType: "UUID", BaseType: "UUID", Supported: true}},
				TrackingMode: TrackingModeNone,
			},
			{
				Name:         "SidecarNote",
				Schema:       "",
				RawName:      "SidecarNote",
				PrimaryKeys:  []PKColumnInfo{{Name: "NoteId", SpannerType: "INT64", BaseType: "INT64", Supported: true}},
				TrackingMode: TrackingModeNone,
			},
			{
				Name:           "BadPK",
				Schema:         "",
				RawName:        "BadPK",
				PrimaryKeys:    []PKColumnInfo{{Name: "F", SpannerType: "FLOAT64", BaseType: "FLOAT64", Supported: false}},
				UnsupportedPKs: []PKColumnInfo{{Name: "F", SpannerType: "FLOAT64", BaseType: "FLOAT64", Supported: false}},
				TrackingMode:   TrackingModeNone,
			},
		},
		Retcon: RetconStatus{},
	}
}

func TestBuildAttachPlan_FreshInlineSidecarIdempotentAndValidation(t *testing.T) {
	// 1. Fresh inline attach with default HiddenColumns="auto" (emits HIDDEN) and 7d retention upgrade.
	rep := samplePlainReport()
	plan, err := BuildAttachPlan(rep, AttachOptions{
		DatabaseID: "app-db",
		Tables:     []string{"PrimaryItems", "ext.SubItems"},
	})
	if err != nil {
		t.Fatalf("BuildAttachPlan fresh: %v", err)
	}
	if plan.IsNoop() {
		t.Fatal("fresh attach plan should not be a noop")
	}
	joined := strings.Join(plan.DDL, "\n")
	for _, want := range []string{
		"ALTER DATABASE `app-db` SET OPTIONS (version_retention_period = '7d')",
		"CREATE SCHEMA retcon",
		"CREATE TABLE retcon.AgentSteps",
		"CREATE QUEUE retcon_HandoffQueue",
		"CREATE PROPERTY GRAPH retcon.RetconGraph",
		"ALTER TABLE `PrimaryItems` ADD COLUMN RetconStepId STRING(36) HIDDEN",
		"ALTER TABLE `PrimaryItems` ADD COLUMN RetconCommitTs TIMESTAMP HIDDEN OPTIONS (allow_commit_timestamp = true)",
		"ALTER TABLE `ext`.`SubItems` ADD COLUMN RetconStepId STRING(36) HIDDEN",
		"CREATE TABLE retcon.Incidents",
		"CREATE TABLE retcon.QuarantinedRows",
		"CREATE TABLE retcon.ReviewItems",
	} {
		if !strings.Contains(joined, want) {
			t.Errorf("fresh attach DDL missing %q\nfull DDL:\n%s", want, joined)
		}
	}
	for _, forbidden := range []string{
		"retcon_ActionQueue", "retcon.Actions", "retcon.EscrowPolicies",
		"CHANGE STREAM", "RetconChanges", "retcon.DriftEvents", "retcon.DriftRules", "retcon.StreamPartitions",
	} {
		if strings.Contains(joined, forbidden) {
			t.Errorf("fresh attach DDL unexpectedly contains legacy/removed object %q\nfull DDL:\n%s", forbidden, joined)
		}
	}
	wantUpserts := []TrackedTableUpsert{
		{TableName: "PrimaryItems", TrackingMode: store.TrackingModeInline},
		{TableName: "ext.SubItems", TrackingMode: store.TrackingModeInline},
	}
	if !reflect.DeepEqual(plan.Upserts, wantUpserts) {
		t.Fatalf("Upserts = %+v, want %+v", plan.Upserts, wantUpserts)
	}

	// 2. HiddenColumns="false" omits HIDDEN keyword; retention downgrade (14d -> 7d) is skipped.
	rep.VersionRetention = "14d"
	planNoHide, err := BuildAttachPlan(rep, AttachOptions{
		DatabaseID:    "app-db",
		Tables:        []string{"PrimaryItems"},
		HiddenColumns: "false",
		Retention:     "7d",
	})
	if err != nil {
		t.Fatalf("BuildAttachPlan hidden=false: %v", err)
	}
	joinedNoHide := strings.Join(planNoHide.DDL, "\n")
	if strings.Contains(joinedNoHide, "ALTER DATABASE") {
		t.Fatalf("should not downgrade retention from 14d to 7d: %s", joinedNoHide)
	}
	if strings.Contains(joinedNoHide, "HIDDEN") {
		t.Fatalf("hidden-columns=false should omit HIDDEN: %s", joinedNoHide)
	}
	if !strings.Contains(joinedNoHide, "ALTER TABLE `PrimaryItems` ADD COLUMN RetconStepId STRING(36)") {
		t.Fatalf("missing non-hidden ADD COLUMN: %s", joinedNoHide)
	}

	// 3. Requesting 14d retention upgrades DB version_retention_period without creating a change stream.
	repCap := samplePlainReport()
	planCap, err := BuildAttachPlan(repCap, AttachOptions{
		DatabaseID: "app-db",
		Tables:     []string{"PrimaryItems"},
		Retention:  "14d",
	})
	if err != nil {
		t.Fatalf("BuildAttachPlan 14d: %v", err)
	}
	joinedCap := strings.Join(planCap.DDL, "\n")
	if !strings.Contains(joinedCap, "version_retention_period = '14d'") {
		t.Fatalf("expected DB retention 14d in %s", joinedCap)
	}
	if strings.Contains(joinedCap, "CHANGE STREAM") {
		t.Fatalf("attach must not emit CHANGE STREAM DDL in %s", joinedCap)
	}

	// 4. Sidecar mode emits zero ALTER TABLE and warns if RetconStepId already exists.
	repSide := samplePlainReport()
	repSide.Tables[2].HasStepIDCol = true
	planSide, err := BuildAttachPlan(repSide, AttachOptions{
		DatabaseID: "app-db",
		Tables:     []string{"SidecarNote"},
		Mode:       "sidecar",
	})
	if err != nil {
		t.Fatalf("BuildAttachPlan sidecar: %v", err)
	}
	for _, stmt := range planSide.DDL {
		if strings.Contains(stmt, "ALTER TABLE `SidecarNote`") {
			t.Fatalf("sidecar mode must not emit ALTER TABLE: %s", stmt)
		}
	}
	if len(planSide.Warnings) == 0 {
		t.Fatal("expected warning when attaching sidecar table that already has RetconStepId")
	}
	if len(planSide.Upserts) != 1 || planSide.Upserts[0].TrackingMode != store.TrackingModeSidecar {
		t.Fatalf("sidecar upserts = %+v, want SIDECAR", planSide.Upserts)
	}

	// 5. Partial / idempotent attach: when everything matches, IsNoop() is true.
	repFull := sampleAttachedReport()
	repFull.Retcon.LegacyDriftTables = []string{"retcon.DriftEvents"}
	repFull.Retcon.BlockingChangeStreams = []ChangeStreamDependency{{StreamName: "RetconChanges", Tables: []string{store.TableIncidents}}}
	repFull.Retcon.TrackingColumnChangeStreams = []TrackingColumnStreamDependency{{Table: "PrimaryItems", Column: store.ColRetconStepID, StreamName: "ColStream"}}
	planNoop, err := BuildAttachPlan(repFull, AttachOptions{
		DatabaseID: "app-db",
		Tables:     []string{"PrimaryItems"},
	})
	if err != nil {
		t.Fatalf("BuildAttachPlan noop (must not block on legacy drift tables/streams): %v", err)
	}
	if !planNoop.IsNoop() {
		t.Fatalf("expected noop plan, got DDL=%v upserts=%+v", planNoop.DDL, planNoop.Upserts)
	}

	// Adding a second table skips all existing core DDL and emits zero CHANGE STREAM statements.
	planAdd, err := BuildAttachPlan(repFull, AttachOptions{
		DatabaseID: "app-db",
		Tables:     []string{"ext.SubItems"},
	})
	if err != nil {
		t.Fatalf("BuildAttachPlan additive: %v", err)
	}
	joinedAdd := strings.Join(planAdd.DDL, "\n")
	if strings.Contains(joinedAdd, "CREATE SCHEMA") || strings.Contains(joinedAdd, "CREATE TABLE retcon.") || strings.Contains(joinedAdd, "CHANGE STREAM") {
		t.Fatalf("additive attach unexpectedly recreated existing core objects or emitted CHANGE STREAM:\n%s", joinedAdd)
	}
	if !strings.Contains(joinedAdd, "ALTER TABLE `ext`.`SubItems` ADD COLUMN RetconStepId") {
		t.Fatalf("additive attach missing ADD COLUMN for ext.SubItems:\n%s", joinedAdd)
	}

	// 6. Error validations: POSTGRESQL, missing table, unsupported PK, retcon.*, mutually exclusive flags.
	repPG := samplePlainReport()
	repPG.Dialect = DialectPostgreSQL
	if _, err := BuildAttachPlan(repPG, AttachOptions{DatabaseID: "app-db", Tables: []string{"PrimaryItems"}}); err == nil {
		t.Fatal("expected error for POSTGRESQL dialect")
	}
	if _, err := BuildAttachPlan(rep, AttachOptions{DatabaseID: "app-db", Tables: []string{"DoesNotExist"}}); err == nil {
		t.Fatal("expected error for missing table")
	}
	if _, err := BuildAttachPlan(rep, AttachOptions{DatabaseID: "app-db", Tables: []string{"BadPK"}}); err == nil {
		t.Fatal("expected error for unsupported FLOAT64 PK")
	}
	if _, err := BuildAttachPlan(rep, AttachOptions{DatabaseID: "app-db", Tables: []string{"retcon.AgentSteps"}}); err == nil {
		t.Fatal("expected error for retcon.* table")
	}
	if _, err := BuildAttachPlan(rep, AttachOptions{DatabaseID: "app-db", Tables: []string{"PrimaryItems"}, AllTables: true}); err == nil {
		t.Fatal("expected error when both Tables and AllTables are set")
	}
	if _, err := BuildAttachPlan(rep, AttachOptions{DatabaseID: "app-db"}); err == nil {
		t.Fatal("expected error when neither Tables nor AllTables is set")
	}
}

func sampleAttachedReport() *InspectReport {
	return &InspectReport{
		Project:          "proj-1",
		Instance:         "inst-1",
		Database:         "app-db",
		Edition:          EditionEnterprise,
		QueuesSupported:  true,
		GraphSupported:   true,
		Dialect:          DialectGoogleSQL,
		VersionRetention: "7d",
		Schemas:          []string{"", "ext", "retcon"},
		Tables: []TableReport{
			{
				Name:            "PrimaryItems",
				Schema:          "",
				RawName:         "PrimaryItems",
				PrimaryKeys:     []PKColumnInfo{{Name: "ItemId", SpannerType: "STRING(64)", BaseType: "STRING", Supported: true}},
				TrackingMode:    store.TrackingModeInline,
				InTrackedTables: true,
				HasStepIDCol:    true,
				HasCommitTsCol:  true,
				ColumnsHidden:   true,
			},
			{
				Name:         "ext.SubItems",
				Schema:       "ext",
				RawName:      "SubItems",
				PrimaryKeys:  []PKColumnInfo{{Name: "SubId", SpannerType: "UUID", BaseType: "UUID", Supported: true}},
				TrackingMode: TrackingModeNone,
			},
		},
		Retcon: RetconStatus{
			SchemaExists: true,
			ExistingTables: []string{
				store.TableAgentSteps, store.TableRowWrites, store.TableStepInputs, store.TableStepScopes,
				store.TableHandoffs, store.TableIncidents,
				store.TableQuarantinedRows, store.TableReviewItems,
				store.TableTrackedTables, store.TableRowHeads,
				store.TableTablePolicies, store.TableAlerts, store.TableGuardRules, store.TableGuardTriggers,
				store.TablePendingTurns, store.TableNamedQueries,
			},
			ExistingIndexes: []string{
				store.IndexAgentStepsByConversation, store.IndexAgentStepsByIncident, store.IndexRowWritesByRow,
				store.IndexStepInputsByRow, store.IndexStepInputsByStep, store.IndexHandoffsByStep,
				store.IndexHandoffsByConsumer, store.IndexHandoffsByReplayOf,
				store.IndexIncidentsByStep, store.IndexQuarantinedRowsByIncident,
			},
			ExistingQueues: []string{store.QueueHandoff},
			GraphExists:    true,
		},
	}
}

func TestBuildDetachPlan_AndFormatting(t *testing.T) {
	rep := sampleAttachedReport()

	// 1. Per-table detach with DropColumns=true: emits DROP COLUMN and zero CHANGE STREAM DDL.
	planTbl, err := BuildDetachPlan(rep, DetachOptions{
		Tables:      []string{"PrimaryItems"},
		DropColumns: true,
	}, QueueCounts{})
	if err != nil {
		t.Fatalf("BuildDetachPlan per-table: %v", err)
	}
	if planTbl.IsNoop() || planTbl.Full {
		t.Fatalf("unexpected per-table detach plan: %+v", planTbl)
	}
	if !reflect.DeepEqual(planTbl.DeleteTrackedTables, []string{"PrimaryItems"}) {
		t.Fatalf("DeleteTrackedTables = %v, want [PrimaryItems]", planTbl.DeleteTrackedTables)
	}
	joinedTbl := strings.Join(planTbl.DDL, "\n")
	if strings.Contains(joinedTbl, "CHANGE STREAM") {
		t.Fatalf("per-table detach must not emit CHANGE STREAM DDL: %s", joinedTbl)
	}
	if !strings.Contains(joinedTbl, "ALTER TABLE `PrimaryItems` DROP COLUMN RetconStepId") {
		t.Fatalf("per-table detach missing DROP COLUMN: %s", joinedTbl)
	}

	// 2. Full detach refuses non-empty handoff queue unless Force=true.
	if _, err := BuildDetachPlan(rep, DetachOptions{All: true}, QueueCounts{HandoffQueue: 2}); err == nil {
		t.Fatal("expected error for full detach with non-empty HandoffQueue and Force=false")
	}
	planForce, err := BuildDetachPlan(rep, DetachOptions{All: true, Force: true}, QueueCounts{HandoffQueue: 2})
	if err != nil {
		t.Fatalf("BuildDetachPlan full force: %v", err)
	}
	if !planForce.Full || len(planForce.DDL) == 0 {
		t.Fatalf("unexpected full detach plan: %+v", planForce)
	}
	if strings.Contains(strings.Join(planForce.DDL, "\n"), "CHANGE STREAM") {
		t.Fatalf("full detach must never emit DROP CHANGE STREAM: %v", planForce.DDL)
	}

	// Verify drop ordering: graph -> queues -> indexes -> interleaved children -> parents -> schema.
	posOf := func(sub string) int {
		for i, s := range planForce.DDL {
			if strings.Contains(s, sub) {
				return i
			}
		}
		return -1
	}
	pGraph := posOf("DROP PROPERTY GRAPH retcon.RetconGraph")
	pQueue := posOf("DROP QUEUE retcon_HandoffQueue")
	pIdx := posOf("DROP INDEX retcon.HandoffsByStep")
	pChild := posOf("DROP TABLE retcon.RowWrites")
	pParent := posOf("DROP TABLE retcon.AgentSteps")
	pSchema := posOf("DROP SCHEMA retcon")
	for name, p := range map[string]int{
		"graph": pGraph, "queue": pQueue,
		"index": pIdx, "child": pChild, "parent": pParent, "schema": pSchema,
	} {
		if p == -1 {
			t.Fatalf("missing DROP for %s in %v", name, planForce.DDL)
		}
	}
	if !(pGraph < pParent && pIdx < pChild && pChild < pParent && pParent < pSchema) {
		t.Fatalf("unexpected drop order: graph=%d idx=%d child=%d parent=%d schema=%d",
			pGraph, pIdx, pChild, pParent, pSchema)
	}

	// 3. Mutually exclusive / missing flags rejected.
	if _, err := BuildDetachPlan(rep, DetachOptions{}, QueueCounts{}); err == nil {
		t.Fatal("expected error when neither Tables nor All is set")
	}
	if _, err := BuildDetachPlan(rep, DetachOptions{Tables: []string{"PrimaryItems"}, All: true}, QueueCounts{}); err == nil {
		t.Fatal("expected error when both Tables and All are set")
	}

	// 4. Formatting smoke checks (including legacy drift tables and change-stream sections).
	repFmt := sampleAttachedReport()
	repFmt.Retcon.LegacyDriftTables = []string{"retcon.DriftEvents"}
	repFmt.Retcon.BlockingChangeStreams = []ChangeStreamDependency{{StreamName: "CustomGuard", Tables: []string{store.TableIncidents}}}
	repFmt.Retcon.TrackingColumnChangeStreams = []TrackingColumnStreamDependency{{Table: "PrimaryItems", Column: store.ColRetconStepID, StreamName: "CustomCol"}}
	inspectOut := FormatInspectReport(repFmt)
	for _, want := range []string{"app-db", "PrimaryItems", "ENTERPRISE", "Legacy drift tables:", "retcon.DriftEvents", "CustomGuard", "CustomCol"} {
		if !strings.Contains(inspectOut, want) {
			t.Fatalf("FormatInspectReport missing %q:\n%s", want, inspectOut)
		}
	}
	if strings.Contains(inspectOut, "watched=") {
		t.Fatalf("FormatInspectReport must omit legacy stream watched= summary:\n%s", inspectOut)
	}
	sqlOut := FormatPlanSQL([]string{"CREATE SCHEMA retcon"}, []string{"sample warning"})
	if !strings.Contains(sqlOut, "sample warning") || !strings.Contains(sqlOut, "CREATE SCHEMA retcon;") {
		t.Fatalf("FormatPlanSQL unexpected output:\n%s", sqlOut)
	}
}

func TestBuildDetachPlan_ChangeStreamRefusals(t *testing.T) {
	// 1. --all refuses when BlockingChangeStreams is non-empty, even with Force=true.
	repBlock := sampleAttachedReport()
	repBlock.Retcon.BlockingChangeStreams = []ChangeStreamDependency{
		{StreamName: "CustomGuard", Tables: []string{store.TableIncidents, store.TableReviewItems}},
	}
	if _, err := BuildDetachPlan(repBlock, DetachOptions{All: true, Force: true}, QueueCounts{}); err == nil {
		t.Fatal("expected detach --all --force to refuse blocking change stream")
	} else if !strings.Contains(err.Error(), "CustomGuard") || !strings.Contains(err.Error(), store.TableIncidents) {
		t.Fatalf("unexpected blocking stream error: %v", err)
	}

	// Per-table detach (without dropping a tracked column) is unaffected by retcon.* BlockingChangeStreams.
	if _, err := BuildDetachPlan(repBlock, DetachOptions{Tables: []string{"PrimaryItems"}}, QueueCounts{}); err != nil {
		t.Fatalf("per-table detach should not be blocked by retcon.* change stream: %v", err)
	}

	// 2. --drop-columns refuses when TrackingColumnChangeStreams covers a column being dropped (even with Force=true).
	repCol := sampleAttachedReport()
	repCol.Retcon.TrackingColumnChangeStreams = []TrackingColumnStreamDependency{
		{Table: "PrimaryItems", Column: store.ColRetconStepID, StreamName: "CustomCol"},
	}
	for name, opts := range map[string]DetachOptions{
		"tables": {Tables: []string{"PrimaryItems"}, DropColumns: true, Force: true},
		"all":    {All: true, DropColumns: true, Force: true},
	} {
		if _, err := BuildDetachPlan(repCol, opts, QueueCounts{}); err == nil {
			t.Errorf("%s: expected --drop-columns refusal for CustomCol", name)
		} else if !strings.Contains(err.Error(), "CustomCol") || !strings.Contains(err.Error(), "PrimaryItems.RetconStepId") {
			t.Errorf("%s: unexpected refusal error: %v", name, err)
		}
	}

	// Does NOT refuse when DropColumns=false.
	if _, err := BuildDetachPlan(repCol, DetachOptions{Tables: []string{"PrimaryItems"}, DropColumns: false}, QueueCounts{}); err != nil {
		t.Fatalf("per-table detach without DropColumns should succeed: %v", err)
	}
	if _, err := BuildDetachPlan(repCol, DetachOptions{All: true, DropColumns: false}, QueueCounts{}); err != nil {
		t.Fatalf("full detach without DropColumns should succeed: %v", err)
	}

	// Does NOT refuse when only a non-present column is listed in TrackingColumnChangeStreams.
	repMissingCol := sampleAttachedReport()
	repMissingCol.Tables[0].HasCommitTsCol = false
	repMissingCol.Retcon.TrackingColumnChangeStreams = []TrackingColumnStreamDependency{
		{Table: "PrimaryItems", Column: store.ColRetconCommitTs, StreamName: "CommitOnlyStream"},
	}
	if _, err := BuildDetachPlan(repMissingCol, DetachOptions{Tables: []string{"PrimaryItems"}, DropColumns: true}, QueueCounts{}); err != nil {
		t.Fatalf("detach --drop-columns should not refuse stream tracking absent column: %v", err)
	}
	if _, err := BuildDetachPlan(repMissingCol, DetachOptions{All: true, DropColumns: true}, QueueCounts{}); err != nil {
		t.Fatalf("full detach --drop-columns should not refuse stream tracking absent column: %v", err)
	}
}

func reportFromCoreStatements(t *testing.T, stmts []string) *InspectReport {
	t.Helper()
	rep := sampleAttachedReport()
	rep.Retcon.ExistingTables = nil
	rep.Retcon.ExistingIndexes = nil
	rep.Retcon.ExistingQueues = nil
	rep.Retcon.ExistingColumns = map[string][]string{}
	rep.Retcon.ExistingColumnDefs = map[string]map[string]CoreColumnInfo{}
	rep.Retcon.SchemaExists = false
	rep.Retcon.GraphExists = false
	for _, stmt := range stmts {
		kind, name := classifyCoreStatement(stmt)
		switch kind {
		case "SCHEMA":
			rep.Retcon.SchemaExists = true
		case "TABLE":
			rep.Retcon.ExistingTables = append(rep.Retcon.ExistingTables, name)
			if legacyDriftTables[name] {
				rep.Retcon.LegacyDriftTables = append(rep.Retcon.LegacyDriftTables, name)
			}
			if name == legacyTableActions || name == legacyTableEscrowPolicies {
				leg := rep.Retcon.ensureLegacyActionObjects()
				leg.Tables = append(leg.Tables, name)
			}
			cols, err := parseCreateTableColumns(stmt)
			if err != nil {
				t.Fatalf("parseCreateTableColumns(%s): %v", name, err)
			}
			defs := make(map[string]CoreColumnInfo, len(cols))
			for _, c := range cols {
				rep.Retcon.ExistingColumns[name] = append(rep.Retcon.ExistingColumns[name], c.Name)
				defs[c.Name] = CoreColumnInfo{
					Name:        c.Name,
					SpannerType: c.SpannerType,
					Nullable:    !c.NotNull,
				}
			}
			rep.Retcon.ExistingColumnDefs[name] = defs
		case "INDEX":
			rep.Retcon.ExistingIndexes = append(rep.Retcon.ExistingIndexes, name)
			if name == legacyIndexActionsByStep || name == legacyIndexActionsByStatus {
				leg := rep.Retcon.ensureLegacyActionObjects()
				leg.Indexes = append(leg.Indexes, name)
			}
		case "QUEUE":
			if name == store.QueueHandoff {
				rep.Retcon.ExistingQueues = append(rep.Retcon.ExistingQueues, name)
			} else if name == legacyQueueAction {
				leg := rep.Retcon.ensureLegacyActionObjects()
				leg.Queues = append(leg.Queues, name)
			}
		case "PROPERTY_GRAPH":
			rep.Retcon.GraphExists = true
			if strings.Contains(stmt, legacyTableActions) || strings.Contains(stmt, "QueuedAction") {
				rep.Retcon.ensureLegacyActionObjects().GraphHasAction = true
			}
		case "CHANGE_STREAM":
			if strings.Contains(stmt, legacyTableActions) {
				leg := rep.Retcon.ensureLegacyActionObjects()
				leg.ChangeStreams = append(leg.ChangeStreams, name)
			}
		}
	}
	return rep
}

func TestParseCreateTableColumns_AllEmbeddedCoreTables(t *testing.T) {
	stmts := migrate.EmbeddedCoreStatements("app-db")
	tableCount := 0
	for _, stmt := range stmts {
		kind, name := classifyCoreStatement(stmt)
		if kind != "TABLE" {
			continue
		}
		tableCount++
		cols, err := parseCreateTableColumns(stmt)
		if err != nil {
			t.Fatalf("parseCreateTableColumns(%s) failed: %v", name, err)
		}
		if len(cols) == 0 {
			t.Fatalf("parseCreateTableColumns(%s) returned 0 columns", name)
		}
		for _, c := range cols {
			if c.Name == "" || c.SpannerType == "" {
				t.Errorf("table %s parsed incomplete column %+v", name, c)
			}
			if strings.EqualFold(c.Name, "CONSTRAINT") || strings.EqualFold(c.Name, "CHECK") {
				t.Errorf("table %s leaked constraint as column: %+v", name, c)
			}
		}
	}
	if tableCount != 16 {
		t.Fatalf("expected 16 core tables in embedded schema, got %d", tableCount)
	}
}

func TestBuildUpgradePlan_M6ToM7AndIdempotent(t *testing.T) {
	m6Bytes, err := os.ReadFile(filepath.Join("testdata", "core_schema_m6.sql"))
	if err != nil {
		t.Fatalf("read testdata/core_schema_m6.sql: %v", err)
	}
	m6Stmts := migrate.SplitStatements(string(m6Bytes), "app-db")
	m6Report := reportFromCoreStatements(t, m6Stmts)

	plan, err := BuildUpgradePlan(m6Report, UpgradeOptions{DatabaseID: "app-db"})
	if err != nil {
		t.Fatalf("BuildUpgradePlan(M6->M7): %v", err)
	}
	if plan.IsNoop() {
		t.Fatal("M6->M7 upgrade plan should not be a noop")
	}

	// Expect exactly 6 additive CREATE TABLE statements and 0 ADD COLUMN statements
	// (DriftEvents and DriftRules are omitted from target schema; legacy action and drift tables stay untouched).
	if len(plan.DDL) != 6 {
		t.Fatalf("expected 6 DDL statements (0 ADD COLUMN + 6 CREATE TABLE), got %d:\n%s",
			len(plan.DDL), strings.Join(plan.DDL, "\n"))
	}
	joined := strings.Join(plan.DDL, "\n")
	for _, want := range []string{
		"CREATE TABLE retcon.TablePolicies",
		"CREATE TABLE retcon.Alerts",
		"CREATE TABLE retcon.GuardRules",
		"CREATE TABLE retcon.GuardTriggers",
		"CREATE TABLE retcon.PendingTurns",
		"CREATE TABLE retcon.NamedQueries",
	} {
		if !strings.Contains(joined, want) {
			t.Errorf("M6 upgrade plan missing %q\nfull DDL:\n%s", want, joined)
		}
	}
	for _, forbidden := range []string{"retcon.Actions", "retcon.EscrowPolicies", "retcon.DriftRules", "retcon.DriftEvents", "DROP ", "ADD COLUMN"} {
		if strings.Contains(joined, forbidden) {
			t.Errorf("M6 upgrade plan unexpectedly contains %q\nfull DDL:\n%s", forbidden, joined)
		}
	}
	hasLegacyActionWarn, hasLegacyDriftWarn := false, false
	for _, w := range plan.Warnings {
		if w == legacyActionUpgradeWarning {
			hasLegacyActionWarn = true
		}
		if w == legacyDriftUpgradeWarning {
			hasLegacyDriftWarn = true
		}
	}
	if !hasLegacyActionWarn {
		t.Fatalf("expected legacy action warning in upgrade plan, got %v", plan.Warnings)
	}
	if !hasLegacyDriftWarn {
		t.Fatalf("expected legacy drift warning in upgrade plan, got %v", plan.Warnings)
	}

	// BuildAttachPlan on the same M6 report must refuse while legacy action objects exist.
	if _, err := BuildAttachPlan(m6Report, AttachOptions{
		DatabaseID: "app-db",
		Tables:     []string{"PrimaryItems"},
	}); err == nil || !strings.Contains(err.Error(), "database contains legacy external-action objects") {
		t.Fatalf("expected BuildAttachPlan(M6 report) refusal for legacy action objects, got %v", err)
	}

	// Already at current schema -> upgrade plan is empty noop with no legacy warning.
	curReport := reportFromCoreStatements(t, migrate.EmbeddedCoreStatements("app-db"))
	noopPlan, err := BuildUpgradePlan(curReport, UpgradeOptions{DatabaseID: "app-db"})
	if err != nil {
		t.Fatalf("BuildUpgradePlan(current->current): %v", err)
	}
	if !noopPlan.IsNoop() {
		t.Fatalf("expected noop upgrade plan at current schema, got %v", noopPlan.DDL)
	}
	if len(noopPlan.Warnings) != 0 {
		t.Fatalf("expected zero warnings at current schema, got %v", noopPlan.Warnings)
	}
	if got := FormatUpgradePlan(noopPlan); !strings.Contains(got, "No DDL changes required") {
		t.Fatalf("FormatUpgradePlan(noop) = %q", got)
	}
}

func TestBuildUpgradePlan_RefusesNonAdditiveChanges(t *testing.T) {
	baseM7 := func() *InspectReport {
		return reportFromCoreStatements(t, migrate.EmbeddedCoreStatements("app-db"))
	}

	// 1. Missing retcon schema.
	rNoSchema := baseM7()
	rNoSchema.Retcon.SchemaExists = false
	if _, err := BuildUpgradePlan(rNoSchema, UpgradeOptions{DatabaseID: "app-db"}); err == nil || !strings.Contains(err.Error(), "schema") {
		t.Fatalf("expected schema error, got %v", err)
	}

	// 2. Missing queue.
	rNoQueue := baseM7()
	rNoQueue.Retcon.ExistingQueues = nil
	if _, err := BuildUpgradePlan(rNoQueue, UpgradeOptions{DatabaseID: "app-db"}); err == nil || !strings.Contains(err.Error(), store.QueueHandoff) {
		t.Fatalf("expected missing queue error naming %s, got %v", store.QueueHandoff, err)
	}

	// 3. Missing property graph.
	rNoGraph := baseM7()
	rNoGraph.Retcon.GraphExists = false
	if _, err := BuildUpgradePlan(rNoGraph, UpgradeOptions{DatabaseID: "app-db"}); err == nil || !strings.Contains(err.Error(), store.GraphRetcon) {
		t.Fatalf("expected missing graph error naming %s, got %v", store.GraphRetcon, err)
	}

	// 4. NOT NULL ADD COLUMN refused.
	rNotNull := baseM7()
	nonNullTarget := []string{
		`CREATE TABLE retcon.Alerts (
			AlertId STRING(64) NOT NULL,
			Kind STRING(40) NOT NULL,
			Severity STRING(8) NOT NULL,
			TableName STRING(260),
			RowKey STRING(1024),
			CommitTs TIMESTAMP,
			IncidentId STRING(36),
			StepId STRING(36),
			TransactionTag STRING(64),
			Source STRING(128),
			Detail JSON,
			NotifiedAt TIMESTAMP,
			CreatedAt TIMESTAMP NOT NULL OPTIONS (allow_commit_timestamp = true),
			RequiredNewCol STRING(32) NOT NULL
		) PRIMARY KEY (AlertId)`,
	}
	if _, err := buildUpgradePlanFromStatements(rNotNull, nonNullTarget); err == nil || !strings.Contains(err.Error(), "RequiredNewCol") || !strings.Contains(err.Error(), "NOT NULL") {
		t.Fatalf("expected NOT NULL ADD COLUMN refusal naming RequiredNewCol, got %v", err)
	}

	// 5. Dropped column (DROP COLUMN) refused.
	rDrop := baseM7()
	rDrop.Retcon.ExistingColumns[store.TableAlerts] = append(rDrop.Retcon.ExistingColumns[store.TableAlerts], "LegacyRemovedCol")
	if _, err := BuildUpgradePlan(rDrop, UpgradeOptions{DatabaseID: "app-db"}); err == nil || !strings.Contains(err.Error(), "LegacyRemovedCol") {
		t.Fatalf("expected DROP COLUMN refusal naming LegacyRemovedCol, got %v", err)
	}

	// 6. Column type/nullability mismatch (ALTER COLUMN) refused.
	rType := baseM7()
	def := rType.Retcon.ExistingColumnDefs[store.TableAlerts]["Source"]
	def.SpannerType = "STRING(32)"
	rType.Retcon.ExistingColumnDefs[store.TableAlerts]["Source"] = def
	if _, err := BuildUpgradePlan(rType, UpgradeOptions{DatabaseID: "app-db"}); err == nil || !strings.Contains(err.Error(), "Source") {
		t.Fatalf("expected type mismatch refusal naming Source, got %v", err)
	}

	// 7. PostgreSQL dialect refused.
	rPG := baseM7()
	rPG.Dialect = DialectPostgreSQL
	if _, err := BuildUpgradePlan(rPG, UpgradeOptions{DatabaseID: "app-db"}); err == nil {
		t.Fatal("expected error for PostgreSQL dialect")
	}
}
