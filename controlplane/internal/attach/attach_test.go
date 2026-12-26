package attach

import (
	"reflect"
	"strings"
	"testing"
	"time"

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
		Retcon: RetconStatus{
			StreamName:             store.DefaultChangeStream,
			IsolatedSameNameTables: []string{"Actions"},
		},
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
		"CREATE QUEUE retcon_ActionQueue",
		"CREATE PROPERTY GRAPH retcon.RetconGraph",
		"ALTER TABLE `PrimaryItems` ADD COLUMN RetconStepId STRING(36) HIDDEN",
		"ALTER TABLE `PrimaryItems` ADD COLUMN RetconCommitTs TIMESTAMP HIDDEN OPTIONS (allow_commit_timestamp = true)",
		"ALTER TABLE `ext`.`SubItems` ADD COLUMN RetconStepId STRING(36) HIDDEN",
		"CREATE CHANGE STREAM RetconChanges",
		"ext.SubItems",
		"PrimaryItems",
		"retcon.Actions",
		"retcon.Incidents",
		"retcon.QuarantinedRows",
		"retcon.ReviewItems",
	} {
		if !strings.Contains(joined, want) {
			t.Errorf("fresh attach DDL missing %q\nfull DDL:\n%s", want, joined)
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

	// 3. Change stream retention capped at 7d when requesting 14d.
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
	if !strings.Contains(joinedCap, "retention_period = '7d'") {
		t.Fatalf("expected change stream retention capped at 7d in %s", joinedCap)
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

	// 5. Partial / idempotent attach: only missing core object + ALTER CHANGE STREAM emitted;
	//    when everything matches, IsNoop() is true.
	repFull := sampleAttachedReport()
	planNoop, err := BuildAttachPlan(repFull, AttachOptions{
		DatabaseID: "app-db",
		Tables:     []string{"PrimaryItems"},
	})
	if err != nil {
		t.Fatalf("BuildAttachPlan noop: %v", err)
	}
	if !planNoop.IsNoop() {
		t.Fatalf("expected noop plan, got DDL=%v upserts=%+v", planNoop.DDL, planNoop.Upserts)
	}

	// Adding a second table uses ALTER CHANGE STREAM SET FOR (not CREATE) and skips all existing core DDL.
	planAdd, err := BuildAttachPlan(repFull, AttachOptions{
		DatabaseID: "app-db",
		Tables:     []string{"ext.SubItems"},
	})
	if err != nil {
		t.Fatalf("BuildAttachPlan additive: %v", err)
	}
	joinedAdd := strings.Join(planAdd.DDL, "\n")
	if strings.Contains(joinedAdd, "CREATE SCHEMA") || strings.Contains(joinedAdd, "CREATE TABLE retcon.") || strings.Contains(joinedAdd, "CREATE CHANGE STREAM") {
		t.Fatalf("additive attach unexpectedly recreated existing core objects:\n%s", joinedAdd)
	}
	if !strings.Contains(joinedAdd, "ALTER CHANGE STREAM RetconChanges SET FOR") || !strings.Contains(joinedAdd, "ext.SubItems") || !strings.Contains(joinedAdd, "PrimaryItems") {
		t.Fatalf("additive attach missing ALTER CHANGE STREAM with both tables:\n%s", joinedAdd)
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
				store.TableHandoffs, store.TableEscrowPolicies, store.TableActions, store.TableIncidents,
				store.TableQuarantinedRows, store.TableReviewItems, store.TableDriftEvents, store.TableStreamPartitions,
				store.TableTrackedTables, store.TableRowHeads,
			},
			ExistingIndexes: []string{
				store.IndexAgentStepsByConversation, store.IndexAgentStepsByIncident, store.IndexRowWritesByRow,
				store.IndexStepInputsByRow, store.IndexStepInputsByStep, store.IndexHandoffsByStep,
				store.IndexHandoffsByConsumer, store.IndexHandoffsByReplayOf, store.IndexActionsByStep,
				store.IndexActionsByStatus, store.IndexIncidentsByStep, store.IndexQuarantinedRowsByIncident,
			},
			ExistingQueues: []string{store.QueueHandoff, store.QueueAction},
			GraphExists:    true,
			StreamName:     store.DefaultChangeStream,
			StreamExists:   true,
			WatchedTables:  []string{"PrimaryItems", store.TableActions, store.TableIncidents, store.TableQuarantinedRows, store.TableReviewItems},
		},
	}
}

func TestBuildDetachPlan_AndFormatting(t *testing.T) {
	rep := sampleAttachedReport()

	// 1. Per-table detach with DropColumns=true: ALTER CHANGE STREAM precedes DROP COLUMN.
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
	idxStream, idxDrop := -1, -1
	for i, s := range planTbl.DDL {
		if strings.Contains(s, "ALTER CHANGE STREAM RetconChanges SET FOR") {
			idxStream = i
			if strings.Contains(s, "PrimaryItems") {
				t.Fatalf("detached table still in ALTER CHANGE STREAM: %s", s)
			}
		}
		if strings.Contains(s, "ALTER TABLE `PrimaryItems` DROP COLUMN") && idxDrop == -1 {
			idxDrop = i
		}
	}
	if idxStream == -1 || idxDrop == -1 || idxStream > idxDrop {
		t.Fatalf("expected ALTER CHANGE STREAM (%d) before DROP COLUMN (%d) in %v", idxStream, idxDrop, planTbl.DDL)
	}

	// 2. Full detach refuses non-empty queues unless Force=true.
	if _, err := BuildDetachPlan(rep, DetachOptions{All: true}, QueueCounts{ActionQueue: 1}); err == nil {
		t.Fatal("expected error for full detach with non-empty ActionQueue and Force=false")
	}
	if _, err := BuildDetachPlan(rep, DetachOptions{All: true}, QueueCounts{HandoffQueue: 2}); err == nil {
		t.Fatal("expected error for full detach with non-empty HandoffQueue and Force=false")
	}
	planForce, err := BuildDetachPlan(rep, DetachOptions{All: true, Force: true}, QueueCounts{ActionQueue: 1})
	if err != nil {
		t.Fatalf("BuildDetachPlan full force: %v", err)
	}
	if !planForce.Full || len(planForce.DDL) == 0 {
		t.Fatalf("unexpected full detach plan: %+v", planForce)
	}

	// Verify drop ordering: stream -> graph -> queues -> indexes -> interleaved children -> parents -> schema.
	posOf := func(sub string) int {
		for i, s := range planForce.DDL {
			if strings.Contains(s, sub) {
				return i
			}
		}
		return -1
	}
	pStream := posOf("DROP CHANGE STREAM RetconChanges")
	pGraph := posOf("DROP PROPERTY GRAPH retcon.RetconGraph")
	pQueue := posOf("DROP QUEUE retcon_ActionQueue")
	pIdx := posOf("DROP INDEX retcon.ActionsByStep")
	pChild := posOf("DROP TABLE retcon.RowWrites")
	pParent := posOf("DROP TABLE retcon.AgentSteps")
	pSchema := posOf("DROP SCHEMA retcon")
	for name, p := range map[string]int{
		"stream": pStream, "graph": pGraph, "queue": pQueue,
		"index": pIdx, "child": pChild, "parent": pParent, "schema": pSchema,
	} {
		if p == -1 {
			t.Fatalf("missing DROP for %s in %v", name, planForce.DDL)
		}
	}
	if !(pStream < pParent && pGraph < pParent && pIdx < pChild && pChild < pParent && pParent < pSchema) {
		t.Fatalf("unexpected drop order: stream=%d graph=%d idx=%d child=%d parent=%d schema=%d",
			pStream, pGraph, pIdx, pChild, pParent, pSchema)
	}

	// 3. Mutually exclusive / missing flags rejected.
	if _, err := BuildDetachPlan(rep, DetachOptions{}, QueueCounts{}); err == nil {
		t.Fatal("expected error when neither Tables nor All is set")
	}
	if _, err := BuildDetachPlan(rep, DetachOptions{Tables: []string{"PrimaryItems"}, All: true}, QueueCounts{}); err == nil {
		t.Fatal("expected error when both Tables and All are set")
	}

	// 4. Formatting smoke checks.
	inspectOut := FormatInspectReport(rep)
	if !strings.Contains(inspectOut, "app-db") || !strings.Contains(inspectOut, "PrimaryItems") || !strings.Contains(inspectOut, "ENTERPRISE") {
		t.Fatalf("FormatInspectReport missing expected summary:\n%s", inspectOut)
	}
	sqlOut := FormatPlanSQL([]string{"CREATE SCHEMA retcon"}, []string{"sample warning"})
	if !strings.Contains(sqlOut, "sample warning") || !strings.Contains(sqlOut, "CREATE SCHEMA retcon;") {
		t.Fatalf("FormatPlanSQL unexpected output:\n%s", sqlOut)
	}
}
