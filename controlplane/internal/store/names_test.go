package store

import "testing"

func TestCanonicalAndSplitTableName(t *testing.T) {
	if got := CanonicalTableName("", "Entities"); got != "Entities" {
		t.Fatalf("CanonicalTableName('', 'Entities') = %q, want Entities", got)
	}
	if got := CanonicalTableName("app", "Assets"); got != "app.Assets" {
		t.Fatalf("CanonicalTableName('app', 'Assets') = %q, want app.Assets", got)
	}
	if got := CanonicalTableName("retcon", "AgentSteps"); got != "retcon.AgentSteps" {
		t.Fatalf("CanonicalTableName('retcon', 'AgentSteps') = %q, want retcon.AgentSteps", got)
	}

	valid := []struct {
		in         string
		wantSchema string
		wantName   string
		wantQuoted string
		wantRetcon bool
	}{
		{"Entities", "", "Entities", "`Entities`", false},
		{"app.Assets", "app", "Assets", "`app`.`Assets`", false},
		{"_internal.Table_2", "_internal", "Table_2", "`_internal`.`Table_2`", false},
		{"retcon.AgentSteps", "retcon", "AgentSteps", "`retcon`.`AgentSteps`", true},
		{"retcon.Actions", "retcon", "Actions", "`retcon`.`Actions`", true},
		{"Actions", "", "Actions", "`Actions`", false},
		{"retcon_HandoffQueue", "", "retcon_HandoffQueue", "`retcon_HandoffQueue`", false},
	}

	for _, tc := range valid {
		if !IsValidTableName(tc.in) {
			t.Errorf("IsValidTableName(%q) = false, want true", tc.in)
		}
		schema, name, err := SplitTableName(tc.in)
		if err != nil {
			t.Errorf("SplitTableName(%q) unexpected error: %v", tc.in, err)
		} else if schema != tc.wantSchema || name != tc.wantName {
			t.Errorf("SplitTableName(%q) = (%q, %q), want (%q, %q)", tc.in, schema, name, tc.wantSchema, tc.wantName)
		}
		quoted, err := QuoteTableName(tc.in)
		if err != nil {
			t.Errorf("QuoteTableName(%q) unexpected error: %v", tc.in, err)
		} else if quoted != tc.wantQuoted {
			t.Errorf("QuoteTableName(%q) = %q, want %q", tc.in, quoted, tc.wantQuoted)
		}
		if got := IsRetconTable(tc.in); got != tc.wantRetcon {
			t.Errorf("IsRetconTable(%q) = %v, want %v", tc.in, got, tc.wantRetcon)
		}
	}

	invalid := []string{
		"",
		".",
		"app.",
		".Assets",
		"a.b.c",
		"123abc",
		"app.123",
		"1app.Assets",
		"Entities; DROP TABLE retcon.AgentSteps;--",
		"app.Assets` UNION SELECT 1--",
		"Entities ",
		" app.Assets",
		"app.bad-name",
		"bad-schema.Assets",
		"app..Assets",
	}
	for _, bad := range invalid {
		if IsValidTableName(bad) {
			t.Errorf("IsValidTableName(%q) = true, want false", bad)
		}
		if _, _, err := SplitTableName(bad); err == nil {
			t.Errorf("SplitTableName(%q) succeeded, want error", bad)
		}
		if _, err := QuoteTableName(bad); err == nil {
			t.Errorf("QuoteTableName(%q) succeeded, want error", bad)
		}
	}
}

func TestRetconSchemaConstants(t *testing.T) {
	if SchemaRetcon != "retcon" {
		t.Fatalf("SchemaRetcon = %q, want retcon", SchemaRetcon)
	}
	if TrackingModeInline != "INLINE" || TrackingModeSidecar != "SIDECAR" {
		t.Fatalf("tracking modes = (%q, %q), want (INLINE, SIDECAR)", TrackingModeInline, TrackingModeSidecar)
	}
	if GraphRetcon != "retcon.RetconGraph" {
		t.Fatalf("GraphRetcon = %q, want retcon.RetconGraph", GraphRetcon)
	}
	if QueueHandoff != "retcon_HandoffQueue" || QueueAction != "retcon_ActionQueue" {
		t.Fatalf("queues = (%q, %q)", QueueHandoff, QueueAction)
	}
	if DefaultChangeStream != "RetconChanges" {
		t.Fatalf("DefaultChangeStream = %q, want RetconChanges", DefaultChangeStream)
	}
	tables := []string{
		TableAgentSteps, TableRowWrites, TableStepInputs, TableStepScopes,
		TableHandoffs, TableEscrowPolicies, TableActions, TableIncidents,
		TableQuarantinedRows, TableReviewItems, TableDriftEvents, TableStreamPartitions,
		TableTrackedTables, TableRowHeads,
		TableTablePolicies, TableDriftRules, TableAlerts, TableGuardRules, TableGuardTriggers,
		TablePendingTurns, TableNamedQueries,
	}
	for _, tbl := range tables {
		if !IsRetconTable(tbl) {
			t.Errorf("expected IsRetconTable(%q) == true", tbl)
		}
	}
	if ReviewReasonReferentialConflict != "REFERENTIAL_CONFLICT" {
		t.Fatalf("ReviewReasonReferentialConflict = %q, want REFERENTIAL_CONFLICT", ReviewReasonReferentialConflict)
	}
	if ChildRefKindInterleave != "INTERLEAVE" || ChildRefKindForeignKey != "FOREIGN_KEY" {
		t.Fatalf("ChildRef kinds = (%q, %q), want (INTERLEAVE, FOREIGN_KEY)", ChildRefKindInterleave, ChildRefKindForeignKey)
	}
	if got, err := QuoteIdent("Parent_Id1"); err != nil || got != "`Parent_Id1`" {
		t.Fatalf("QuoteIdent(Parent_Id1) = (%q, %v)", got, err)
	}
	for _, bad := range []string{"", "1bad", "app.Assets", "bad;DROP", "bad-name"} {
		if _, err := QuoteIdent(bad); err == nil {
			t.Errorf("QuoteIdent(%q) succeeded, want error", bad)
		}
	}
}

func TestTableIsSidecarAndRowHeadMutations(t *testing.T) {
	if (Table{TrackingMode: ""}).IsSidecar() {
		t.Fatal("empty TrackingMode should not be sidecar")
	}
	if (Table{TrackingMode: TrackingModeInline}).IsSidecar() {
		t.Fatal("INLINE should not be sidecar")
	}
	if !(Table{TrackingMode: TrackingModeSidecar}).IsSidecar() {
		t.Fatal("SIDECAR should report IsSidecar() == true")
	}
	if m := RowHeadUpsert("SidecarItems", `["i1"]`, "step-1"); m == nil {
		t.Fatal("RowHeadUpsert returned nil")
	}
	if m := RowHeadDelete("SidecarItems", `["i1"]`); m == nil {
		t.Fatal("RowHeadDelete returned nil")
	}
}
