package attach

import (
	"encoding/json"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"cloud.google.com/go/spanner"

	"github.com/KiarashAhmadi/spanner-swarm-retcon/controlplane/internal/migrate"
	"github.com/KiarashAhmadi/spanner-swarm-retcon/controlplane/internal/store"
)

func sampleLegacyReport() *InspectReport {
	rep := sampleAttachedReport()
	rep.Retcon.ExistingTables = append(rep.Retcon.ExistingTables, legacyTableActions, legacyTableEscrowPolicies)
	rep.Retcon.ExistingIndexes = append(rep.Retcon.ExistingIndexes, legacyIndexActionsByStatus, legacyIndexActionsByStep)
	rep.Retcon.WatchedTables = append(rep.Retcon.WatchedTables, legacyTableActions)
	rep.Retcon.LegacyActionObjects = &LegacyActionObjects{
		Tables:         []string{legacyTableActions, legacyTableEscrowPolicies},
		Indexes:        []string{legacyIndexActionsByStatus, legacyIndexActionsByStep},
		Queues:         []string{legacyQueueAction},
		GraphHasAction: true,
		ChangeStreams:  []string{"CustomStream", store.DefaultChangeStream},
	}
	return rep
}

func TestLegacyActionObjects_JSONAndFormattingAndGraphDecode(t *testing.T) {
	// Fresh report omits legacy_action_objects completely in JSON.
	fresh := sampleAttachedReport()
	if fresh.Retcon.HasLegacyActionObjects() {
		t.Fatal("fresh report should not report legacy action objects")
	}
	raw, err := json.Marshal(fresh)
	if err != nil {
		t.Fatalf("json.Marshal(fresh): %v", err)
	}
	if strings.Contains(string(raw), "legacy_action_objects") {
		t.Fatalf("fresh report JSON should omit legacy_action_objects: %s", raw)
	}

	// Legacy report renders dedicated section in FormatInspectReport.
	leg := sampleLegacyReport()
	out := FormatInspectReport(leg)
	for _, want := range []string{
		"Legacy action objects:",
		legacyTableActions,
		legacyTableEscrowPolicies,
		legacyIndexActionsByStep,
		legacyQueueAction,
		store.GraphRetcon,
		"CustomStream",
		"retcon retire-actions",
	} {
		if !strings.Contains(out, want) {
			t.Errorf("FormatInspectReport missing %q:\n%s", want, out)
		}
	}

	// graphMetadataHasAction decodes NullJSON safely across encodings.
	cases := []struct {
		name string
		meta spanner.NullJSON
		want bool
	}{
		{name: "null", meta: spanner.NullJSON{Valid: false}, want: false},
		{name: "clean", meta: spanner.NullJSON{Valid: true, Value: map[string]any{
			"nodeTables": []any{map[string]any{"baseTableName": "retcon.AgentSteps", "labelNames": []any{"Step"}}},
		}}, want: false},
		{name: "baseTableName", meta: spanner.NullJSON{Valid: true, Value: `{"nodeTables":[{"baseTableName":"retcon.Actions"}]}`}, want: true},
		{name: "baseSchemaAndTable", meta: spanner.NullJSON{Valid: true, Value: json.RawMessage(`{"edgeTables":[{"baseSchemaName":"retcon","baseTableName":"Actions"}]}`)}, want: true},
		{name: "labelAction", meta: spanner.NullJSON{Valid: true, Value: map[string]any{
			"nodeTables": []any{map[string]any{"baseTableName": "Other", "labelNames": []any{"Action"}}},
		}}, want: true},
		{name: "labelQueuedAction", meta: spanner.NullJSON{Valid: true, Value: map[string]any{
			"edgeTables": []any{map[string]any{"baseTableName": "Other", "labelNames": []any{"QueuedAction"}}},
		}}, want: true},
		{name: "customerActionsDefaultSchema", meta: spanner.NullJSON{Valid: true, Value: map[string]any{
			"nodeTables": []any{map[string]any{"baseSchemaName": "", "baseTableName": "Actions", "labelNames": []any{"CustomerAction"}}},
		}}, want: false},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			got, err := graphMetadataHasAction(tc.meta)
			if err != nil {
				t.Fatalf("graphMetadataHasAction: %v", err)
			}
			if got != tc.want {
				t.Fatalf("graphMetadataHasAction = %v, want %v", got, tc.want)
			}
		})
	}
}

func TestLegacyActionObjects_RefusalsAndUpgradeWarning(t *testing.T) {
	leg := sampleLegacyReport()

	for name, err := range map[string]error{
		"attach": func() error {
			_, err := BuildAttachPlan(leg, AttachOptions{DatabaseID: "app-db", Tables: []string{"PrimaryItems"}})
			return err
		}(),
		"detach-table": func() error {
			_, err := BuildDetachPlan(leg, DetachOptions{Tables: []string{"PrimaryItems"}}, QueueCounts{})
			return err
		}(),
		"detach-all": func() error {
			_, err := BuildDetachPlan(leg, DetachOptions{All: true, Force: true}, QueueCounts{})
			return err
		}(),
	} {
		if err == nil {
			t.Errorf("%s: expected refusal error for legacy action objects, got nil", name)
			continue
		}
		if !strings.Contains(err.Error(), "database contains legacy external-action objects") ||
			!strings.Contains(err.Error(), "retcon retire-actions") ||
			!strings.Contains(err.Error(), `infra/README.md, "Removing external actions (M11 cutover runbook)"`) ||
			strings.HasSuffix(err.Error(), ".") {
			t.Errorf("%s: unexpected refusal error: %q", name, err.Error())
		}
	}

	// BuildUpgradePlan on M10 report stays additive (zero drops) and appends the warning.
	m10Bytes, err := os.ReadFile(filepath.Join("testdata", "core_schema_m10.sql"))
	if err != nil {
		t.Fatalf("read core_schema_m10.sql: %v", err)
	}
	m10Rep := reportFromCoreStatements(t, migrate.SplitStatements(string(m10Bytes), "app-db"))
	up, err := BuildUpgradePlan(m10Rep, UpgradeOptions{DatabaseID: "app-db"})
	if err != nil {
		t.Fatalf("BuildUpgradePlan(M10): %v", err)
	}
	if !up.IsNoop() {
		t.Fatalf("expected M10 upgrade to emit zero DDL, got %v", up.DDL)
	}
	foundWarn := false
	for _, w := range up.Warnings {
		if w == legacyActionUpgradeWarning {
			foundWarn = true
			break
		}
	}
	if !foundWarn {
		t.Fatalf("expected upgrade warning %q, got %v", legacyActionUpgradeWarning, up.Warnings)
	}
}

func TestBuildRetireActionsPlan_NoopBlockersAckAndDDLOrder(t *testing.T) {
	// 1. Clean database -> NO-OP.
	cleanPlan, err := BuildRetireActionsPlan(sampleAttachedReport(), nil, nil, "app-db")
	if err != nil {
		t.Fatalf("BuildRetireActionsPlan(clean): %v", err)
	}
	if !cleanPlan.IsNoop() || cleanPlan.Blocked || len(cleanPlan.DDL) != 0 {
		t.Fatalf("expected clean no-op plan, got %+v", cleanPlan)
	}
	if out := FormatRetireActionsPlan(cleanPlan); !strings.Contains(out, "NO-OP") {
		t.Fatalf("expected NO-OP in formatted clean plan:\n%s", out)
	}

	// 2. All 7 blockers + empty-stream blocker.
	leg := sampleLegacyReport()
	state := &RetireActionsState{
		ActionsCount:        10,
		EscrowPoliciesCount: 2,
		ActionQueueCount:    2,
		StreamWatchedTables: map[string][]string{
			store.DefaultChangeStream: {"PrimaryItems", legacyTableActions, store.TableIncidents, store.TableQuarantinedRows, store.TableReviewItems},
			"CustomStream":            {legacyTableActions},
		},
		PendingActionIDs:             []string{"a-pend"},
		PendingAwaitingApprovalCount: 1,
		SendingActionIDs:             []string{"a-send"},
		UncompensatedActionIDs:       []string{"a-comp"},
		UncompensatedSentCount:       1,
		QueuedActionIDs:              []string{"a-pend", "a-orphan"},
		PendingTurnIDs:               []string{"turn-1"},
		ActionModePolicyTables:       []string{"Ledger"},
		ActiveIncidents:              []ActiveIncidentRef{{IncidentID: "inc-1", Phase: "CONTAINING"}},
	}
	blockedPlan, err := BuildRetireActionsPlan(leg, state, nil, "app-db")
	if err != nil {
		t.Fatalf("BuildRetireActionsPlan(blocked): %v", err)
	}
	if !blockedPlan.Blocked || blockedPlan.IsNoop() {
		t.Fatalf("expected blocked plan, got %+v", blockedPlan)
	}
	if len(blockedPlan.Blockers) != 8 {
		t.Fatalf("expected 8 blockers (7 checks + empty stream), got %d:\n%s", len(blockedPlan.Blockers), strings.Join(blockedPlan.Blockers, "\n"))
	}
	allBlockers := strings.Join(blockedPlan.Blockers, "\n")
	for _, want := range []string{
		"check 1:", "awaiting approval", "a-pend",
		"check 2:", "a-send",
		"check 3:", "a-comp",
		"check 4:", "a-orphan",
		"check 5:", "turn-1",
		"check 6:", "Ledger",
		"check 7:", "inc-1 (CONTAINING)",
		"change stream CustomStream watches only retcon.Actions",
	} {
		if !strings.Contains(allBlockers, want) {
			t.Errorf("blockers missing %q:\n%s", want, allBlockers)
		}
	}

	// 3. Structural ack validation errors (empty fields, duplicate ID) & LoadRetireActionsAck.
	invalidAcks := []struct {
		name string
		ack  *RetireActionsAck
	}{
		{"empty acknowledged_by", &RetireActionsAck{Note: "ok"}},
		{"empty note", &RetireActionsAck{AcknowledgedBy: "op"}},
		{"empty action_id", &RetireActionsAck{AcknowledgedBy: "op", Note: "ok", Actions: []ActionAckEntry{{ReconciledWith: "x", Note: "y"}}}},
		{"empty reconciled_with", &RetireActionsAck{AcknowledgedBy: "op", Note: "ok", Actions: []ActionAckEntry{{ActionID: "a1", Note: "y"}}}},
		{"empty entry note", &RetireActionsAck{AcknowledgedBy: "op", Note: "ok", Actions: []ActionAckEntry{{ActionID: "a1", ReconciledWith: "x"}}}},
		{"duplicate action_id", &RetireActionsAck{AcknowledgedBy: "op", Note: "ok", Actions: []ActionAckEntry{
			{ActionID: "a1", ReconciledWith: "x", Note: "n1"},
			{ActionID: "a1", ReconciledWith: "x", Note: "n2"},
		}}},
	}
	for _, tc := range invalidAcks {
		if err := ValidateRetireActionsAck(tc.ack); err == nil {
			t.Errorf("ValidateRetireActionsAck(%s): expected error, got nil", tc.name)
		}
		if _, err := BuildRetireActionsPlan(leg, state, tc.ack, "app-db"); err == nil {
			t.Errorf("BuildRetireActionsPlan(%s): expected error, got nil", tc.name)
		}
	}

	ackPath := filepath.Join(t.TempDir(), "ack.json")
	if err := os.WriteFile(ackPath, []byte(`{"acknowledged_by":"op@example.com","note":"verified","actions":[{"action_id":"a-pend","reconciled_with":"owner","note":"not sent"}]}`), 0o600); err != nil {
		t.Fatalf("write ack file: %v", err)
	}
	loadedAck, err := LoadRetireActionsAck(ackPath)
	if err != nil {
		t.Fatalf("LoadRetireActionsAck: %v", err)
	}
	if loadedAck.AcknowledgedBy != "op@example.com" || len(loadedAck.Actions) != 1 {
		t.Fatalf("unexpected loaded ack: %+v", loadedAck)
	}

	// 4. Ack with missing AND extra IDs records exact diff and blocks.
	diffAck := &RetireActionsAck{
		AcknowledgedBy: "op@example.com",
		Note:           "partial",
		Actions: []ActionAckEntry{
			{ActionID: "a-pend", ReconciledWith: "owner", Note: "ok"},
			{ActionID: "a-send", ReconciledWith: "owner", Note: "ok"},
			{ActionID: "a-unknown", ReconciledWith: "owner", Note: "stale"},
		},
	}
	diffPlan, err := BuildRetireActionsPlan(leg, state, diffAck, "app-db")
	if err != nil {
		t.Fatalf("BuildRetireActionsPlan(diff): %v", err)
	}
	if !diffPlan.Blocked {
		t.Fatal("expected diff ack plan to be blocked")
	}
	diffJoined := strings.Join(diffPlan.Blockers, "\n")
	if !strings.Contains(diffJoined, "missing: [a-comp]") || !strings.Contains(diffJoined, "extra: [a-unknown]") {
		t.Fatalf("expected exact ack diff in blockers, got:\n%s", diffJoined)
	}

	// 5. Exact ack STILL cannot bypass blockers 5–7 or empty stream or orphan queue message.
	exactAck := &RetireActionsAck{
		AcknowledgedBy: "op@example.com",
		Note:           "all three reconciled",
		Actions: []ActionAckEntry{
			{ActionID: "a-pend", ReconciledWith: "owner", Note: "cancelled externally"},
			{ActionID: "a-send", ReconciledWith: "owner", Note: "confirmed sent"},
			{ActionID: "a-comp", ReconciledWith: "owner", Note: "refunded manually"},
		},
	}
	stillBlocked, err := BuildRetireActionsPlan(leg, state, exactAck, "app-db")
	if err != nil {
		t.Fatalf("BuildRetireActionsPlan(stillBlocked): %v", err)
	}
	if !stillBlocked.Blocked || len(stillBlocked.Blockers) != 5 {
		t.Fatalf("expected 5 remaining blockers (orphan queue, checks 5-7, empty stream), got %d:\n%s",
			len(stillBlocked.Blockers), strings.Join(stillBlocked.Blockers, "\n"))
	}

	// 6. Clear orphan queue message, checks 5–7, and give CustomStream another table -> READY with exact DDL order.
	state.QueuedActionIDs = []string{"a-pend"}
	state.ActionQueueCount = 1
	state.PendingTurnIDs = nil
	state.ActionModePolicyTables = nil
	state.ActiveIncidents = nil
	state.StreamWatchedTables["CustomStream"] = []string{"ext.Other", legacyTableActions}

	readyPlan, err := BuildRetireActionsPlan(leg, state, exactAck, "app-db")
	if err != nil {
		t.Fatalf("BuildRetireActionsPlan(ready): %v", err)
	}
	if readyPlan.Blocked || readyPlan.IsNoop() {
		t.Fatalf("expected READY plan, got blocked=%v blockers=%v ddl=%v", readyPlan.Blocked, readyPlan.Blockers, readyPlan.DDL)
	}
	// Expected DDL order (8 statements):
	// 0: ALTER CHANGE STREAM `CustomStream` SET FOR `ext`.`Other`
	// 1: ALTER CHANGE STREAM `RetconChanges` SET FOR `PrimaryItems`, `retcon`.`Incidents`, `retcon`.`QuarantinedRows`, `retcon`.`ReviewItems`
	// 2: CREATE OR REPLACE PROPERTY GRAPH retcon.RetconGraph ...
	// 3: DROP QUEUE retcon_ActionQueue
	// 4: DROP INDEX retcon.ActionsByStatus
	// 5: DROP INDEX retcon.ActionsByStep
	// 6: DROP TABLE retcon.Actions
	// 7: DROP TABLE retcon.EscrowPolicies
	if len(readyPlan.DDL) != 8 {
		t.Fatalf("expected 8 DDL statements, got %d:\n%s", len(readyPlan.DDL), strings.Join(readyPlan.DDL, "\n---\n"))
	}
	if readyPlan.DDL[0] != "ALTER CHANGE STREAM `CustomStream` SET FOR `ext`.`Other`" {
		t.Errorf("DDL[0] = %q", readyPlan.DDL[0])
	}
	if readyPlan.DDL[1] != "ALTER CHANGE STREAM `RetconChanges` SET FOR `PrimaryItems`, `retcon`.`Incidents`, `retcon`.`QuarantinedRows`, `retcon`.`ReviewItems`" {
		t.Errorf("DDL[1] = %q", readyPlan.DDL[1])
	}
	if !strings.HasPrefix(readyPlan.DDL[2], "CREATE OR REPLACE PROPERTY GRAPH retcon.RetconGraph") || strings.Contains(readyPlan.DDL[2], "retcon.Actions") {
		t.Errorf("DDL[2] unexpected graph replace statement:\n%s", readyPlan.DDL[2])
	}
	wantTail := []string{
		"DROP QUEUE retcon_ActionQueue",
		"DROP INDEX retcon.ActionsByStatus",
		"DROP INDEX retcon.ActionsByStep",
		"DROP TABLE retcon.Actions",
		"DROP TABLE retcon.EscrowPolicies",
	}
	for i, want := range wantTail {
		if readyPlan.DDL[3+i] != want {
			t.Errorf("DDL[%d] = %q, want %q", 3+i, readyPlan.DDL[3+i], want)
		}
	}

	// 7. FormatRetireActionsPlan renders status, row counts, export warning, ack evidence, and DDL.
	formatted := FormatRetireActionsPlan(readyPlan)
	for _, want := range []string{
		"Status:   READY",
		retireActionsExportWarning,
		"retcon.Actions (10 row(s))",
		"retcon.EscrowPolicies (2 row(s))",
		"retcon_ActionQueue (1 message(s))",
		"Acknowledgment evidence:",
		"acknowledged_by: op@example.com",
		"a-comp | reconciled_with=owner | note=refunded manually",
		"DROP TABLE retcon.EscrowPolicies;",
	} {
		if !strings.Contains(formatted, want) {
			t.Errorf("FormatRetireActionsPlan missing %q:\n%s", want, formatted)
		}
	}
}
