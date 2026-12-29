package store

import (
	"encoding/json"
	"reflect"
	"testing"
)

func TestTablePolicyHelpersAndReversalConfigDecode(t *testing.T) {
	if got := (TablePolicy{}).EffectivePolicy(); got != PolicyMVCCRestore {
		t.Fatalf("empty TablePolicy.EffectivePolicy() = %q, want %q", got, PolicyMVCCRestore)
	}
	if got := (Table{}).EffectivePolicy(); got != PolicyMVCCRestore {
		t.Fatalf("empty Table.EffectivePolicy() = %q, want %q", got, PolicyMVCCRestore)
	}
	for _, valid := range []string{
		PolicyMVCCRestore, PolicyAppendReversal, PolicyDeltaReconcile,
		PolicyReviewAlways, PolicyReadOnlyTracked,
	} {
		if !IsValidPolicy(valid) {
			t.Errorf("IsValidPolicy(%q) = false, want true", valid)
		}
	}
	for _, invalid := range []string{"", "UNKNOWN", "mvcc_restore"} {
		if IsValidPolicy(invalid) {
			t.Errorf("IsValidPolicy(%q) = true, want false", invalid)
		}
	}

	var nilCfg *ReversalConfig
	if got := nilCfg.EffectiveMode(); got != ReversalModeRow {
		t.Fatalf("nil ReversalConfig.EffectiveMode() = %q, want ROW", got)
	}
	// Legacy ACTION mode (D34) remains recognized so resolve can safely route it to review,
	// and obsolete action_type keys in stored JSON are ignored without failing decode.
	if got := (&ReversalConfig{Mode: "action"}).EffectiveMode(); got != ReversalModeAction {
		t.Fatalf("ReversalConfig(action).EffectiveMode() = %q, want ACTION", got)
	}
	legacyCfg, err := decodeReversalConfig(json.RawMessage(`{"mode":"ACTION","action_type":"legacy.reverse"}`))
	if err != nil {
		t.Fatalf("decodeReversalConfig(legacy ACTION): %v", err)
	}
	if legacyCfg.EffectiveMode() != ReversalModeAction {
		t.Fatalf("legacyCfg.EffectiveMode() = %q, want ACTION", legacyCfg.EffectiveMode())
	}

	raw := json.RawMessage(`{
		"mode": "ROW",
		"negate_columns": ["Amount"],
		"key_columns": {"EntryId": "GENERATE_UUID", "PostedAt": "COMMIT_TIMESTAMP"},
		"set_columns": {"EntryType": "REVERSAL"},
		"reference_column": "ReversesEntryId",
		"incident_column": "RetconIncidentId"
	}`)
	cfg, err := decodeReversalConfig(raw)
	if err != nil {
		t.Fatalf("decodeReversalConfig: %v", err)
	}
	if cfg.EffectiveMode() != ReversalModeRow ||
		!reflect.DeepEqual(cfg.NegateColumns, []string{"Amount"}) ||
		cfg.KeyColumns["EntryId"] != ReversalKeyGenerateUUID ||
		cfg.KeyColumns["PostedAt"] != ReversalKeyCommitTimestamp ||
		cfg.SetColumns["EntryType"] != "REVERSAL" ||
		cfg.ReferenceColumn != "ReversesEntryId" ||
		cfg.IncidentColumn != "RetconIncidentId" {
		t.Fatalf("unexpected decoded ReversalConfig: %+v", cfg)
	}
}
