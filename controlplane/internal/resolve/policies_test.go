package resolve

import (
	"encoding/json"
	"fmt"
	"math"
	"reflect"
	"testing"
	"time"

	"cloud.google.com/go/spanner"
	sppb "cloud.google.com/go/spanner/apiv1/spannerpb"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/types/known/structpb"

	"github.com/KiarashAhmadi/spanner-swarm-retcon/controlplane/internal/escrow"
	"github.com/KiarashAhmadi/spanner-swarm-retcon/controlplane/internal/store"
)

func mustNumericCV(t *testing.T, raw string) ColumnValue {
	t.Helper()
	cv, err := NewNumericColumnValue(raw)
	if err != nil {
		t.Fatalf("NewNumericColumnValue(%q): %v", raw, err)
	}
	return cv
}

func nullGenericCV(code sppb.TypeCode) ColumnValue {
	gcv := spanner.GenericColumnValue{
		Type:  &sppb.Type{Code: code},
		Value: structpb.NewNullValue(),
	}
	cv, _ := ColumnValueFromGeneric(gcv)
	return cv
}

func snapOf(cols map[string]ColumnValue) *RowSnapshot {
	return &RowSnapshot{Columns: cols}
}

func TestM7_1_ExactArithmeticAndCheckViolationDetection(t *testing.T) {
	// INT64 negate
	negI, err := NegateColumnValue(NewInt64ColumnValue(42))
	if err != nil || negI.Display != int64(-42) {
		t.Fatalf("NegateColumnValue(42) = (%+v, %v), want -42", negI, err)
	}
	negZero, err := NegateColumnValue(NewInt64ColumnValue(0))
	if err != nil || negZero.Display != int64(0) {
		t.Fatalf("NegateColumnValue(0) = (%+v, %v), want 0", negZero, err)
	}
	if _, err := NegateColumnValue(NewInt64ColumnValue(math.MinInt64)); err == nil {
		t.Fatal("expected overflow error negating MinInt64")
	}

	// NUMERIC negate (exact arbitrary precision, no float rounding)
	negN, err := NegateColumnValue(mustNumericCV(t, "123456789.012345678"))
	if err != nil || negN.Display != "-123456789.012345678" {
		t.Fatalf("NegateColumnValue(NUMERIC) = (%+v, %v)", negN, err)
	}
	negNZero, err := NegateColumnValue(mustNumericCV(t, "0.00"))
	if err != nil || negNZero.Display != "0" {
		t.Fatalf("NegateColumnValue(0.00) = (%+v, %v), want 0", negNZero, err)
	}

	// NULL and unsupported types rejected
	if _, err := NegateColumnValue(nullGenericCV(sppb.TypeCode_NUMERIC)); err == nil {
		t.Fatal("expected error negating NULL NUMERIC")
	}
	if _, err := NegateColumnValue(NewColumnValue("not-a-number")); err == nil {
		t.Fatal("expected error negating STRING")
	}

	// INT64 multi-commit delta subtraction:
	// base=100, poison1: 100->70 (-30), healthy1: 70->120 (+50), poison2: 120->110 (-10), current=135 (+25)
	// result = 135 - ((-30) + (-10)) = 175
	gotI, err := SubtractPoisonDeltas(NewInt64ColumnValue(135), []DeltaPair{
		{Before: NewInt64ColumnValue(100), After: NewInt64ColumnValue(70)},
		{Before: NewInt64ColumnValue(120), After: NewInt64ColumnValue(110)},
	})
	if err != nil || gotI.Display != int64(175) {
		t.Fatalf("SubtractPoisonDeltas(INT64) = (%+v, %v), want 175", gotI, err)
	}

	// NUMERIC multi-commit delta subtraction:
	// base=100.00, poison: 100.00->69.75 (-30.25), healthy: +50.10 -> current=119.85
	// result = 119.85 - (-30.25) = 150.1
	gotN, err := SubtractPoisonDeltas(mustNumericCV(t, "119.85"), []DeltaPair{
		{Before: mustNumericCV(t, "100.00"), After: mustNumericCV(t, "69.75")},
	})
	if err != nil || gotN.Display != "150.1" {
		t.Fatalf("SubtractPoisonDeltas(NUMERIC) = (%+v, %v), want 150.1", gotN, err)
	}

	// NULL in delta pair rejected
	if _, err := SubtractPoisonDeltas(mustNumericCV(t, "10"), []DeltaPair{
		{Before: nullGenericCV(sppb.TypeCode_NUMERIC), After: mustNumericCV(t, "5")},
	}); err == nil {
		t.Fatal("expected error on NULL delta before")
	}

	// IsCheckConstraintViolation matches real Spanner OutOfRange Check constraint error
	realErr := status.Error(codes.OutOfRange, "Check constraint `Accounts`.`BalanceNonNeg` is violated for key (acc-1)")
	if !IsCheckConstraintViolation(realErr) {
		t.Fatalf("IsCheckConstraintViolation(%v) = false, want true", realErr)
	}
	wrappedErr := fmt.Errorf("commit failed: %w", realErr)
	if !IsCheckConstraintViolation(wrappedErr) {
		t.Fatalf("IsCheckConstraintViolation(wrapped) = false, want true")
	}
	retentionErr := status.Error(codes.OutOfRange, "Specified start_timestamp is too far in the past")
	if IsCheckConstraintViolation(retentionErr) {
		t.Fatalf("IsCheckConstraintViolation(retention) = true, want false")
	}
	if IsCheckConstraintViolation(status.Error(codes.NotFound, "Check constraint")) {
		t.Fatal("IsCheckConstraintViolation(NotFound) = true, want false")
	}
}

// TestM7_1_I6_I7_I12_PlanRow_AllPolicies verifies every row of the M7.1 per-table
// recovery policy decision table (MVCC_RESTORE, APPEND_REVERSAL, DELTA_RECONCILE,
// REVIEW_ALWAYS, READ_ONLY_TRACKED), including D21 additive delta reconciliation,
// D22 reversal semantics, SummarizePlan counts, and batch isolation.
func TestM7_1_I6_I7_I12_PlanRow_AllPolicies(t *testing.T) {
	t1 := time.Date(2026, 6, 1, 12, 0, 0, 0, time.UTC)
	t2 := t1.Add(10 * time.Second)

	t.Run("APPEND_REVERSAL_clean_insert_plans_REVERSE", func(t *testing.T) {
		row := snapOf(map[string]ColumnValue{
			"EntryId": NewColumnValue("e1"),
			"Amount":  mustNumericCV(t, "25.50"),
		})
		p := PlanRow(RowHistory{
			TableName: "LedgerEntries",
			RowKey:    `["e1"]`,
			PKColumns: []string{"EntryId"},
			Policy:    store.TablePolicy{TableName: "LedgerEntries", Policy: store.PolicyAppendReversal},
			Commits:   []CommitSnapshots{{CommitTs: t1, Before: nil, After: row}},
			Current:   row,
		})
		if p.Action != PlanReverse || p.Policy != store.PolicyAppendReversal {
			t.Fatalf("got action=%s policy=%s, want REVERSE/APPEND_REVERSAL", p.Action, p.Policy)
		}
		if p.AfterImage["Amount"] != "25.5" {
			t.Fatalf("APPEND_REVERSAL must leave poisoned row AfterImage unchanged, got %+v", p.AfterImage)
		}
	})

	t.Run("APPEND_REVERSAL_edited_insert_plans_EDITED_INSERT_review", func(t *testing.T) {
		inserted := snapOf(map[string]ColumnValue{"EntryId": NewColumnValue("e1"), "Memo": NewColumnValue("bad")})
		edited := snapOf(map[string]ColumnValue{"EntryId": NewColumnValue("e1"), "Memo": NewColumnValue("edited")})
		p := PlanRow(RowHistory{
			TableName: "LedgerEntries",
			RowKey:    `["e1"]`,
			PKColumns: []string{"EntryId"},
			Policy:    store.TablePolicy{TableName: "LedgerEntries", Policy: store.PolicyAppendReversal},
			Commits:   []CommitSnapshots{{CommitTs: t1, Before: nil, After: inserted}},
			Current:   edited,
		})
		if p.Action != PlanReview || p.ReviewReason != ReviewEditedInsert {
			t.Fatalf("got (%s, %s), want (REVIEW, EDITED_INSERT)", p.Action, p.ReviewReason)
		}
	})

	t.Run("APPEND_REVERSAL_update_existing_plans_POLICY_REVIEW", func(t *testing.T) {
		before := snapOf(map[string]ColumnValue{"EntryId": NewColumnValue("e1"), "Amount": mustNumericCV(t, "10")})
		after := snapOf(map[string]ColumnValue{"EntryId": NewColumnValue("e1"), "Amount": mustNumericCV(t, "99")})
		p := PlanRow(RowHistory{
			TableName: "LedgerEntries",
			RowKey:    `["e1"]`,
			PKColumns: []string{"EntryId"},
			Policy:    store.TablePolicy{TableName: "LedgerEntries", Policy: store.PolicyAppendReversal},
			Commits:   []CommitSnapshots{{CommitTs: t1, Before: before, After: after}},
			Current:   after,
		})
		if p.Action != PlanReview || p.ReviewReason != ReviewPolicyReview {
			t.Fatalf("got (%s, %s), want (REVIEW, POLICY_REVIEW)", p.Action, p.ReviewReason)
		}
	})

	t.Run("APPEND_REVERSAL_delete_existing_plans_POLICY_REVIEW", func(t *testing.T) {
		before := snapOf(map[string]ColumnValue{"EntryId": NewColumnValue("e1"), "Amount": mustNumericCV(t, "10")})
		p := PlanRow(RowHistory{
			TableName: "LedgerEntries",
			RowKey:    `["e1"]`,
			PKColumns: []string{"EntryId"},
			Policy:    store.TablePolicy{TableName: "LedgerEntries", Policy: store.PolicyAppendReversal},
			Commits:   []CommitSnapshots{{CommitTs: t1, Before: before, After: nil}},
			Current:   nil,
		})
		if p.Action != PlanReview || p.ReviewReason != ReviewPolicyReview {
			t.Fatalf("got (%s, %s), want (REVIEW, POLICY_REVIEW)", p.Action, p.ReviewReason)
		}
	})

	t.Run("DELTA_RECONCILE_delta_only_with_concurrent_healthy_write", func(t *testing.T) {
		before := snapOf(map[string]ColumnValue{"AccountId": NewColumnValue("a1"), "Balance": mustNumericCV(t, "100.00"), "Status": NewColumnValue("ACTIVE")})
		after := snapOf(map[string]ColumnValue{"AccountId": NewColumnValue("a1"), "Balance": mustNumericCV(t, "70.00"), "Status": NewColumnValue("ACTIVE")})
		current := snapOf(map[string]ColumnValue{"AccountId": NewColumnValue("a1"), "Balance": mustNumericCV(t, "120.00"), "Status": NewColumnValue("ACTIVE")})
		p := PlanRow(RowHistory{
			TableName: "Accounts",
			RowKey:    `["a1"]`,
			PKColumns: []string{"AccountId"},
			Policy: store.TablePolicy{
				TableName:    "Accounts",
				Policy:       store.PolicyDeltaReconcile,
				DeltaColumns: []string{"Balance"},
			},
			Commits: []CommitSnapshots{{CommitTs: t1, Before: before, After: after}},
			Current: current,
		})
		if p.Action != PlanReconcile {
			t.Fatalf("got action=%s reason=%s, want RECONCILE", p.Action, p.ReviewReason)
		}
		if got := p.RestoreValues["Balance"].Display; got != "150" {
			t.Fatalf("reconciled Balance = %v, want 150", got)
		}
		if p.AfterImage["Balance"] != "150" {
			t.Fatalf("AfterImage Balance = %v, want 150", p.AfterImage["Balance"])
		}
	})

	t.Run("DELTA_RECONCILE_delta_plus_non_overlapping_other_column", func(t *testing.T) {
		// Poison changed Balance (100 -> 80) AND RiskNote ("ok" -> "bad").
		// Healthy write changed Balance (80 -> 130) AND Status ("ACTIVE" -> "VIP").
		// Non-delta overlap is empty ({RiskNote} ∩ {Status} == ∅), so RECONCILE sets Balance=150, RiskNote="ok", keeping Status="VIP".
		before := snapOf(map[string]ColumnValue{
			"AccountId": NewColumnValue("a1"),
			"Balance":   NewInt64ColumnValue(100),
			"RiskNote":  NewColumnValue("ok"),
			"Status":    NewColumnValue("ACTIVE"),
		})
		after := snapOf(map[string]ColumnValue{
			"AccountId": NewColumnValue("a1"),
			"Balance":   NewInt64ColumnValue(80),
			"RiskNote":  NewColumnValue("bad"),
			"Status":    NewColumnValue("ACTIVE"),
		})
		current := snapOf(map[string]ColumnValue{
			"AccountId": NewColumnValue("a1"),
			"Balance":   NewInt64ColumnValue(130),
			"RiskNote":  NewColumnValue("bad"),
			"Status":    NewColumnValue("VIP"),
		})
		p := PlanRow(RowHistory{
			TableName: "Accounts",
			RowKey:    `["a1"]`,
			PKColumns: []string{"AccountId"},
			Policy: store.TablePolicy{
				TableName:    "Accounts",
				Policy:       store.PolicyDeltaReconcile,
				DeltaColumns: []string{"Balance"},
			},
			Commits: []CommitSnapshots{{CommitTs: t1, Before: before, After: after}},
			Current: current,
		})
		if p.Action != PlanReconcile {
			t.Fatalf("got action=%s reason=%s, want RECONCILE", p.Action, p.ReviewReason)
		}
		if p.RestoreValues["Balance"].Display != int64(150) || p.RestoreValues["RiskNote"].Display != "ok" {
			t.Fatalf("unexpected RestoreValues: %+v", p.RestoreValues)
		}
		if p.AfterImage["Status"] != "VIP" {
			t.Fatalf("healthy non-delta Status not preserved: %+v", p.AfterImage)
		}
	})

	t.Run("DELTA_RECONCILE_other_column_overlap_routes_whole_row_to_REVIEW", func(t *testing.T) {
		before := snapOf(map[string]ColumnValue{
			"AccountId": NewColumnValue("a1"),
			"Balance":   NewInt64ColumnValue(100),
			"RiskNote":  NewColumnValue("ok"),
		})
		after := snapOf(map[string]ColumnValue{
			"AccountId": NewColumnValue("a1"),
			"Balance":   NewInt64ColumnValue(80),
			"RiskNote":  NewColumnValue("poison"),
		})
		current := snapOf(map[string]ColumnValue{
			"AccountId": NewColumnValue("a1"),
			"Balance":   NewInt64ColumnValue(130),
			"RiskNote":  NewColumnValue("human-override"),
		})
		p := PlanRow(RowHistory{
			TableName: "Accounts",
			RowKey:    `["a1"]`,
			PKColumns: []string{"AccountId"},
			Policy: store.TablePolicy{
				TableName:    "Accounts",
				Policy:       store.PolicyDeltaReconcile,
				DeltaColumns: []string{"Balance"},
			},
			Commits: []CommitSnapshots{{CommitTs: t1, Before: before, After: after}},
			Current: current,
		})
		if p.Action != PlanReview || p.ReviewReason != ReviewOverlap || !reflect.DeepEqual(p.ConflictColumns, []string{"RiskNote"}) {
			t.Fatalf("got (%s, %s, %v), want (REVIEW, OVERLAP, [RiskNote])", p.Action, p.ReviewReason, p.ConflictColumns)
		}
	})

	t.Run("DELTA_RECONCILE_base_absent_falls_back_to_MVCC_DELETE", func(t *testing.T) {
		inserted := snapOf(map[string]ColumnValue{"AccountId": NewColumnValue("a1"), "Balance": NewInt64ColumnValue(50)})
		p := PlanRow(RowHistory{
			TableName: "Accounts",
			RowKey:    `["a1"]`,
			PKColumns: []string{"AccountId"},
			Policy: store.TablePolicy{
				TableName:    "Accounts",
				Policy:       store.PolicyDeltaReconcile,
				DeltaColumns: []string{"Balance"},
			},
			Commits: []CommitSnapshots{{CommitTs: t1, Before: nil, After: inserted}},
			Current: inserted,
		})
		if p.Action != PlanDelete {
			t.Fatalf("got action=%s, want DELETE (MVCC fallback)", p.Action)
		}
	})

	t.Run("DELTA_RECONCILE_NULL_delta_column_routes_to_REVIEW", func(t *testing.T) {
		before := snapOf(map[string]ColumnValue{"AccountId": NewColumnValue("a1"), "Balance": nullGenericCV(sppb.TypeCode_INT64)})
		after := snapOf(map[string]ColumnValue{"AccountId": NewColumnValue("a1"), "Balance": NewInt64ColumnValue(50)})
		p := PlanRow(RowHistory{
			TableName: "Accounts",
			RowKey:    `["a1"]`,
			PKColumns: []string{"AccountId"},
			Policy: store.TablePolicy{
				TableName:    "Accounts",
				Policy:       store.PolicyDeltaReconcile,
				DeltaColumns: []string{"Balance"},
			},
			Commits: []CommitSnapshots{{CommitTs: t1, Before: before, After: after}},
			Current: after,
		})
		if p.Action != PlanReview {
			t.Fatalf("got action=%s, want REVIEW when delta column was NULL", p.Action)
		}
	})

	t.Run("DELTA_RECONCILE_multi_commit_with_healthy_interleaved", func(t *testing.T) {
		s0 := snapOf(map[string]ColumnValue{"AccountId": NewColumnValue("a1"), "Balance": NewInt64ColumnValue(100)})
		s1 := snapOf(map[string]ColumnValue{"AccountId": NewColumnValue("a1"), "Balance": NewInt64ColumnValue(70)})
		s2b := snapOf(map[string]ColumnValue{"AccountId": NewColumnValue("a1"), "Balance": NewInt64ColumnValue(120)})
		s2a := snapOf(map[string]ColumnValue{"AccountId": NewColumnValue("a1"), "Balance": NewInt64ColumnValue(110)})
		cur := snapOf(map[string]ColumnValue{"AccountId": NewColumnValue("a1"), "Balance": NewInt64ColumnValue(135)})
		p := PlanRow(RowHistory{
			TableName: "Accounts",
			RowKey:    `["a1"]`,
			PKColumns: []string{"AccountId"},
			Policy: store.TablePolicy{
				TableName:    "Accounts",
				Policy:       store.PolicyDeltaReconcile,
				DeltaColumns: []string{"Balance"},
			},
			Commits: []CommitSnapshots{
				{CommitTs: t1, Before: s0, After: s1},
				{CommitTs: t2, Before: s2b, After: s2a},
			},
			Current: cur,
		})
		if p.Action != PlanReconcile || p.RestoreValues["Balance"].Display != int64(175) {
			t.Fatalf("got action=%s balance=%v, want RECONCILE/175", p.Action, p.RestoreValues["Balance"].Display)
		}
	})

	t.Run("REVIEW_ALWAYS_with_undo_vs_noop", func(t *testing.T) {
		before := snapOf(map[string]ColumnValue{"Id": NewColumnValue("1"), "Val": NewColumnValue("a")})
		after := snapOf(map[string]ColumnValue{"Id": NewColumnValue("1"), "Val": NewColumnValue("b")})
		pol := store.TablePolicy{TableName: "Audit", Policy: store.PolicyReviewAlways}

		pUndo := PlanRow(RowHistory{
			TableName: "Audit",
			RowKey:    `["1"]`,
			PKColumns: []string{"Id"},
			Policy:    pol,
			Commits:   []CommitSnapshots{{CommitTs: t1, Before: before, After: after}},
			Current:   after,
		})
		if pUndo.Action != PlanReview || pUndo.ReviewReason != ReviewPolicyReview {
			t.Fatalf("REVIEW_ALWAYS undo got (%s, %s), want (REVIEW, POLICY_REVIEW)", pUndo.Action, pUndo.ReviewReason)
		}

		// No-op write (before == after == current) closes without a review item.
		pNoop := PlanRow(RowHistory{
			TableName: "Audit",
			RowKey:    `["1"]`,
			PKColumns: []string{"Id"},
			Policy:    pol,
			Commits:   []CommitSnapshots{{CommitTs: t1, Before: before, After: before}},
			Current:   before,
		})
		if pNoop.Action != PlanNoop {
			t.Fatalf("REVIEW_ALWAYS noop got %s, want NOOP", pNoop.Action)
		}
	})

	t.Run("READ_ONLY_TRACKED_always_routes_to_POLICY_REVIEW", func(t *testing.T) {
		before := snapOf(map[string]ColumnValue{"Id": NewColumnValue("1"), "Val": NewColumnValue("a")})
		p := PlanRow(RowHistory{
			TableName: "Rates",
			RowKey:    `["1"]`,
			PKColumns: []string{"Id"},
			Policy:    store.TablePolicy{TableName: "Rates", Policy: store.PolicyReadOnlyTracked},
			Commits:   []CommitSnapshots{{CommitTs: t1, Before: before, After: before}},
			Current:   before,
		})
		if p.Action != PlanReview || p.ReviewReason != ReviewPolicyReview {
			t.Fatalf("READ_ONLY_TRACKED got (%s, %s), want (REVIEW, POLICY_REVIEW)", p.Action, p.ReviewReason)
		}
	})

	t.Run("SummarizePlan_counts_reverse_and_reconcile", func(t *testing.T) {
		s := SummarizePlan([]RowPlan{
			{Action: PlanReverse},
			{Action: PlanReverse},
			{Action: PlanReconcile},
			{Action: PlanReview},
		}, nil)
		if s.RowsToReverse != 2 || s.RowsToReconcile != 1 || s.ReviewsRequired != 1 {
			t.Fatalf("SummarizePlan = %+v, want reverse=2 reconcile=1 review=1", s)
		}
	})

	t.Run("PlanTopologicalBatches_isolates_REVERSE_and_RECONCILE", func(t *testing.T) {
		batches := PlanTopologicalBatches(nil, []TopoItem{
			{Index: 0, TableName: "A", RowKey: `["1"]`, Action: PlanRestore},
			{Index: 1, TableName: "A", RowKey: `["2"]`, Action: PlanReconcile},
			{Index: 2, TableName: "A", RowKey: `["3"]`, Action: PlanReverse},
			{Index: 3, TableName: "A", RowKey: `["4"]`, Action: PlanRestore},
		}, 25)
		if len(batches) != 4 {
			t.Fatalf("expected 4 batches isolating REVERSE and RECONCILE, got %d: %+v", len(batches), batches)
		}
		if batches[1][0].Action != PlanReconcile || batches[2][0].Action != PlanReverse {
			t.Fatalf("unexpected isolated batch order: %+v", batches)
		}
	})
}

// TestI9_ReversalModeAction_HoldRulesAndApproval verifies offline that
// APPEND_REVERSAL mode="ACTION" evaluates HoldRules via escrow.EvaluateHoldRules:
// HoldUntil uses the evaluated hold, and when approval is required the action is
// inserted with ApprovalStatus='REQUIRED' and no retcon_ActionQueue Send
// mutation is emitted (F4, I9).
func TestI9_ReversalModeAction_HoldRulesAndApproval(t *testing.T) {
	now := time.Date(2026, 6, 1, 12, 0, 0, 0, time.UTC)
	tbl := store.Table{
		Name: "ExternalLedger",
		PrimaryKey: []store.Column{
			{Name: "EntryId", BaseType: "STRING", IsPrimaryKey: true},
		},
		Policy: store.TablePolicy{
			TableName: "ExternalLedger",
			Policy:    store.PolicyAppendReversal,
			ReversalConfig: &store.ReversalConfig{
				Mode:       store.ReversalModeAction,
				ActionType: "ledger.reverse",
			},
		},
	}

	rules, err := escrow.ParseHoldRules(json.RawMessage(`[
		{"path":"original_row.Amount","op":">=","value":1000,"hold_seconds":3600,"require_approval":true},
		{"path":"original_row.Amount","op":">=","value":500,"hold_seconds":300,"require_approval":false}
	]`))
	if err != nil {
		t.Fatalf("ParseHoldRules: %v", err)
	}
	hp := escrowHoldPolicy{holdSeconds: 60, holdRules: rules}

	t.Run("approval_required_sets_REQUIRED_and_omits_queue_send", func(t *testing.T) {
		snap := snapOf(map[string]ColumnValue{
			"EntryId": NewColumnValue("e1"),
			"Amount":  NewInt64ColumnValue(2500),
		})
		display := snapshotToDisplay(snap, buildIgnoredSet(nil))
		spec, err := planReversalAction("inc-1", tbl, `["e1"]`, display, now, hp)
		if err != nil {
			t.Fatalf("planReversalAction: %v", err)
		}
		if !spec.requireApproval {
			t.Fatal("expected requireApproval=true for Amount=2500")
		}
		if want := now.Add(3600 * time.Second); !spec.holdUntil.Equal(want) {
			t.Fatalf("holdUntil = %v, want %v", spec.holdUntil, want)
		}

		rev, err := buildReversalMutations("inc-1", "step-1", tbl, `["e1"]`, spanner.Key{"e1"}, snap, display, now, hp)
		if err != nil {
			t.Fatalf("buildReversalMutations: %v", err)
		}
		if len(rev.metaMuts) != 1 {
			t.Fatalf("expected exactly 1 meta mutation (Actions insert only, no QueueAction Send), got %d", len(rev.metaMuts))
		}
		raw := fmt.Sprintf("%+v", rev.metaMuts[0])
		if !containsAll(raw, []string{store.TableActions, "ApprovalStatus", escrow.ApprovalStatusRequired}) {
			t.Fatalf("expected Actions insert with ApprovalStatus=REQUIRED, got: %s", raw)
		}
	})

	t.Run("extended_hold_without_approval_queues_with_evaluated_hold", func(t *testing.T) {
		snap := snapOf(map[string]ColumnValue{
			"EntryId": NewColumnValue("e2"),
			"Amount":  NewInt64ColumnValue(750),
		})
		display := snapshotToDisplay(snap, buildIgnoredSet(nil))
		spec, err := planReversalAction("inc-1", tbl, `["e2"]`, display, now, hp)
		if err != nil {
			t.Fatalf("planReversalAction: %v", err)
		}
		if spec.requireApproval {
			t.Fatal("expected requireApproval=false for Amount=750")
		}
		if want := now.Add(300 * time.Second); !spec.holdUntil.Equal(want) {
			t.Fatalf("holdUntil = %v, want %v", spec.holdUntil, want)
		}

		rev, err := buildReversalMutations("inc-1", "step-2", tbl, `["e2"]`, spanner.Key{"e2"}, snap, display, now, hp)
		if err != nil {
			t.Fatalf("buildReversalMutations: %v", err)
		}
		if len(rev.metaMuts) != 2 {
			t.Fatalf("expected 2 meta mutations (Actions insert + QueueAction Send), got %d", len(rev.metaMuts))
		}
		actRaw := fmt.Sprintf("%+v", rev.metaMuts[0])
		if containsAll(actRaw, []string{escrow.ApprovalStatusRequired}) {
			t.Fatalf("did not expect ApprovalStatus=REQUIRED for non-approval action: %s", actRaw)
		}
		qRaw := fmt.Sprintf("%+v", rev.metaMuts[1])
		if !containsAll(qRaw, []string{store.QueueAction}) {
			t.Fatalf("expected retcon_ActionQueue Send mutation, got: %s", qRaw)
		}
	})

	t.Run("no_rule_match_uses_base_hold_and_queues", func(t *testing.T) {
		snap := snapOf(map[string]ColumnValue{
			"EntryId": NewColumnValue("e3"),
			"Amount":  NewInt64ColumnValue(100),
		})
		display := snapshotToDisplay(snap, buildIgnoredSet(nil))
		spec, err := planReversalAction("inc-1", tbl, `["e3"]`, display, now, hp)
		if err != nil {
			t.Fatalf("planReversalAction: %v", err)
		}
		if spec.requireApproval {
			t.Fatal("expected requireApproval=false for Amount=100")
		}
		if want := now.Add(60 * time.Second); !spec.holdUntil.Equal(want) {
			t.Fatalf("holdUntil = %v, want %v", spec.holdUntil, want)
		}

		rev, err := buildReversalMutations("inc-1", "step-3", tbl, `["e3"]`, spanner.Key{"e3"}, snap, display, now, hp)
		if err != nil {
			t.Fatalf("buildReversalMutations: %v", err)
		}
		if len(rev.metaMuts) != 2 {
			t.Fatalf("expected 2 meta mutations (Actions insert + QueueAction Send), got %d", len(rev.metaMuts))
		}
	})
}

func containsAll(haystack string, needles []string) bool {
	for _, n := range needles {
		found := false
		for i := 0; i+len(n) <= len(haystack); i++ {
			if haystack[i:i+len(n)] == n {
				found = true
				break
			}
		}
		if !found {
			return false
		}
	}
	return true
}
