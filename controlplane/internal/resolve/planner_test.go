package resolve

import (
	"reflect"
	"testing"
	"time"
)

func snap(kv map[string]any) *RowSnapshot {
	if kv == nil {
		return nil
	}
	cols := make(map[string]ColumnValue, len(kv))
	for k, v := range kv {
		cols[k] = NewColumnValue(v)
	}
	return &RowSnapshot{Columns: cols}
}

func TestI6_I7_I12_PlanRow_AllCases(t *testing.T) {
	t0 := time.Date(2026, 12, 25, 10, 0, 0, 0, time.UTC)
	t1 := t0.Add(time.Second)
	t2 := t0.Add(2 * time.Second)

	tests := []struct {
		name            string
		history         RowHistory
		wantAction      PlanAction
		wantReason      ReviewReason
		wantPoisonCols  []string
		wantHealthyCols []string
		wantConflicts   []string
		wantRestoreKeys []string
		wantAfter       map[string]any
	}{
		{
			name: "poison_insert_no_healthy_edit_deletes_row",
			history: RowHistory{
				TableName: "Refunds",
				RowKey:    `["r1"]`,
				PKColumns: []string{"RefundId"},
				Commits: []CommitSnapshots{
					{
						CommitTs: t1,
						Before:   nil,
						After:    snap(map[string]any{"RefundId": "r1", "AmountCents": int64(5000), "Status": "ISSUED", ColRetconStepID: "s1"}),
					},
				},
				Current: snap(map[string]any{"RefundId": "r1", "AmountCents": int64(5000), "Status": "ISSUED", ColRetconStepID: "s1"}),
			},
			wantAction:     PlanDelete,
			wantPoisonCols: []string{"AmountCents", "RefundId", "Status"},
		},
		{
			name: "poison_insert_with_healthy_edit_routes_to_edited_insert_review",
			history: RowHistory{
				TableName: "Tickets",
				RowKey:    `["t1"]`,
				PKColumns: []string{"TicketId"},
				Commits: []CommitSnapshots{
					{
						CommitTs: t1,
						Before:   nil,
						After:    snap(map[string]any{"TicketId": "t1", "Status": "OPEN", "Resolution": ""}),
					},
				},
				Current: snap(map[string]any{"TicketId": "t1", "Status": "OPEN", "Resolution": "human added note"}),
			},
			wantAction:      PlanReview,
			wantReason:      ReviewEditedInsert,
			wantPoisonCols:  []string{"Resolution", "Status", "TicketId"},
			wantHealthyCols: []string{"Resolution"},
			wantConflicts:   []string{"Resolution"},
		},
		{
			name: "poison_insert_deleted_by_healthy_write_is_noop",
			history: RowHistory{
				TableName: "Refunds",
				RowKey:    `["r2"]`,
				PKColumns: []string{"RefundId"},
				Commits: []CommitSnapshots{
					{
						CommitTs: t1,
						Before:   nil,
						After:    snap(map[string]any{"RefundId": "r2", "Status": "ISSUED"}),
					},
				},
				Current: nil,
			},
			wantAction:      PlanNoop,
			wantPoisonCols:  []string{"RefundId", "Status"},
			wantHealthyCols: []string{"RefundId", "Status"},
		},
		{
			name: "poison_update_no_healthy_edit_restores_exact_base",
			history: RowHistory{
				TableName: "Customers",
				RowKey:    `["c42"]`,
				PKColumns: []string{"CustomerId"},
				Commits: []CommitSnapshots{
					{
						CommitTs: t1,
						Before:   snap(map[string]any{"CustomerId": "c42", "Tier": "STANDARD", "Notes": "ok", ColRetconStepID: "seed"}),
						After:    snap(map[string]any{"CustomerId": "c42", "Tier": "VIP", "Notes": "ok", ColRetconStepID: "poison1"}),
					},
				},
				Current: snap(map[string]any{"CustomerId": "c42", "Tier": "VIP", "Notes": "ok", ColRetconStepID: "poison1"}),
			},
			wantAction:      PlanRestore,
			wantPoisonCols:  []string{"Tier"},
			wantRestoreKeys: []string{"Tier"},
			wantAfter:       map[string]any{"CustomerId": "c42", "Tier": "STANDARD", "Notes": "ok"},
		},
		{
			name: "poison_delete_still_absent_reinserts_base",
			history: RowHistory{
				TableName: "Customers",
				RowKey:    `["c99"]`,
				PKColumns: []string{"CustomerId"},
				Commits: []CommitSnapshots{
					{
						CommitTs: t1,
						Before:   snap(map[string]any{"CustomerId": "c99", "Tier": "STANDARD", "Notes": "keep me"}),
						After:    nil,
					},
				},
				Current: nil,
			},
			wantAction:      PlanReinsert,
			wantPoisonCols:  []string{"CustomerId", "Notes", "Tier"},
			wantRestoreKeys: []string{"CustomerId", "Notes", "Tier"},
			wantAfter:       map[string]any{"CustomerId": "c99", "Tier": "STANDARD", "Notes": "keep me"},
		},
		{
			name: "poison_update_then_healthy_delete_leaves_deleted",
			history: RowHistory{
				TableName: "Customers",
				RowKey:    `["c77"]`,
				PKColumns: []string{"CustomerId"},
				Commits: []CommitSnapshots{
					{
						CommitTs: t1,
						Before:   snap(map[string]any{"CustomerId": "c77", "Tier": "STANDARD"}),
						After:    snap(map[string]any{"CustomerId": "c77", "Tier": "VIP"}),
					},
				},
				Current: nil,
			},
			wantAction:      PlanNoop,
			wantPoisonCols:  []string{"Tier"},
			wantHealthyCols: []string{"CustomerId", "Tier"},
		},
		{
			name: "non_overlapping_healthy_edit_merges_cleanly_I7",
			history: RowHistory{
				TableName: "Customers",
				RowKey:    `["c42"]`,
				PKColumns: []string{"CustomerId"},
				Commits: []CommitSnapshots{
					{
						CommitTs: t1,
						Before:   snap(map[string]any{"CustomerId": "c42", "Tier": "STANDARD", "Notes": "orig", "Email": "a@example.com"}),
						After:    snap(map[string]any{"CustomerId": "c42", "Tier": "VIP", "Notes": "orig", "Email": "a@example.com"}),
					},
				},
				Current: snap(map[string]any{"CustomerId": "c42", "Tier": "VIP", "Notes": "human edited note", "Email": "a@example.com"}),
			},
			wantAction:      PlanMerge,
			wantPoisonCols:  []string{"Tier"},
			wantHealthyCols: []string{"Notes"},
			wantRestoreKeys: []string{"Tier"},
			wantAfter:       map[string]any{"CustomerId": "c42", "Tier": "STANDARD", "Notes": "human edited note", "Email": "a@example.com"},
		},
		{
			name: "overlapping_healthy_edit_routes_to_overlap_review_I7",
			history: RowHistory{
				TableName: "Customers",
				RowKey:    `["c42"]`,
				PKColumns: []string{"CustomerId"},
				Commits: []CommitSnapshots{
					{
						CommitTs: t1,
						Before:   snap(map[string]any{"CustomerId": "c42", "Tier": "STANDARD", "Notes": "orig"}),
						After:    snap(map[string]any{"CustomerId": "c42", "Tier": "VIP", "Notes": "orig"}),
					},
				},
				Current: snap(map[string]any{"CustomerId": "c42", "Tier": "GOLD", "Notes": "human verified"}),
			},
			wantAction:      PlanReview,
			wantReason:      ReviewOverlap,
			wantPoisonCols:  []string{"Tier"},
			wantHealthyCols: []string{"Notes", "Tier"},
			wantConflicts:   []string{"Tier"},
		},
		{
			name: "multiple_contaminated_writes_with_interleaved_non_overlapping_healthy_edit_D9_I7",
			history: RowHistory{
				TableName: "Orders",
				RowKey:    `["o1"]`,
				PKColumns: []string{"OrderId"},
				Commits: []CommitSnapshots{
					// Intentionally pass out of order to verify planner sorts by CommitTs.
					{
						CommitTs: t2,
						Before:   snap(map[string]any{"OrderId": "o1", "DiscountPct": int64(50), "Status": "PAID", "AmountCents": int64(1000)}),
						After:    snap(map[string]any{"OrderId": "o1", "DiscountPct": int64(50), "Status": "REFUNDED", "AmountCents": int64(1000)}),
					},
					{
						CommitTs: t1,
						Before:   snap(map[string]any{"OrderId": "o1", "DiscountPct": int64(0), "Status": "OPEN", "AmountCents": int64(1000)}),
						After:    snap(map[string]any{"OrderId": "o1", "DiscountPct": int64(50), "Status": "OPEN", "AmountCents": int64(1000)}),
					},
				},
				// Healthy edit changed Status between C1 and C2? No: here let's test healthy edit changed AmountCents between C1 and C2!
				Current: snap(map[string]any{"OrderId": "o1", "DiscountPct": int64(50), "Status": "REFUNDED", "AmountCents": int64(1000)}),
			},
			// Wait: between C1 (Status="OPEN") and C2.Before (Status="PAID"), healthy changed Status!
			// And C2 changed Status from "PAID" to "REFUNDED" -> OVERLAP on Status!
			wantAction:      PlanReview,
			wantReason:      ReviewOverlap,
			wantPoisonCols:  []string{"DiscountPct", "Status"},
			wantHealthyCols: []string{"Status"},
			wantConflicts:   []string{"Status"},
		},
		{
			name: "multiple_contaminated_writes_with_disjoint_interleaved_healthy_edit_merges_D9_I7",
			history: RowHistory{
				TableName: "Orders",
				RowKey:    `["o2"]`,
				PKColumns: []string{"OrderId"},
				Commits: []CommitSnapshots{
					{
						CommitTs: t1,
						Before:   snap(map[string]any{"OrderId": "o2", "DiscountPct": int64(0), "Status": "OPEN", "AmountCents": int64(1000)}),
						After:    snap(map[string]any{"OrderId": "o2", "DiscountPct": int64(50), "Status": "OPEN", "AmountCents": int64(1000)}),
					},
					{
						CommitTs: t2,
						Before:   snap(map[string]any{"OrderId": "o2", "DiscountPct": int64(50), "Status": "OPEN", "AmountCents": int64(2500)}),
						After:    snap(map[string]any{"OrderId": "o2", "DiscountPct": int64(50), "Status": "REFUNDED", "AmountCents": int64(2500)}),
					},
				},
				Current: snap(map[string]any{"OrderId": "o2", "DiscountPct": int64(50), "Status": "REFUNDED", "AmountCents": int64(2500)}),
			},
			wantAction:      PlanMerge,
			wantPoisonCols:  []string{"DiscountPct", "Status"},
			wantHealthyCols: []string{"AmountCents"},
			wantRestoreKeys: []string{"DiscountPct", "Status"},
			wantAfter:       map[string]any{"OrderId": "o2", "DiscountPct": int64(0), "Status": "OPEN", "AmountCents": int64(2500)},
		},
		{
			name: "tracking_and_generated_columns_ignored_in_diffs",
			history: RowHistory{
				TableName:      "Customers",
				RowKey:         `["c55"]`,
				PKColumns:      []string{"CustomerId"},
				IgnoredColumns: map[string]bool{"GeneratedHash": true},
				Commits: []CommitSnapshots{
					{
						CommitTs: t1,
						Before: snap(map[string]any{
							"CustomerId":      "c55",
							"Tier":            "STANDARD",
							"GeneratedHash":   "h1",
							ColRetconStepID:   "s0",
							ColRetconCommitTs: t0.String(),
						}),
						After: snap(map[string]any{
							"CustomerId":      "c55",
							"Tier":            "VIP",
							"GeneratedHash":   "h2",
							ColRetconStepID:   "s1",
							ColRetconCommitTs: t1.String(),
						}),
					},
				},
				Current: snap(map[string]any{
					"CustomerId":      "c55",
					"Tier":            "VIP",
					"GeneratedHash":   "h3",
					ColRetconStepID:   "s2",
					ColRetconCommitTs: t2.String(),
				}),
			},
			wantAction:      PlanRestore,
			wantPoisonCols:  []string{"Tier"},
			wantRestoreKeys: []string{"Tier"},
			wantAfter:       map[string]any{"CustomerId": "c55", "Tier": "STANDARD"},
		},
		{
			name: "retention_expired_routes_to_review",
			history: RowHistory{
				TableName:        "Customers",
				RowKey:           `["c_old"]`,
				PKColumns:        []string{"CustomerId"},
				RetentionExpired: true,
				Current:          snap(map[string]any{"CustomerId": "c_old", "Tier": "VIP"}),
			},
			wantAction: PlanReview,
			wantReason: ReviewRetentionExpired,
		},
		{
			name: "poison_delete_followed_by_healthy_reinsert_routes_to_overlap_review",
			history: RowHistory{
				TableName: "Customers",
				RowKey:    `["c_reins"]`,
				PKColumns: []string{"CustomerId"},
				Commits: []CommitSnapshots{
					{
						CommitTs: t1,
						Before:   snap(map[string]any{"CustomerId": "c_reins", "Tier": "STANDARD"}),
						After:    nil,
					},
				},
				Current: snap(map[string]any{"CustomerId": "c_reins", "Tier": "PRO"}),
			},
			wantAction:      PlanReview,
			wantReason:      ReviewOverlap,
			wantPoisonCols:  []string{"CustomerId", "Tier"},
			wantHealthyCols: []string{"CustomerId", "Tier"},
			wantConflicts:   []string{"CustomerId", "Tier"},
		},
		{
			name: "healthy_edit_before_poison_delete_routes_to_overlap_review_I7",
			history: RowHistory{
				TableName: "Customers",
				RowKey:    `["c_hdel"]`,
				PKColumns: []string{"CustomerId"},
				Commits: []CommitSnapshots{
					{
						CommitTs: t1,
						Before:   snap(map[string]any{"CustomerId": "c_hdel", "Tier": "STANDARD", "Notes": "old"}),
						After:    snap(map[string]any{"CustomerId": "c_hdel", "Tier": "VIP", "Notes": "old"}),
					},
					{
						CommitTs: t2,
						Before:   snap(map[string]any{"CustomerId": "c_hdel", "Tier": "VIP", "Notes": "important healthy edit"}),
						After:    nil,
					},
				},
				Current: nil,
			},
			wantAction:      PlanReview,
			wantReason:      ReviewOverlap,
			wantPoisonCols:  []string{"CustomerId", "Notes", "Tier"},
			wantHealthyCols: []string{"Notes"},
			wantConflicts:   []string{"Notes"},
		},
		{
			name: "rogue_direct_write_on_poisoned_column_caught_as_overlap_I7",
			history: RowHistory{
				TableName: "Customers",
				RowKey:    `["c_rogue"]`,
				PKColumns: []string{"CustomerId"},
				Commits: []CommitSnapshots{
					{
						CommitTs: t1,
						Before:   snap(map[string]any{"CustomerId": "c_rogue", "Tier": "STANDARD", ColRetconStepID: "s0"}),
						After:    snap(map[string]any{"CustomerId": "c_rogue", "Tier": "VIP", ColRetconStepID: "s1"}),
					},
				},
				// Rogue write kept RetconStepId="s1" but changed Tier directly in Spanner.
				Current: snap(map[string]any{"CustomerId": "c_rogue", "Tier": "ENTERPRISE", ColRetconStepID: "s1"}),
			},
			wantAction:      PlanReview,
			wantReason:      ReviewOverlap,
			wantPoisonCols:  []string{"Tier"},
			wantHealthyCols: []string{"Tier"},
			wantConflicts:   []string{"Tier"},
		},
		{
			name: "null_to_nonnull_and_back_diffs_correctly",
			history: RowHistory{
				TableName: "Tickets",
				RowKey:    `["t_null"]`,
				PKColumns: []string{"TicketId"},
				Commits: []CommitSnapshots{
					{
						CommitTs: t1,
						Before:   snap(map[string]any{"TicketId": "t_null", "Resolution": nil, "Status": "OPEN"}),
						After:    snap(map[string]any{"TicketId": "t_null", "Resolution": "fake resolved", "Status": "OPEN"}),
					},
				},
				Current: snap(map[string]any{"TicketId": "t_null", "Resolution": "fake resolved", "Status": "ESCALATED"}),
			},
			wantAction:      PlanMerge,
			wantPoisonCols:  []string{"Resolution"},
			wantHealthyCols: []string{"Status"},
			wantRestoreKeys: []string{"Resolution"},
			wantAfter:       map[string]any{"TicketId": "t_null", "Resolution": nil, "Status": "ESCALATED"},
		},
		{
			name: "poison_noop_update_is_noop",
			history: RowHistory{
				TableName: "Customers",
				RowKey:    `["c_noop"]`,
				PKColumns: []string{"CustomerId"},
				Commits: []CommitSnapshots{
					{
						CommitTs: t1,
						Before:   snap(map[string]any{"CustomerId": "c_noop", "Tier": "STANDARD", ColRetconStepID: "s0"}),
						After:    snap(map[string]any{"CustomerId": "c_noop", "Tier": "STANDARD", ColRetconStepID: "s1"}),
					},
				},
				Current: snap(map[string]any{"CustomerId": "c_noop", "Tier": "STANDARD", ColRetconStepID: "s1"}),
			},
			wantAction: PlanNoop,
			wantAfter:  map[string]any{"CustomerId": "c_noop", "Tier": "STANDARD"},
		},
		{
			name: "poison_insert_then_second_poison_update_still_deletes",
			history: RowHistory{
				TableName: "Refunds",
				RowKey:    `["r3"]`,
				PKColumns: []string{"RefundId"},
				Commits: []CommitSnapshots{
					{
						CommitTs: t1,
						Before:   nil,
						After:    snap(map[string]any{"RefundId": "r3", "Status": "DRAFT"}),
					},
					{
						CommitTs: t2,
						Before:   snap(map[string]any{"RefundId": "r3", "Status": "DRAFT"}),
						After:    snap(map[string]any{"RefundId": "r3", "Status": "ISSUED"}),
					},
				},
				Current: snap(map[string]any{"RefundId": "r3", "Status": "ISSUED"}),
			},
			wantAction:     PlanDelete,
			wantPoisonCols: []string{"RefundId", "Status"},
		},
		{
			name: "poison_insert_then_interleaved_healthy_edit_then_poison_update_routes_to_edited_insert",
			history: RowHistory{
				TableName: "Tickets",
				RowKey:    `["t2"]`,
				PKColumns: []string{"TicketId"},
				Commits: []CommitSnapshots{
					{
						CommitTs: t1,
						Before:   nil,
						After:    snap(map[string]any{"TicketId": "t2", "Status": "OPEN", "Resolution": ""}),
					},
					{
						CommitTs: t2,
						Before:   snap(map[string]any{"TicketId": "t2", "Status": "OPEN", "Resolution": "human note"}),
						After:    snap(map[string]any{"TicketId": "t2", "Status": "CLOSED", "Resolution": "human note"}),
					},
				},
				Current: snap(map[string]any{"TicketId": "t2", "Status": "CLOSED", "Resolution": "human note"}),
			},
			wantAction:      PlanReview,
			wantReason:      ReviewEditedInsert,
			wantPoisonCols:  []string{"Resolution", "Status", "TicketId"},
			wantHealthyCols: []string{"Resolution"},
			wantConflicts:   []string{"Resolution"},
		},
		{
			name: "poison_delete_then_poison_reinsert_restores_base",
			history: RowHistory{
				TableName: "Customers",
				RowKey:    `["c_del_reins"]`,
				PKColumns: []string{"CustomerId"},
				Commits: []CommitSnapshots{
					{
						CommitTs: t1,
						Before:   snap(map[string]any{"CustomerId": "c_del_reins", "Tier": "STANDARD", "Notes": "orig"}),
						After:    nil,
					},
					{
						CommitTs: t2,
						Before:   nil,
						After:    snap(map[string]any{"CustomerId": "c_del_reins", "Tier": "VIP", "Notes": "poisoned"}),
					},
				},
				Current: snap(map[string]any{"CustomerId": "c_del_reins", "Tier": "VIP", "Notes": "poisoned"}),
			},
			wantAction:      PlanRestore,
			wantPoisonCols:  []string{"CustomerId", "Notes", "Tier"},
			wantRestoreKeys: []string{"Notes", "Tier"},
			wantAfter:       map[string]any{"CustomerId": "c_del_reins", "Tier": "STANDARD", "Notes": "orig"},
		},
		{
			name: "pk_only_table_insert_deletes_row",
			history: RowHistory{
				TableName: "Tags",
				RowKey:    `["e1","vip"]`,
				PKColumns: []string{"EntityId", "Tag"},
				Commits: []CommitSnapshots{
					{
						CommitTs: t1,
						Before:   nil,
						After:    snap(map[string]any{"EntityId": "e1", "Tag": "vip"}),
					},
				},
				Current: snap(map[string]any{"EntityId": "e1", "Tag": "vip"}),
			},
			wantAction:     PlanDelete,
			wantPoisonCols: []string{"EntityId", "Tag"},
		},
		{
			name: "vector_embedding_column_diff_and_restore",
			history: RowHistory{
				TableName: "AgentMemory",
				RowKey:    `["m1"]`,
				PKColumns: []string{"MemoryId"},
				Commits: []CommitSnapshots{
					{
						CommitTs: t1,
						Before:   snap(map[string]any{"MemoryId": "m1", "Content": "orig", "Embedding": []float32{0.1, 0.2, 0.3}}),
						After:    snap(map[string]any{"MemoryId": "m1", "Content": "orig", "Embedding": []float32{0.9, 0.8, 0.7}}),
					},
				},
				Current: snap(map[string]any{"MemoryId": "m1", "Content": "healthy edit", "Embedding": []float32{0.9, 0.8, 0.7}}),
			},
			wantAction:      PlanMerge,
			wantPoisonCols:  []string{"Embedding"},
			wantHealthyCols: []string{"Content"},
			wantRestoreKeys: []string{"Embedding"},
			wantAfter:       map[string]any{"MemoryId": "m1", "Content": "healthy edit", "Embedding": []float32{0.1, 0.2, 0.3}},
		},
		{
			name: "clean_same_value_write_after_poison_insert_routes_to_edited_insert_I7",
			history: RowHistory{
				TableName:             "Tickets",
				RowKey:                `["t_same"]`,
				PKColumns:             []string{"TicketId"},
				CleanWriteAfterPoison: true,
				Commits: []CommitSnapshots{
					{
						CommitTs: t1,
						Before:   nil,
						After:    snap(map[string]any{"TicketId": "t_same", "Status": "OPEN", "Resolution": "approved"}),
					},
				},
				// Clean step re-wrote the exact same values -> healthyCols is empty, but CleanWriteAfterPoison is true.
				Current: snap(map[string]any{"TicketId": "t_same", "Status": "OPEN", "Resolution": "approved"}),
			},
			wantAction:     PlanReview,
			wantReason:     ReviewEditedInsert,
			wantPoisonCols: []string{"Resolution", "Status", "TicketId"},
		},
		{
			name: "clean_same_value_write_after_poison_update_routes_to_overlap_I7",
			history: RowHistory{
				TableName:             "Customers",
				RowKey:                `["c_same"]`,
				PKColumns:             []string{"CustomerId"},
				CleanWriteAfterPoison: true,
				Commits: []CommitSnapshots{
					{
						CommitTs: t1,
						Before:   snap(map[string]any{"CustomerId": "c_same", "Tier": "STANDARD", "Notes": "orig"}),
						After:    snap(map[string]any{"CustomerId": "c_same", "Tier": "VIP", "Notes": "orig"}),
					},
				},
				// Clean human deliberately re-wrote Tier="VIP" -> healthyCols is empty, CleanWriteAfterPoison is true.
				Current: snap(map[string]any{"CustomerId": "c_same", "Tier": "VIP", "Notes": "orig"}),
			},
			wantAction:     PlanReview,
			wantReason:     ReviewOverlap,
			wantPoisonCols: []string{"Tier"},
			wantConflicts:  []string{"Tier"},
		},
		{
			name: "clean_write_flag_on_currently_absent_row_keeps_existing_noop_rule_I7",
			history: RowHistory{
				TableName:             "Customers",
				RowKey:                `["c_abs"]`,
				PKColumns:             []string{"CustomerId"},
				CleanWriteAfterPoison: true,
				Commits: []CommitSnapshots{
					{
						CommitTs: t1,
						Before:   snap(map[string]any{"CustomerId": "c_abs", "Tier": "STANDARD"}),
						After:    snap(map[string]any{"CustomerId": "c_abs", "Tier": "VIP"}),
					},
				},
				Current: nil,
			},
			wantAction:      PlanNoop,
			wantPoisonCols:  []string{"Tier"},
			wantHealthyCols: []string{"CustomerId", "Tier"},
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			got := PlanRow(tc.history)

			if got.Action != tc.wantAction {
				t.Fatalf("Action = %q, want %q (plan=%+v)", got.Action, tc.wantAction, got)
			}
			if got.ReviewReason != tc.wantReason {
				t.Errorf("ReviewReason = %q, want %q", got.ReviewReason, tc.wantReason)
			}
			if !reflect.DeepEqual(got.PoisonColumns, tc.wantPoisonCols) {
				t.Errorf("PoisonColumns = %v, want %v", got.PoisonColumns, tc.wantPoisonCols)
			}
			if !reflect.DeepEqual(got.HealthyColumns, tc.wantHealthyCols) {
				t.Errorf("HealthyColumns = %v, want %v", got.HealthyColumns, tc.wantHealthyCols)
			}
			if !reflect.DeepEqual(got.ConflictColumns, tc.wantConflicts) {
				t.Errorf("ConflictColumns = %v, want %v", got.ConflictColumns, tc.wantConflicts)
			}

			var gotRestoreKeys []string
			for k := range got.RestoreValues {
				gotRestoreKeys = append(gotRestoreKeys, k)
			}
			sortStrings(gotRestoreKeys)
			if !reflect.DeepEqual(gotRestoreKeys, tc.wantRestoreKeys) {
				t.Errorf("RestoreValues keys = %v, want %v", gotRestoreKeys, tc.wantRestoreKeys)
			}

			if tc.wantAfter != nil && !reflect.DeepEqual(got.AfterImage, tc.wantAfter) {
				t.Errorf("AfterImage = %#v, want %#v", got.AfterImage, tc.wantAfter)
			}
		})
	}
}

func TestI12_SummarizePlan_And_ActionHandoffOutcomes(t *testing.T) {
	if got := PlanActionOutcome("PENDING"); got != "CANCEL" {
		t.Errorf("PENDING -> %q, want CANCEL", got)
	}
	if got := PlanActionOutcome("SENDING"); got != "COMPENSATE" {
		t.Errorf("SENDING -> %q, want COMPENSATE", got)
	}
	if got := PlanActionOutcome("SENT"); got != "COMPENSATE" {
		t.Errorf("SENT -> %q, want COMPENSATE", got)
	}
	if got := PlanActionOutcome("CANCELLED"); got != "CANCELLED" {
		t.Errorf("CANCELLED -> %q, want CANCELLED", got)
	}
	if got := PlanHandoffOutcome("QUEUED"); got != "CANCEL" {
		t.Errorf("QUEUED -> %q, want CANCEL", got)
	}
	if got := PlanHandoffOutcome("CONSUMED"); got != "CONSUMED" {
		t.Errorf("CONSUMED -> %q, want CONSUMED", got)
	}

	rows := []RowPlan{
		{Action: PlanDelete},
		{Action: PlanRestore},
		{Action: PlanMerge},
		{Action: PlanReinsert},
		{Action: PlanNoop},
		{Action: PlanReview, ReviewReason: ReviewOverlap},
	}
	actions := []ActionPreview{
		{ActionID: "a1", PlannedOutcome: "CANCEL"},
		{ActionID: "a2", PlannedOutcome: "CANCEL"},
		{ActionID: "a3", PlannedOutcome: "COMPENSATE"},
	}

	got := SummarizePlan(rows, actions)
	want := PlanSummary{
		InsertsToDelete:     1,
		RowsToRestore:       1,
		RowsToMerge:         1,
		DeletesToReinsert:   1,
		NoopRows:            1,
		ReviewsRequired:     1,
		ActionsToCancel:     2,
		ActionsToCompensate: 1,
	}
	if got != want {
		t.Fatalf("SummarizePlan = %+v, want %+v", got, want)
	}
}

func sortStrings(s []string) {
	for i := 1; i < len(s); i++ {
		for j := i; j > 0 && s[j] < s[j-1]; j-- {
			s[j], s[j-1] = s[j-1], s[j]
		}
	}
}
