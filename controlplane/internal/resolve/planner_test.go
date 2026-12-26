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
				TableName: "Records",
				RowKey:    `["r1"]`,
				PKColumns: []string{"RecordId"},
				Commits: []CommitSnapshots{
					{
						CommitTs: t1,
						Before:   nil,
						After:    snap(map[string]any{"RecordId": "r1", "Amount": int64(5000), "State": "COMMITTED", ColRetconStepID: "s1"}),
					},
				},
				Current: snap(map[string]any{"RecordId": "r1", "Amount": int64(5000), "State": "COMMITTED", ColRetconStepID: "s1"}),
			},
			wantAction:     PlanDelete,
			wantPoisonCols: []string{"Amount", "RecordId", "State"},
		},
		{
			name: "poison_insert_with_healthy_edit_routes_to_edited_insert_review",
			history: RowHistory{
				TableName: "Records",
				RowKey:    `["r_ed"]`,
				PKColumns: []string{"RecordId"},
				Commits: []CommitSnapshots{
					{
						CommitTs: t1,
						Before:   nil,
						After:    snap(map[string]any{"RecordId": "r_ed", "State": "OPEN", "Body": ""}),
					},
				},
				Current: snap(map[string]any{"RecordId": "r_ed", "State": "OPEN", "Body": "human added note"}),
			},
			wantAction:      PlanReview,
			wantReason:      ReviewEditedInsert,
			wantPoisonCols:  []string{"Body", "RecordId", "State"},
			wantHealthyCols: []string{"Body"},
			wantConflicts:   []string{"Body"},
		},
		{
			name: "poison_insert_deleted_by_healthy_write_is_noop",
			history: RowHistory{
				TableName: "Records",
				RowKey:    `["r2"]`,
				PKColumns: []string{"RecordId"},
				Commits: []CommitSnapshots{
					{
						CommitTs: t1,
						Before:   nil,
						After:    snap(map[string]any{"RecordId": "r2", "State": "COMMITTED"}),
					},
				},
				Current: nil,
			},
			wantAction:      PlanNoop,
			wantPoisonCols:  []string{"RecordId", "State"},
			wantHealthyCols: []string{"RecordId", "State"},
		},
		{
			name: "poison_update_no_healthy_edit_restores_exact_base",
			history: RowHistory{
				TableName: "Entities",
				RowKey:    `["e42"]`,
				PKColumns: []string{"EntityId"},
				Commits: []CommitSnapshots{
					{
						CommitTs: t1,
						Before:   snap(map[string]any{"EntityId": "e42", "AttrB": "BASE", "Notes": "ok", ColRetconStepID: "seed"}),
						After:    snap(map[string]any{"EntityId": "e42", "AttrB": "ELEVATED", "Notes": "ok", ColRetconStepID: "poison1"}),
					},
				},
				Current: snap(map[string]any{"EntityId": "e42", "AttrB": "ELEVATED", "Notes": "ok", ColRetconStepID: "poison1"}),
			},
			wantAction:      PlanRestore,
			wantPoisonCols:  []string{"AttrB"},
			wantRestoreKeys: []string{"AttrB"},
			wantAfter:       map[string]any{"EntityId": "e42", "AttrB": "BASE", "Notes": "ok"},
		},
		{
			name: "poison_delete_still_absent_reinserts_base",
			history: RowHistory{
				TableName: "Entities",
				RowKey:    `["e99"]`,
				PKColumns: []string{"EntityId"},
				Commits: []CommitSnapshots{
					{
						CommitTs: t1,
						Before:   snap(map[string]any{"EntityId": "e99", "AttrB": "BASE", "Notes": "keep me"}),
						After:    nil,
					},
				},
				Current: nil,
			},
			wantAction:      PlanReinsert,
			wantPoisonCols:  []string{"AttrB", "EntityId", "Notes"},
			wantRestoreKeys: []string{"AttrB", "EntityId", "Notes"},
			wantAfter:       map[string]any{"EntityId": "e99", "AttrB": "BASE", "Notes": "keep me"},
		},
		{
			name: "poison_update_then_healthy_delete_leaves_deleted",
			history: RowHistory{
				TableName: "Entities",
				RowKey:    `["e77"]`,
				PKColumns: []string{"EntityId"},
				Commits: []CommitSnapshots{
					{
						CommitTs: t1,
						Before:   snap(map[string]any{"EntityId": "e77", "AttrB": "BASE"}),
						After:    snap(map[string]any{"EntityId": "e77", "AttrB": "ELEVATED"}),
					},
				},
				Current: nil,
			},
			wantAction:      PlanNoop,
			wantPoisonCols:  []string{"AttrB"},
			wantHealthyCols: []string{"AttrB", "EntityId"},
		},
		{
			name: "non_overlapping_healthy_edit_merges_cleanly_I7",
			history: RowHistory{
				TableName: "Entities",
				RowKey:    `["e42"]`,
				PKColumns: []string{"EntityId"},
				Commits: []CommitSnapshots{
					{
						CommitTs: t1,
						Before:   snap(map[string]any{"EntityId": "e42", "AttrB": "BASE", "Notes": "orig", "AttrA": "a@example.com"}),
						After:    snap(map[string]any{"EntityId": "e42", "AttrB": "ELEVATED", "Notes": "orig", "AttrA": "a@example.com"}),
					},
				},
				Current: snap(map[string]any{"EntityId": "e42", "AttrB": "ELEVATED", "Notes": "human edited note", "AttrA": "a@example.com"}),
			},
			wantAction:      PlanMerge,
			wantPoisonCols:  []string{"AttrB"},
			wantHealthyCols: []string{"Notes"},
			wantRestoreKeys: []string{"AttrB"},
			wantAfter:       map[string]any{"EntityId": "e42", "AttrB": "BASE", "Notes": "human edited note", "AttrA": "a@example.com"},
		},
		{
			name: "overlapping_healthy_edit_routes_to_overlap_review_I7",
			history: RowHistory{
				TableName: "Entities",
				RowKey:    `["e42"]`,
				PKColumns: []string{"EntityId"},
				Commits: []CommitSnapshots{
					{
						CommitTs: t1,
						Before:   snap(map[string]any{"EntityId": "e42", "AttrB": "BASE", "Notes": "orig"}),
						After:    snap(map[string]any{"EntityId": "e42", "AttrB": "ELEVATED", "Notes": "orig"}),
					},
				},
				Current: snap(map[string]any{"EntityId": "e42", "AttrB": "TIER_B", "Notes": "human verified"}),
			},
			wantAction:      PlanReview,
			wantReason:      ReviewOverlap,
			wantPoisonCols:  []string{"AttrB"},
			wantHealthyCols: []string{"AttrB", "Notes"},
			wantConflicts:   []string{"AttrB"},
		},
		{
			name: "multiple_contaminated_writes_with_interleaved_non_overlapping_healthy_edit_D9_I7",
			history: RowHistory{
				TableName: "Records",
				RowKey:    `["r_ov"]`,
				PKColumns: []string{"RecordId"},
				Commits: []CommitSnapshots{
					// Intentionally pass out of order to verify planner sorts by CommitTs.
					{
						CommitTs: t2,
						Before:   snap(map[string]any{"RecordId": "r_ov", "Score": int64(50), "State": "PENDING", "Amount": int64(1000)}),
						After:    snap(map[string]any{"RecordId": "r_ov", "Score": int64(50), "State": "REVERTED", "Amount": int64(1000)}),
					},
					{
						CommitTs: t1,
						Before:   snap(map[string]any{"RecordId": "r_ov", "Score": int64(0), "State": "OPEN", "Amount": int64(1000)}),
						After:    snap(map[string]any{"RecordId": "r_ov", "Score": int64(50), "State": "OPEN", "Amount": int64(1000)}),
					},
				},
				// Between C1 (State="OPEN") and C2.Before (State="PENDING"), healthy changed State;
				// C2 then changed State from "PENDING" to "REVERTED" -> OVERLAP on State.
				Current: snap(map[string]any{"RecordId": "r_ov", "Score": int64(50), "State": "REVERTED", "Amount": int64(1000)}),
			},
			wantAction:      PlanReview,
			wantReason:      ReviewOverlap,
			wantPoisonCols:  []string{"Score", "State"},
			wantHealthyCols: []string{"State"},
			wantConflicts:   []string{"State"},
		},
		{
			name: "multiple_contaminated_writes_with_disjoint_interleaved_healthy_edit_merges_D9_I7",
			history: RowHistory{
				TableName: "Records",
				RowKey:    `["r_mrg"]`,
				PKColumns: []string{"RecordId"},
				Commits: []CommitSnapshots{
					{
						CommitTs: t1,
						Before:   snap(map[string]any{"RecordId": "r_mrg", "Score": int64(0), "State": "OPEN", "Amount": int64(1000)}),
						After:    snap(map[string]any{"RecordId": "r_mrg", "Score": int64(50), "State": "OPEN", "Amount": int64(1000)}),
					},
					{
						CommitTs: t2,
						Before:   snap(map[string]any{"RecordId": "r_mrg", "Score": int64(50), "State": "OPEN", "Amount": int64(2500)}),
						After:    snap(map[string]any{"RecordId": "r_mrg", "Score": int64(50), "State": "REVERTED", "Amount": int64(2500)}),
					},
				},
				Current: snap(map[string]any{"RecordId": "r_mrg", "Score": int64(50), "State": "REVERTED", "Amount": int64(2500)}),
			},
			wantAction:      PlanMerge,
			wantPoisonCols:  []string{"Score", "State"},
			wantHealthyCols: []string{"Amount"},
			wantRestoreKeys: []string{"Score", "State"},
			wantAfter:       map[string]any{"RecordId": "r_mrg", "Score": int64(0), "State": "OPEN", "Amount": int64(2500)},
		},
		{
			name: "tracking_and_generated_columns_ignored_in_diffs",
			history: RowHistory{
				TableName:      "Entities",
				RowKey:         `["e55"]`,
				PKColumns:      []string{"EntityId"},
				IgnoredColumns: map[string]bool{"GeneratedHash": true},
				Commits: []CommitSnapshots{
					{
						CommitTs: t1,
						Before: snap(map[string]any{
							"EntityId":        "e55",
							"AttrB":           "BASE",
							"GeneratedHash":   "h1",
							ColRetconStepID:   "s0",
							ColRetconCommitTs: t0.String(),
						}),
						After: snap(map[string]any{
							"EntityId":        "e55",
							"AttrB":           "ELEVATED",
							"GeneratedHash":   "h2",
							ColRetconStepID:   "s1",
							ColRetconCommitTs: t1.String(),
						}),
					},
				},
				Current: snap(map[string]any{
					"EntityId":        "e55",
					"AttrB":           "ELEVATED",
					"GeneratedHash":   "h3",
					ColRetconStepID:   "s2",
					ColRetconCommitTs: t2.String(),
				}),
			},
			wantAction:      PlanRestore,
			wantPoisonCols:  []string{"AttrB"},
			wantRestoreKeys: []string{"AttrB"},
			wantAfter:       map[string]any{"EntityId": "e55", "AttrB": "BASE"},
		},
		{
			name: "retention_expired_routes_to_review",
			history: RowHistory{
				TableName:        "Entities",
				RowKey:           `["e_old"]`,
				PKColumns:        []string{"EntityId"},
				RetentionExpired: true,
				Current:          snap(map[string]any{"EntityId": "e_old", "AttrB": "ELEVATED"}),
			},
			wantAction: PlanReview,
			wantReason: ReviewRetentionExpired,
		},
		{
			name: "poison_delete_followed_by_healthy_reinsert_routes_to_overlap_review",
			history: RowHistory{
				TableName: "Entities",
				RowKey:    `["e_reins"]`,
				PKColumns: []string{"EntityId"},
				Commits: []CommitSnapshots{
					{
						CommitTs: t1,
						Before:   snap(map[string]any{"EntityId": "e_reins", "AttrB": "BASE"}),
						After:    nil,
					},
				},
				Current: snap(map[string]any{"EntityId": "e_reins", "AttrB": "TIER_B"}),
			},
			wantAction:      PlanReview,
			wantReason:      ReviewOverlap,
			wantPoisonCols:  []string{"AttrB", "EntityId"},
			wantHealthyCols: []string{"AttrB", "EntityId"},
			wantConflicts:   []string{"AttrB", "EntityId"},
		},
		{
			name: "healthy_edit_before_poison_delete_routes_to_overlap_review_I7",
			history: RowHistory{
				TableName: "Entities",
				RowKey:    `["e_hdel"]`,
				PKColumns: []string{"EntityId"},
				Commits: []CommitSnapshots{
					{
						CommitTs: t1,
						Before:   snap(map[string]any{"EntityId": "e_hdel", "AttrB": "BASE", "Notes": "old"}),
						After:    snap(map[string]any{"EntityId": "e_hdel", "AttrB": "ELEVATED", "Notes": "old"}),
					},
					{
						CommitTs: t2,
						Before:   snap(map[string]any{"EntityId": "e_hdel", "AttrB": "ELEVATED", "Notes": "important healthy edit"}),
						After:    nil,
					},
				},
				Current: nil,
			},
			wantAction:      PlanReview,
			wantReason:      ReviewOverlap,
			wantPoisonCols:  []string{"AttrB", "EntityId", "Notes"},
			wantHealthyCols: []string{"Notes"},
			wantConflicts:   []string{"Notes"},
		},
		{
			name: "rogue_direct_write_on_poisoned_column_caught_as_overlap_I7",
			history: RowHistory{
				TableName: "Entities",
				RowKey:    `["e_rogue"]`,
				PKColumns: []string{"EntityId"},
				Commits: []CommitSnapshots{
					{
						CommitTs: t1,
						Before:   snap(map[string]any{"EntityId": "e_rogue", "AttrB": "BASE", ColRetconStepID: "s0"}),
						After:    snap(map[string]any{"EntityId": "e_rogue", "AttrB": "ELEVATED", ColRetconStepID: "s1"}),
					},
				},
				// Rogue write kept RetconStepId="s1" but changed AttrB directly in Spanner.
				Current: snap(map[string]any{"EntityId": "e_rogue", "AttrB": "TIER_D", ColRetconStepID: "s1"}),
			},
			wantAction:      PlanReview,
			wantReason:      ReviewOverlap,
			wantPoisonCols:  []string{"AttrB"},
			wantHealthyCols: []string{"AttrB"},
			wantConflicts:   []string{"AttrB"},
		},
		{
			name: "null_to_nonnull_and_back_diffs_correctly",
			history: RowHistory{
				TableName: "Records",
				RowKey:    `["r_null"]`,
				PKColumns: []string{"RecordId"},
				Commits: []CommitSnapshots{
					{
						CommitTs: t1,
						Before:   snap(map[string]any{"RecordId": "r_null", "Body": nil, "State": "OPEN"}),
						After:    snap(map[string]any{"RecordId": "r_null", "Body": "invalid body", "State": "OPEN"}),
					},
				},
				Current: snap(map[string]any{"RecordId": "r_null", "Body": "invalid body", "State": "FLAGGED"}),
			},
			wantAction:      PlanMerge,
			wantPoisonCols:  []string{"Body"},
			wantHealthyCols: []string{"State"},
			wantRestoreKeys: []string{"Body"},
			wantAfter:       map[string]any{"RecordId": "r_null", "Body": nil, "State": "FLAGGED"},
		},
		{
			name: "poison_noop_update_is_noop",
			history: RowHistory{
				TableName: "Entities",
				RowKey:    `["e_noop"]`,
				PKColumns: []string{"EntityId"},
				Commits: []CommitSnapshots{
					{
						CommitTs: t1,
						Before:   snap(map[string]any{"EntityId": "e_noop", "AttrB": "BASE", ColRetconStepID: "s0"}),
						After:    snap(map[string]any{"EntityId": "e_noop", "AttrB": "BASE", ColRetconStepID: "s1"}),
					},
				},
				Current: snap(map[string]any{"EntityId": "e_noop", "AttrB": "BASE", ColRetconStepID: "s1"}),
			},
			wantAction: PlanNoop,
			wantAfter:  map[string]any{"EntityId": "e_noop", "AttrB": "BASE"},
		},
		{
			name: "poison_insert_then_second_poison_update_still_deletes",
			history: RowHistory{
				TableName: "Records",
				RowKey:    `["r3"]`,
				PKColumns: []string{"RecordId"},
				Commits: []CommitSnapshots{
					{
						CommitTs: t1,
						Before:   nil,
						After:    snap(map[string]any{"RecordId": "r3", "State": "DRAFT"}),
					},
					{
						CommitTs: t2,
						Before:   snap(map[string]any{"RecordId": "r3", "State": "DRAFT"}),
						After:    snap(map[string]any{"RecordId": "r3", "State": "COMMITTED"}),
					},
				},
				Current: snap(map[string]any{"RecordId": "r3", "State": "COMMITTED"}),
			},
			wantAction:     PlanDelete,
			wantPoisonCols: []string{"RecordId", "State"},
		},
		{
			name: "poison_insert_then_interleaved_healthy_edit_then_poison_update_routes_to_edited_insert",
			history: RowHistory{
				TableName: "Records",
				RowKey:    `["r_ed2"]`,
				PKColumns: []string{"RecordId"},
				Commits: []CommitSnapshots{
					{
						CommitTs: t1,
						Before:   nil,
						After:    snap(map[string]any{"RecordId": "r_ed2", "State": "OPEN", "Body": ""}),
					},
					{
						CommitTs: t2,
						Before:   snap(map[string]any{"RecordId": "r_ed2", "State": "OPEN", "Body": "human note"}),
						After:    snap(map[string]any{"RecordId": "r_ed2", "State": "CLOSED", "Body": "human note"}),
					},
				},
				Current: snap(map[string]any{"RecordId": "r_ed2", "State": "CLOSED", "Body": "human note"}),
			},
			wantAction:      PlanReview,
			wantReason:      ReviewEditedInsert,
			wantPoisonCols:  []string{"Body", "RecordId", "State"},
			wantHealthyCols: []string{"Body"},
			wantConflicts:   []string{"Body"},
		},
		{
			name: "poison_delete_then_poison_reinsert_restores_base",
			history: RowHistory{
				TableName: "Entities",
				RowKey:    `["e_del_reins"]`,
				PKColumns: []string{"EntityId"},
				Commits: []CommitSnapshots{
					{
						CommitTs: t1,
						Before:   snap(map[string]any{"EntityId": "e_del_reins", "AttrB": "BASE", "Notes": "orig"}),
						After:    nil,
					},
					{
						CommitTs: t2,
						Before:   nil,
						After:    snap(map[string]any{"EntityId": "e_del_reins", "AttrB": "ELEVATED", "Notes": "poisoned"}),
					},
				},
				Current: snap(map[string]any{"EntityId": "e_del_reins", "AttrB": "ELEVATED", "Notes": "poisoned"}),
			},
			wantAction:      PlanRestore,
			wantPoisonCols:  []string{"AttrB", "EntityId", "Notes"},
			wantRestoreKeys: []string{"AttrB", "Notes"},
			wantAfter:       map[string]any{"EntityId": "e_del_reins", "AttrB": "BASE", "Notes": "orig"},
		},
		{
			name: "pk_only_table_insert_deletes_row",
			history: RowHistory{
				TableName: "Tags",
				RowKey:    `["e1","featured"]`,
				PKColumns: []string{"EntityId", "Tag"},
				Commits: []CommitSnapshots{
					{
						CommitTs: t1,
						Before:   nil,
						After:    snap(map[string]any{"EntityId": "e1", "Tag": "featured"}),
					},
				},
				Current: snap(map[string]any{"EntityId": "e1", "Tag": "featured"}),
			},
			wantAction:     PlanDelete,
			wantPoisonCols: []string{"EntityId", "Tag"},
		},
		{
			name: "vector_embedding_column_diff_and_restore",
			history: RowHistory{
				TableName: "Embeddings",
				RowKey:    `["m1"]`,
				PKColumns: []string{"EmbeddingId"},
				Commits: []CommitSnapshots{
					{
						CommitTs: t1,
						Before:   snap(map[string]any{"EmbeddingId": "m1", "Content": "orig", "Embedding": []float32{0.1, 0.2, 0.3}}),
						After:    snap(map[string]any{"EmbeddingId": "m1", "Content": "orig", "Embedding": []float32{0.9, 0.8, 0.7}}),
					},
				},
				Current: snap(map[string]any{"EmbeddingId": "m1", "Content": "healthy edit", "Embedding": []float32{0.9, 0.8, 0.7}}),
			},
			wantAction:      PlanMerge,
			wantPoisonCols:  []string{"Embedding"},
			wantHealthyCols: []string{"Content"},
			wantRestoreKeys: []string{"Embedding"},
			wantAfter:       map[string]any{"EmbeddingId": "m1", "Content": "healthy edit", "Embedding": []float32{0.1, 0.2, 0.3}},
		},
		{
			name: "clean_same_value_write_after_poison_insert_routes_to_edited_insert_I7",
			history: RowHistory{
				TableName:             "Records",
				RowKey:                `["r_same"]`,
				PKColumns:             []string{"RecordId"},
				CleanWriteAfterPoison: true,
				Commits: []CommitSnapshots{
					{
						CommitTs: t1,
						Before:   nil,
						After:    snap(map[string]any{"RecordId": "r_same", "State": "OPEN", "Body": "approved"}),
					},
				},
				// Clean step re-wrote the exact same values -> healthyCols is empty, but CleanWriteAfterPoison is true.
				Current: snap(map[string]any{"RecordId": "r_same", "State": "OPEN", "Body": "approved"}),
			},
			wantAction:     PlanReview,
			wantReason:     ReviewEditedInsert,
			wantPoisonCols: []string{"Body", "RecordId", "State"},
		},
		{
			name: "clean_same_value_write_after_poison_update_routes_to_overlap_I7",
			history: RowHistory{
				TableName:             "Entities",
				RowKey:                `["e_same"]`,
				PKColumns:             []string{"EntityId"},
				CleanWriteAfterPoison: true,
				Commits: []CommitSnapshots{
					{
						CommitTs: t1,
						Before:   snap(map[string]any{"EntityId": "e_same", "AttrB": "BASE", "Notes": "orig"}),
						After:    snap(map[string]any{"EntityId": "e_same", "AttrB": "ELEVATED", "Notes": "orig"}),
					},
				},
				// Clean human deliberately re-wrote AttrB="ELEVATED" -> healthyCols is empty, CleanWriteAfterPoison is true.
				Current: snap(map[string]any{"EntityId": "e_same", "AttrB": "ELEVATED", "Notes": "orig"}),
			},
			wantAction:     PlanReview,
			wantReason:     ReviewOverlap,
			wantPoisonCols: []string{"AttrB"},
			wantConflicts:  []string{"AttrB"},
		},
		{
			name: "clean_write_flag_on_currently_absent_row_keeps_existing_noop_rule_I7",
			history: RowHistory{
				TableName:             "Entities",
				RowKey:                `["e_abs"]`,
				PKColumns:             []string{"EntityId"},
				CleanWriteAfterPoison: true,
				Commits: []CommitSnapshots{
					{
						CommitTs: t1,
						Before:   snap(map[string]any{"EntityId": "e_abs", "AttrB": "BASE"}),
						After:    snap(map[string]any{"EntityId": "e_abs", "AttrB": "ELEVATED"}),
					},
				},
				Current: nil,
			},
			wantAction:      PlanNoop,
			wantPoisonCols:  []string{"AttrB"},
			wantHealthyCols: []string{"AttrB", "EntityId"},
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
