package resolve

import (
	"encoding/json"
	"fmt"
	"slices"
	"sort"
	"time"

	"github.com/KiarashAhmadi/spanner-swarm-retcon/controlplane/internal/store"
)

// Tracking columns on every business table that are never counted in column diffs (contracts §2, §8).
const (
	ColRetconStepID   = "RetconStepId"
	ColRetconCommitTs = "RetconCommitTs"
)

// PlanAction describes the planned undo operation for a single affected business row.
type PlanAction string

const (
	PlanDelete    PlanAction = "DELETE"
	PlanReinsert  PlanAction = "REINSERT"
	PlanRestore   PlanAction = "RESTORE"
	PlanMerge     PlanAction = "MERGE"
	PlanReverse   PlanAction = "REVERSE"
	PlanReconcile PlanAction = "RECONCILE"
	PlanNoop      PlanAction = "NOOP"
	PlanReview    PlanAction = "REVIEW"
)

// ReviewReason explains why a row is routed to human review.
type ReviewReason string

const (
	ReviewOverlap             ReviewReason = "OVERLAP"
	ReviewEditedInsert        ReviewReason = "EDITED_INSERT"
	ReviewRetentionExpired    ReviewReason = "RETENTION_EXPIRED"
	ReviewReferentialConflict ReviewReason = "REFERENTIAL_CONFLICT"
	ReviewPolicyReview        ReviewReason = "POLICY_REVIEW"
	ReviewConstraintViolation ReviewReason = "CONSTRAINT_VIOLATION"
)

// ColumnValue holds a generic column value that can be compared deterministically,
// rendered to JSON for previews/reviews, and written back losslessly to Spanner.
type ColumnValue struct {
	// Key is a deterministic canonical representation used for equality comparisons.
	Key string
	// Display is a JSON-marshalable representation used for preview and ReviewItems images.
	Display any
	// Raw is the underlying driver value (e.g. spanner.GenericColumnValue) written back to Spanner.
	Raw any
}

// Equal reports whether two ColumnValues represent the same typed value.
func (v ColumnValue) Equal(other ColumnValue) bool {
	return v.Key == other.Key
}

// NewColumnValue builds a ColumnValue from a Go value (used in offline tests and simple values).
// For Spanner reads, use the Spanner-backed converter that preserves spanner.GenericColumnValue in Raw.
func NewColumnValue(val any) ColumnValue {
	if val == nil {
		return ColumnValue{Key: "null", Display: nil, Raw: nil}
	}
	b, err := json.Marshal(val)
	if err != nil {
		return ColumnValue{
			Key:     fmt.Sprintf("%T:%v", val, val),
			Display: fmt.Sprint(val),
			Raw:     val,
		}
	}
	return ColumnValue{
		Key:     fmt.Sprintf("%T:%s", val, string(b)),
		Display: val,
		Raw:     val,
	}
}

// RowSnapshot holds a row's non-generated column values at a point in time.
// A nil *RowSnapshot indicates the row did not exist at that timestamp.
type RowSnapshot struct {
	Columns map[string]ColumnValue
}

// CommitSnapshots holds the MVCC snapshots around a single contaminated commit Ci.
type CommitSnapshots struct {
	CommitTs time.Time
	// Before is the row snapshot at Ci - 1µs (nil if absent).
	Before *RowSnapshot
	// After is the row snapshot at Ci (nil if absent).
	After *RowSnapshot
}

// RowHistory is the complete input to the pure undo planner for one affected (TableName, RowKey).
type RowHistory struct {
	TableName        string
	RowKey           string
	PKColumns        []string
	Policy           store.TablePolicy
	IgnoredColumns   map[string]bool
	RetentionExpired bool
	// CleanWriteAfterPoison is true when RowWrites records a write to this row
	// with CommitTs > C1 by a step outside the contaminated cone.
	CleanWriteAfterPoison bool
	// Commits must be ordered by CommitTs ascending (C1 < C2 < ... < Cn).
	Commits []CommitSnapshots
	// Current is the current live row snapshot (nil if absent).
	Current *RowSnapshot
}

// RowPlan is the pure planner's decision for a single affected row.
// Shared between dry-run preview (M3.1, I12) and surgical resolve (M3.2–M3.3, M7.1, I6, I7).
type RowPlan struct {
	TableName       string         `json:"table"`
	RowKey          string         `json:"row_key"`
	Policy          string         `json:"policy,omitempty"`
	Action          PlanAction     `json:"action"`
	ReviewReason    ReviewReason   `json:"review_reason,omitempty"`
	PoisonColumns   []string       `json:"poison_columns,omitempty"`
	HealthyColumns  []string       `json:"healthy_columns,omitempty"`
	ConflictColumns []string       `json:"conflict_columns,omitempty"`
	BaseImage       map[string]any `json:"base_image,omitempty"`
	PoisonImage     map[string]any `json:"poison_image,omitempty"`
	CurrentImage    map[string]any `json:"current_image,omitempty"`
	AfterImage      map[string]any `json:"after_image,omitempty"`
	// RestoreValues holds the exact ColumnValues to write back:
	// - For PlanReinsert: all non-ignored business columns from base.
	// - For PlanRestore / PlanMerge: the non-PK poisonCols set to their base values.
	// - For PlanReconcile: reconciled delta columns plus any non-PK non-delta poisonCols.
	RestoreValues map[string]ColumnValue `json:"-"`
}

// ActionPreview describes the planned fate of an action in the contaminated cone.
type ActionPreview struct {
	ActionID       string `json:"action_id"`
	StepID         string `json:"step_id"`
	ActionType     string `json:"action_type"`
	CurrentStatus  string `json:"current_status"`
	PlannedOutcome string `json:"planned_outcome"`
}

// HandoffPreview describes the planned fate of a handoff in the contaminated cone.
type HandoffPreview struct {
	HandoffID      string `json:"handoff_id"`
	StepID         string `json:"step_id"`
	ToAgent        string `json:"to_agent"`
	CurrentStatus  string `json:"current_status"`
	PlannedOutcome string `json:"planned_outcome"`
}

// PlanSummary aggregates counts across all planned rows and actions.
type PlanSummary struct {
	InsertsToDelete     int `json:"inserts_to_delete"`
	RowsToRestore       int `json:"rows_to_restore"`
	RowsToMerge         int `json:"rows_to_merge"`
	DeletesToReinsert   int `json:"deletes_to_reinsert"`
	RowsToReverse       int `json:"rows_to_reverse"`
	RowsToReconcile     int `json:"rows_to_reconcile"`
	NoopRows            int `json:"noop_rows"`
	ReviewsRequired     int `json:"reviews_required"`
	ActionsToCancel     int `json:"actions_to_cancel"`
	ActionsToCompensate int `json:"actions_to_compensate"`
}

// PlanRow computes the undo plan for a single row from its historical MVCC snapshots,
// current state, and per-table recovery policy (contracts §8, M7.1, D7, D9, D21, D22, I6, I7, I12).
func PlanRow(h RowHistory) RowPlan {
	ignored := buildIgnoredSet(h.IgnoredColumns)
	policy := h.Policy.EffectivePolicy()
	plan := RowPlan{
		TableName: h.TableName,
		RowKey:    h.RowKey,
		Policy:    policy,
	}

	if h.RetentionExpired {
		plan.Action = PlanReview
		plan.ReviewReason = ReviewRetentionExpired
		plan.CurrentImage = snapshotToDisplay(h.Current, ignored)
		return plan
	}

	if len(h.Commits) == 0 {
		plan.Action = PlanNoop
		plan.CurrentImage = snapshotToDisplay(h.Current, ignored)
		return plan
	}

	// Ensure commits are processed in ascending CommitTs order without mutating caller slice.
	commits := slices.Clone(h.Commits)
	sort.SliceStable(commits, func(i, j int) bool {
		return commits[i].CommitTs.Before(commits[j].CommitTs)
	})

	base := commits[0].Before
	lastPoison := commits[len(commits)-1].After
	current := h.Current

	poisonSet := make(map[string]bool)
	healthySet := make(map[string]bool)

	for i, c := range commits {
		for col := range diffSnapshots(c.Before, c.After, ignored) {
			poisonSet[col] = true
		}
		if i+1 < len(commits) {
			for col := range diffSnapshots(c.After, commits[i+1].Before, ignored) {
				healthySet[col] = true
			}
		}
	}
	for col := range diffSnapshots(lastPoison, current, ignored) {
		healthySet[col] = true
	}

	overlapSet := intersectSets(poisonSet, healthySet)

	plan.PoisonColumns = sortedKeys(poisonSet)
	plan.HealthyColumns = sortedKeys(healthySet)
	plan.BaseImage = snapshotToDisplay(base, ignored)
	plan.PoisonImage = snapshotToDisplay(lastPoison, ignored)
	plan.CurrentImage = snapshotToDisplay(current, ignored)

	switch policy {
	case store.PolicyReadOnlyTracked:
		// Any recorded write on a READ_ONLY_TRACKED table goes to POLICY_REVIEW;
		// the resolver never writes to the table.
		plan.Action = PlanReview
		plan.ReviewReason = ReviewPolicyReview
		if len(overlapSet) > 0 {
			plan.ConflictColumns = sortedKeys(overlapSet)
		}
		return plan

	case store.PolicyReviewAlways:
		// No-op rows with nothing to undo close without a review item.
		if isNoopSituation(base, lastPoison, current, commits, poisonSet) {
			plan.Action = PlanNoop
			if current != nil {
				plan.AfterImage = snapshotToDisplay(current, ignored)
			}
			return plan
		}
		plan.Action = PlanReview
		plan.ReviewReason = ReviewPolicyReview
		if len(overlapSet) > 0 {
			plan.ConflictColumns = sortedKeys(overlapSet)
		}
		return plan

	case store.PolicyAppendReversal:
		return planRowAppendReversal(plan, h, base, lastPoison, current, commits, poisonSet, healthySet, ignored)

	case store.PolicyDeltaReconcile:
		return planRowDeltaReconcile(plan, h, base, lastPoison, current, commits, poisonSet, healthySet, overlapSet, ignored)

	default: // store.PolicyMVCCRestore
		return planRowMVCC(plan, h, base, lastPoison, current, commits, poisonSet, healthySet, overlapSet, ignored)
	}
}

func isNoopSituation(base, lastPoison, current *RowSnapshot, commits []CommitSnapshots, poisonSet map[string]bool) bool {
	if base == nil {
		return current == nil
	}
	if current == nil {
		return lastPoison != nil || commits[len(commits)-1].Before == nil
	}
	return len(poisonSet) == 0
}

func planRowAppendReversal(
	plan RowPlan,
	h RowHistory,
	base, lastPoison, current *RowSnapshot,
	commits []CommitSnapshots,
	poisonSet, healthySet, ignored map[string]bool,
) RowPlan {
	if base == nil {
		if current == nil {
			plan.Action = PlanNoop
			return plan
		}
		if len(healthySet) > 0 || h.CleanWriteAfterPoison {
			plan.Action = PlanReview
			plan.ReviewReason = ReviewEditedInsert
			plan.ConflictColumns = sortedKeys(healthySet)
			return plan
		}
		// Poison inserted the row and it is present and unedited -> REVERSE.
		// Business columns of the poisoned row remain unchanged (D22).
		plan.Action = PlanReverse
		plan.AfterImage = snapshotToDisplay(current, ignored)
		return plan
	}

	// Poison updated or deleted an existing row: never mutated automatically.
	if isNoopSituation(base, lastPoison, current, commits, poisonSet) {
		plan.Action = PlanNoop
		if current != nil {
			plan.AfterImage = snapshotToDisplay(current, ignored)
		}
		return plan
	}
	plan.Action = PlanReview
	plan.ReviewReason = ReviewPolicyReview
	if overlap := intersectSets(poisonSet, healthySet); len(overlap) > 0 {
		plan.ConflictColumns = sortedKeys(overlap)
	}
	return plan
}

func planRowDeltaReconcile(
	plan RowPlan,
	h RowHistory,
	base, lastPoison, current *RowSnapshot,
	commits []CommitSnapshots,
	poisonSet, healthySet, overlapSet, ignored map[string]bool,
) RowPlan {
	if base == nil || current == nil {
		return planRowMVCC(plan, h, base, lastPoison, current, commits, poisonSet, healthySet, overlapSet, ignored)
	}
	if len(poisonSet) == 0 {
		plan.Action = PlanNoop
		plan.AfterImage = snapshotToDisplay(current, ignored)
		return plan
	}

	pkSet := make(map[string]bool, len(h.PKColumns))
	for _, pk := range h.PKColumns {
		pkSet[pk] = true
	}

	deltaSet := make(map[string]bool, len(h.Policy.DeltaColumns))
	for _, col := range h.Policy.DeltaColumns {
		if !ignored[col] && !pkSet[col] {
			deltaSet[col] = true
		}
	}

	poisonDelta := make(map[string]bool)
	poisonOther := make(map[string]bool)
	for col := range poisonSet {
		if deltaSet[col] {
			poisonDelta[col] = true
		} else {
			poisonOther[col] = true
		}
	}

	// If poison did not touch any configured delta column, fall back to MVCC rules.
	if len(poisonDelta) == 0 {
		return planRowMVCC(plan, h, base, lastPoison, current, commits, poisonSet, healthySet, overlapSet, ignored)
	}

	// Other (non-delta) columns follow MVCC rules with delta columns left out of the overlap test.
	otherOverlap := intersectSets(poisonOther, healthySet)
	if len(otherOverlap) > 0 {
		plan.Action = PlanReview
		plan.ReviewReason = ReviewOverlap
		plan.ConflictColumns = sortedKeys(otherOverlap)
		return plan
	}
	if len(poisonOther) > 0 && len(healthySet) == 0 && h.CleanWriteAfterPoison {
		plan.Action = PlanReview
		plan.ReviewReason = ReviewOverlap
		plan.ConflictColumns = sortedKeys(poisonOther)
		return plan
	}

	restoreValues := make(map[string]ColumnValue, len(poisonDelta)+len(poisonOther))
	afterCols := copyNonIgnored(current.Columns, ignored)

	// Compute current - Σ(after_i - before_i) for each poisoned delta column.
	var failedDeltaCols []string
	for _, col := range sortedKeys(poisonDelta) {
		curVal, ok := current.Columns[col]
		if !ok || isNullColumnValue(curVal) {
			failedDeltaCols = append(failedDeltaCols, col)
			continue
		}
		pairs := make([]DeltaPair, 0, len(commits))
		invalid := false
		for _, c := range commits {
			if c.Before == nil || c.After == nil {
				invalid = true
				break
			}
			bVal, bok := c.Before.Columns[col]
			aVal, aok := c.After.Columns[col]
			if !bok || !aok || isNullColumnValue(bVal) || isNullColumnValue(aVal) {
				invalid = true
				break
			}
			pairs = append(pairs, DeltaPair{Before: bVal, After: aVal})
		}
		if invalid {
			failedDeltaCols = append(failedDeltaCols, col)
			continue
		}
		reconciled, err := SubtractPoisonDeltas(curVal, pairs)
		if err != nil {
			failedDeltaCols = append(failedDeltaCols, col)
			continue
		}
		restoreValues[col] = reconciled
		afterCols[col] = reconciled
	}

	if len(failedDeltaCols) > 0 {
		// Delta cannot be computed (e.g. NULL in a poisoned commit or row absent mid-poison).
		plan.Action = PlanReview
		hasOverlap := false
		for _, col := range failedDeltaCols {
			if healthySet[col] {
				hasOverlap = true
				break
			}
		}
		if hasOverlap {
			plan.ReviewReason = ReviewOverlap
		} else {
			plan.ReviewReason = ReviewPolicyReview
		}
		plan.ConflictColumns = failedDeltaCols
		return plan
	}

	for col := range poisonOther {
		if pkSet[col] {
			continue
		}
		val, ok := base.Columns[col]
		if !ok {
			val = NewColumnValue(nil)
		}
		restoreValues[col] = val
		afterCols[col] = val
	}

	plan.Action = PlanReconcile
	plan.RestoreValues = restoreValues
	plan.AfterImage = columnsToDisplay(afterCols)
	return plan
}

func planRowMVCC(
	plan RowPlan,
	h RowHistory,
	base, lastPoison, current *RowSnapshot,
	commits []CommitSnapshots,
	poisonSet, healthySet, overlapSet, ignored map[string]bool,
) RowPlan {
	// Rule group A: base absent (poison inserted the row).
	if base == nil {
		if current == nil {
			plan.Action = PlanNoop
			return plan
		}
		if len(healthySet) == 0 {
			if h.CleanWriteAfterPoison {
				plan.Action = PlanReview
				plan.ReviewReason = ReviewEditedInsert
				return plan
			}
			plan.Action = PlanDelete
			return plan
		}
		plan.Action = PlanReview
		plan.ReviewReason = ReviewEditedInsert
		plan.ConflictColumns = sortedKeys(healthySet)
		return plan
	}

	// Rule group B: base present, current absent (row is currently deleted).
	if current == nil {
		// If the last poisoned commit left the row present, a healthy write deleted it after poison -> leave deleted.
		if lastPoison != nil {
			plan.Action = PlanNoop
			return plan
		}
		// If the row was already deleted by a healthy write before the last poisoned commit, leave deleted.
		if commits[len(commits)-1].Before == nil {
			plan.Action = PlanNoop
			return plan
		}
		// Poison deleted the row and it is still absent.
		// If a healthy edit happened between poisoned commits before poison deleted it, route to review (I7).
		if len(healthySet) > 0 {
			plan.Action = PlanReview
			plan.ReviewReason = ReviewOverlap
			plan.ConflictColumns = sortedKeys(healthySet)
			return plan
		}
		plan.Action = PlanReinsert
		plan.RestoreValues = copyNonIgnored(base.Columns, ignored)
		plan.AfterImage = snapshotToDisplay(base, ignored)
		return plan
	}

	// Rule group C: both base and current are present.
	if len(overlapSet) > 0 {
		plan.Action = PlanReview
		plan.ReviewReason = ReviewOverlap
		plan.ConflictColumns = sortedKeys(overlapSet)
		return plan
	}

	if len(poisonSet) == 0 {
		plan.Action = PlanNoop
		plan.AfterImage = snapshotToDisplay(current, ignored)
		return plan
	}

	if len(healthySet) == 0 && h.CleanWriteAfterPoison {
		plan.Action = PlanReview
		plan.ReviewReason = ReviewOverlap
		plan.ConflictColumns = sortedKeys(poisonSet)
		return plan
	}

	pkSet := make(map[string]bool, len(h.PKColumns))
	for _, pk := range h.PKColumns {
		pkSet[pk] = true
	}

	restoreValues := make(map[string]ColumnValue)
	afterCols := copyNonIgnored(current.Columns, ignored)
	for col := range poisonSet {
		if pkSet[col] {
			continue
		}
		val, ok := base.Columns[col]
		if !ok {
			val = NewColumnValue(nil)
		}
		restoreValues[col] = val
		afterCols[col] = val
	}

	plan.RestoreValues = restoreValues
	plan.AfterImage = columnsToDisplay(afterCols)
	if len(healthySet) > 0 {
		plan.Action = PlanMerge
	} else {
		plan.Action = PlanRestore
	}
	return plan
}

// PlanActionOutcome returns the expected containment/resolution outcome for an action status.
func PlanActionOutcome(status string) string {
	switch status {
	case "PENDING":
		return "CANCEL"
	case "SENDING", "SENT":
		return "COMPENSATE"
	default:
		return status
	}
}

// PlanHandoffOutcome returns the expected containment/resolution outcome for a handoff status.
func PlanHandoffOutcome(status string) string {
	switch status {
	case "QUEUED":
		return "CANCEL"
	default:
		return status
	}
}

// SummarizePlan computes aggregate counts for a set of row plans and action previews.
func SummarizePlan(rows []RowPlan, actions []ActionPreview) PlanSummary {
	var s PlanSummary
	for _, r := range rows {
		switch r.Action {
		case PlanDelete:
			s.InsertsToDelete++
		case PlanRestore:
			s.RowsToRestore++
		case PlanMerge:
			s.RowsToMerge++
		case PlanReinsert:
			s.DeletesToReinsert++
		case PlanReverse:
			s.RowsToReverse++
		case PlanReconcile:
			s.RowsToReconcile++
		case PlanNoop:
			s.NoopRows++
		case PlanReview:
			s.ReviewsRequired++
		}
	}
	for _, a := range actions {
		switch a.PlannedOutcome {
		case "CANCEL", "CANCELLED":
			s.ActionsToCancel++
		case "COMPENSATE", "COMPENSATION_REQUIRED":
			s.ActionsToCompensate++
		}
	}
	return s
}

func buildIgnoredSet(extra map[string]bool) map[string]bool {
	ignored := make(map[string]bool, len(extra)+2)
	for k, v := range extra {
		if v {
			ignored[k] = true
		}
	}
	ignored[ColRetconStepID] = true
	ignored[ColRetconCommitTs] = true
	return ignored
}

func diffSnapshots(before, after *RowSnapshot, ignored map[string]bool) map[string]bool {
	diff := make(map[string]bool)
	switch {
	case before == nil && after == nil:
		return diff
	case before == nil && after != nil:
		for col := range after.Columns {
			if !ignored[col] {
				diff[col] = true
			}
		}
		return diff
	case before != nil && after == nil:
		for col := range before.Columns {
			if !ignored[col] {
				diff[col] = true
			}
		}
		return diff
	default:
		for col, bVal := range before.Columns {
			if ignored[col] {
				continue
			}
			aVal, ok := after.Columns[col]
			if !ok || !bVal.Equal(aVal) {
				diff[col] = true
			}
		}
		for col := range after.Columns {
			if ignored[col] {
				continue
			}
			if _, ok := before.Columns[col]; !ok {
				diff[col] = true
			}
		}
		return diff
	}
}

func intersectSets(a, b map[string]bool) map[string]bool {
	out := make(map[string]bool)
	for k := range a {
		if b[k] {
			out[k] = true
		}
	}
	return out
}

func sortedKeys(m map[string]bool) []string {
	if len(m) == 0 {
		return nil
	}
	keys := make([]string, 0, len(m))
	for k := range m {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	return keys
}

func copyNonIgnored(cols map[string]ColumnValue, ignored map[string]bool) map[string]ColumnValue {
	out := make(map[string]ColumnValue, len(cols))
	for k, v := range cols {
		if !ignored[k] {
			out[k] = v
		}
	}
	return out
}

func snapshotToDisplay(snap *RowSnapshot, ignored map[string]bool) map[string]any {
	if snap == nil {
		return nil
	}
	out := make(map[string]any, len(snap.Columns))
	for k, v := range snap.Columns {
		if !ignored[k] {
			out[k] = v.Display
		}
	}
	return out
}

func columnsToDisplay(cols map[string]ColumnValue) map[string]any {
	if cols == nil {
		return nil
	}
	out := make(map[string]any, len(cols))
	for k, v := range cols {
		out[k] = v.Display
	}
	return out
}
