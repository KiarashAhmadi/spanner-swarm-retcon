package resolve

import (
	"context"
	"encoding/json"
	"fmt"
	"strings"
	"time"

	"cloud.google.com/go/spanner"
	"github.com/google/uuid"
	"google.golang.org/api/iterator"
	"google.golang.org/grpc/codes"

	"github.com/KiarashAhmadi/spanner-swarm-retcon/controlplane/internal/store"
)

// ReviewItem represents a row in ReviewItems.
type ReviewItem struct {
	IncidentID      string     `json:"incident_id"`
	TableName       string     `json:"table"`
	RowKey          string     `json:"row_key"`
	Reason          string     `json:"reason"`
	ConflictColumns []string   `json:"conflict_columns,omitempty"`
	BaseImage       any        `json:"base_image,omitempty"`
	PoisonImage     any        `json:"poison_image,omitempty"`
	CurrentImage    any        `json:"current_image,omitempty"`
	Status          string     `json:"status"`
	Choice          string     `json:"choice,omitempty"`
	ResolvedBy      string     `json:"resolved_by,omitempty"`
	CreatedAt       time.Time  `json:"created_at"`
	ResolvedAt      *time.Time `json:"resolved_at,omitempty"`
}

// ResolveReviewRequest is the input for resolving one human review item.
type ResolveReviewRequest struct {
	TableName  string `json:"table"`
	RowKey     string `json:"row_key"`
	Choice     string `json:"choice"`
	ResolvedBy string `json:"resolved_by"`
}

// ResolveReviewResult summarizes the outcome of resolving a review item.
type ResolveReviewResult struct {
	IncidentID      string `json:"incident_id"`
	TableName       string `json:"table"`
	RowKey          string `json:"row_key"`
	Choice          string `json:"choice"`
	ResolvedBy      string `json:"resolved_by"`
	IncidentPhase   string `json:"incident_phase"`
	RetconStepID    string `json:"retcon_step_id,omitempty"`
	AlreadyResolved bool   `json:"already_resolved,omitempty"`
}

// ListReviews returns all ReviewItems for an incident in deterministic order.
func ListReviews(ctx context.Context, client *spanner.Client, incidentID string) ([]ReviewItem, error) {
	if incidentID == "" {
		return nil, fmt.Errorf("%w: incident_id is required", ErrInvalidInput)
	}

	ro := client.ReadOnlyTransaction()
	defer ro.Close()

	// Verify the incident exists.
	if _, err := ro.ReadRow(ctx, store.TableIncidents, spanner.Key{incidentID}, []string{"IncidentId"}); err != nil {
		if spanner.ErrCode(err) == codes.NotFound {
			return nil, fmt.Errorf("%w: incident %s", ErrNotFound, incidentID)
		}
		return nil, fmt.Errorf("read incident %s: %w", incidentID, err)
	}

	stmt := spanner.Statement{
		SQL: `SELECT IncidentId, TableName, RowKey, Reason, ConflictColumns,
		             BaseImage, PoisonImage, CurrentImage, Status, Choice,
		             ResolvedBy, CreatedAt, ResolvedAt
		      FROM retcon.ReviewItems
		      WHERE IncidentId = @incidentID
		      ORDER BY TableName, RowKey`,
		Params: map[string]any{"incidentID": incidentID},
	}

	iter := ro.Query(ctx, stmt)
	defer iter.Stop()

	items := make([]ReviewItem, 0)
	for {
		row, err := iter.Next()
		if err == iterator.Done {
			break
		}
		if err != nil {
			return nil, fmt.Errorf("query ReviewItems: %w", err)
		}
		var item ReviewItem
		var conflicts []spanner.NullString
		var baseJSON, poisonJSON, currentJSON spanner.NullJSON
		var choice, resolvedBy spanner.NullString
		var resolvedAt spanner.NullTime
		if err := row.Columns(
			&item.IncidentID,
			&item.TableName,
			&item.RowKey,
			&item.Reason,
			&conflicts,
			&baseJSON,
			&poisonJSON,
			&currentJSON,
			&item.Status,
			&choice,
			&resolvedBy,
			&item.CreatedAt,
			&resolvedAt,
		); err != nil {
			return nil, fmt.Errorf("scan ReviewItems: %w", err)
		}
		if len(conflicts) > 0 {
			item.ConflictColumns = make([]string, 0, len(conflicts))
			for _, c := range conflicts {
				if c.Valid {
					item.ConflictColumns = append(item.ConflictColumns, c.StringVal)
				}
			}
		}
		item.BaseImage = decodeNullJSON(baseJSON)
		item.PoisonImage = decodeNullJSON(poisonJSON)
		item.CurrentImage = decodeNullJSON(currentJSON)
		if choice.Valid {
			item.Choice = choice.StringVal
		}
		if resolvedBy.Valid {
			item.ResolvedBy = resolvedBy.StringVal
		}
		if resolvedAt.Valid {
			ts := resolvedAt.Time
			item.ResolvedAt = &ts
		}
		items = append(items, item)
	}
	return items, nil
}

// ResolveReview resolves a single OPEN ReviewItem with "keep_current", "restore_base",
// or "apply_policy". When "restore_base" is chosen, the exact MVCC pre-image at
// PoisonTs - 1µs is applied as a RETCON step (D7) inside the same transaction that
// resolves the review and sets QuarantinedRows.RestoredTs (409 on APPEND_REVERSAL
// and READ_ONLY_TRACKED tables). When "apply_policy" is chosen, the table's
// APPEND_REVERSAL or DELTA_RECONCILE action is executed under human approval.
// If no OPEN review items remain, the incident moves to RESOLVED.
func ResolveReview(ctx context.Context, client *spanner.Client, incidentID string, req ResolveReviewRequest) (*ResolveReviewResult, error) {
	if incidentID == "" {
		return nil, fmt.Errorf("%w: incident_id is required", ErrInvalidInput)
	}
	if req.TableName == "" || req.RowKey == "" {
		return nil, fmt.Errorf("%w: table and row_key are required", ErrInvalidInput)
	}
	if req.Choice != store.ReviewChoiceKeepCurrent &&
		req.Choice != store.ReviewChoiceRestoreBase &&
		req.Choice != store.ReviewChoiceApplyPolicy {
		return nil, fmt.Errorf("%w: choice must be %q, %q, or %q",
			ErrInvalidInput, store.ReviewChoiceKeepCurrent, store.ReviewChoiceRestoreBase, store.ReviewChoiceApplyPolicy)
	}
	if req.ResolvedBy == "" {
		return nil, fmt.Errorf("%w: resolved_by is required", ErrInvalidInput)
	}

	var (
		table     store.Table
		pkKey     spanner.Key
		baseSnap  *RowSnapshot
		applyHist *historicalRowData
	)

	catalog, err := store.LoadCatalog(ctx, client)
	if err != nil {
		return nil, fmt.Errorf("load catalog: %w", err)
	}
	var ok bool
	table, ok = catalog[req.TableName]
	if !ok {
		return nil, fmt.Errorf("%w: unknown business table %q", ErrInvalidInput, req.TableName)
	}
	pkKey, err = table.SpannerKey(req.RowKey)
	if err != nil {
		return nil, fmt.Errorf("%w: invalid row_key %q for %s: %v", ErrInvalidInput, req.RowKey, req.TableName, err)
	}

	effPolicy := table.EffectivePolicy()
	if req.Choice == store.ReviewChoiceRestoreBase &&
		(effPolicy == store.PolicyAppendReversal || effPolicy == store.PolicyReadOnlyTracked) {
		return nil, fmt.Errorf("%w: restore_base is not allowed for table %s with policy %s", ErrConflict, table.Name, effPolicy)
	}
	if req.Choice == store.ReviewChoiceApplyPolicy &&
		effPolicy != store.PolicyAppendReversal && effPolicy != store.PolicyDeltaReconcile {
		return nil, fmt.Errorf("%w: apply_policy is only supported for APPEND_REVERSAL and DELTA_RECONCILE tables (table %s has policy %s)", ErrInvalidChoice, table.Name, effPolicy)
	}

	// For restore_base or apply_policy on DELTA_RECONCILE, fetch immutable historical MVCC
	// snapshots outside the write transaction.
	if req.Choice == store.ReviewChoiceRestoreBase ||
		(req.Choice == store.ReviewChoiceApplyPolicy && effPolicy == store.PolicyDeltaReconcile) {
		ro := client.ReadOnlyTransaction()
		reviewRow, err := ro.ReadRow(ctx, store.TableReviewItems, spanner.Key{incidentID, req.TableName, req.RowKey}, []string{"Reason", "Status", "Choice"})
		if err != nil {
			ro.Close()
			if spanner.ErrCode(err) == codes.NotFound {
				return nil, fmt.Errorf("%w: review item (%s, %s, %s)", ErrNotFound, incidentID, req.TableName, req.RowKey)
			}
			return nil, fmt.Errorf("read ReviewItems: %w", err)
		}
		var reason, status string
		var existingChoice spanner.NullString
		if err := reviewRow.Columns(&reason, &status, &existingChoice); err != nil {
			ro.Close()
			return nil, fmt.Errorf("scan ReviewItems: %w", err)
		}
		if status == store.ReviewStatusOpen && reason == store.ReviewReasonRetentionExpired {
			ro.Close()
			return nil, fmt.Errorf("%w: cannot %s when reason is %s", ErrInvalidChoice, req.Choice, reason)
		}

		var poisonTs time.Time
		var commitTimes []time.Time
		if status == store.ReviewStatusOpen {
			qRow, err := ro.ReadRow(ctx, store.TableQuarantinedRows, spanner.Key{req.TableName, req.RowKey, incidentID}, []string{"PoisonTs"})
			if err != nil {
				ro.Close()
				if spanner.ErrCode(err) == codes.NotFound {
					return nil, fmt.Errorf("%w: quarantined row (%s, %s, %s)", ErrNotFound, req.TableName, req.RowKey, incidentID)
				}
				return nil, fmt.Errorf("read QuarantinedRows: %w", err)
			}
			if err := qRow.Columns(&poisonTs); err != nil {
				ro.Close()
				return nil, fmt.Errorf("scan QuarantinedRows: %w", err)
			}
			if req.Choice == store.ReviewChoiceApplyPolicy {
				commitTimes, err = loadIncidentRowCommitTimes(ctx, ro, incidentID, req.TableName, req.RowKey)
				if err != nil {
					ro.Close()
					return nil, err
				}
				if len(commitTimes) == 0 {
					commitTimes = []time.Time{poisonTs}
				}
			}
		}
		ro.Close()

		if status == store.ReviewStatusOpen {
			if req.Choice == store.ReviewChoiceRestoreBase {
				var expired bool
				baseSnap, expired, err = ReadRowAtTimestamp(ctx, client, table, pkKey, poisonTs.Add(-time.Microsecond))
				if err != nil {
					return nil, fmt.Errorf("read MVCC pre-image for (%s, %s): %w", req.TableName, req.RowKey, err)
				}
				if expired {
					return nil, fmt.Errorf("%w: historical pre-image for (%s, %s) expired past version retention", ErrInvalidChoice, req.TableName, req.RowKey)
				}
			} else {
				h, err := fetchHistoricalRow(ctx, client, table, RowTarget{
					TableName:   req.TableName,
					RowKey:      req.RowKey,
					CommitTimes: commitTimes,
				})
				if err != nil {
					return nil, err
				}
				if h.RetentionExpired {
					return nil, fmt.Errorf("%w: historical snapshots for (%s, %s) expired past version retention", ErrInvalidChoice, req.TableName, req.RowKey)
				}
				applyHist = &h
			}
		}
	}

	var result ResolveReviewResult
	_, err = client.ReadWriteTransaction(ctx, func(ctx context.Context, txn *spanner.ReadWriteTransaction) error {
		// Reset result on Spanner retries.
		result = ResolveReviewResult{
			IncidentID: incidentID,
			TableName:  req.TableName,
			RowKey:     req.RowKey,
			Choice:     req.Choice,
			ResolvedBy: req.ResolvedBy,
		}

		// 1. All reads BEFORE buffering any PENDING_COMMIT_TIMESTAMP() mutations.
		incRow, err := txn.ReadRow(ctx, store.TableIncidents, spanner.Key{incidentID}, []string{"Phase"})
		if err != nil {
			if spanner.ErrCode(err) == codes.NotFound {
				return fmt.Errorf("%w: incident %s", ErrNotFound, incidentID)
			}
			return fmt.Errorf("read incident %s: %w", incidentID, err)
		}
		var incidentPhase string
		if err := incRow.Columns(&incidentPhase); err != nil {
			return fmt.Errorf("scan incident %s: %w", incidentID, err)
		}

		revRow, err := txn.ReadRow(ctx, store.TableReviewItems, spanner.Key{incidentID, req.TableName, req.RowKey}, []string{"Reason", "Status", "Choice", "ResolvedBy"})
		if err != nil {
			if spanner.ErrCode(err) == codes.NotFound {
				return fmt.Errorf("%w: review item (%s, %s, %s)", ErrNotFound, incidentID, req.TableName, req.RowKey)
			}
			return fmt.Errorf("read review item: %w", err)
		}
		var reason, status string
		var existingChoice, existingResolvedBy spanner.NullString
		if err := revRow.Columns(&reason, &status, &existingChoice, &existingResolvedBy); err != nil {
			return fmt.Errorf("scan review item: %w", err)
		}

		if status == store.ReviewStatusResolved {
			if existingChoice.Valid && existingChoice.StringVal == req.Choice {
				result.IncidentPhase = incidentPhase
				result.AlreadyResolved = true
				if existingResolvedBy.Valid {
					result.ResolvedBy = existingResolvedBy.StringVal
				}
				return nil
			}
			return fmt.Errorf("%w: review item already resolved with choice %q", ErrConflict, existingChoice.StringVal)
		}

		if req.Choice == store.ReviewChoiceRestoreBase && reason == store.ReviewReasonRetentionExpired {
			return fmt.Errorf("%w: cannot restore_base when reason is %s", ErrInvalidChoice, reason)
		}

		// Read current business row inside the write transaction.
		// For restore_base we need to know whether the row currently exists; for keep_current
		// we check whether RetconStepId still points at a QUARANTINED step (e.g. rogue write
		// or interleaved poison) so we can re-stamp only tracking columns without touching data.
		var currentSnap *RowSnapshot
		var needCleanStepRestamp bool
		var txnNow time.Time
		var actionHoldSeconds int64 = store.DefaultHoldSeconds
		sidecar := table.IsSidecar()

		switch req.Choice {
		case store.ReviewChoiceRestoreBase:
			currentSnap, _, err = ReadRowSnapshot(ctx, txn, table, pkKey)
			if err != nil {
				return fmt.Errorf("read current row (%s, %s): %w", req.TableName, req.RowKey, err)
			}
			if baseSnap == nil && currentSnap != nil {
				blocked, err := hasBlockingChildForDelete(ctx, txn, catalog, table, req.RowKey, currentSnap)
				if err != nil {
					return err
				}
				if blocked {
					return fmt.Errorf("%w: cannot delete %s(%s): live referencing child rows remain", ErrConflict, table.Name, req.RowKey)
				}
			}

		case store.ReviewChoiceApplyPolicy:
			currentSnap, _, err = ReadRowSnapshot(ctx, txn, table, pkKey)
			if err != nil {
				return fmt.Errorf("read current row (%s, %s): %w", req.TableName, req.RowKey, err)
			}
			if currentSnap == nil {
				return fmt.Errorf("%w: cannot apply_policy on absent row %s(%s)", ErrConflict, table.Name, req.RowKey)
			}
			if effPolicy == store.PolicyAppendReversal {
				txnNow, err = readTxnCurrentTimestamp(ctx, txn)
				if err != nil {
					return err
				}
				if cfg := table.Policy.ReversalConfig; cfg != nil && cfg.EffectiveMode() == store.ReversalModeAction {
					at := strings.TrimSpace(cfg.ActionType)
					if at != "" {
						actionHoldSeconds, err = readEscrowHoldSeconds(ctx, txn, at)
						if err != nil {
							return err
						}
					}
				}
			}

		default: // keep_current
			if effPolicy != store.PolicyReadOnlyTracked || sidecar {
				var curRow *spanner.Row
				if sidecar {
					curRow, err = txn.ReadRow(ctx, store.TableRowHeads, spanner.Key{table.Name, req.RowKey}, []string{"LastStepId"})
				} else {
					curRow, err = txn.ReadRow(ctx, table.Name, pkKey, []string{store.ColRetconStepID})
				}
				if err != nil && spanner.ErrCode(err) != codes.NotFound {
					return fmt.Errorf("read current step id (%s, %s): %w", req.TableName, req.RowKey, err)
				}
				if err == nil {
					var curStepID spanner.NullString
					if err := curRow.Columns(&curStepID); err != nil {
						return fmt.Errorf("scan current step id (%s, %s): %w", req.TableName, req.RowKey, err)
					}
					if curStepID.Valid && curStepID.StringVal != "" {
						stepRow, err := txn.ReadRow(ctx, store.TableAgentSteps, spanner.Key{curStepID.StringVal}, []string{"Status"})
						if err != nil && spanner.ErrCode(err) != codes.NotFound {
							return fmt.Errorf("read AgentSteps(%s): %w", curStepID.StringVal, err)
						}
						if err == nil {
							var st string
							if err := stepRow.Columns(&st); err != nil {
								return fmt.Errorf("scan AgentSteps(%s): %w", curStepID.StringVal, err)
							}
							if st == store.StepStatusQuarantined {
								needCleanStepRestamp = true
							}
						}
					}
				}
			}
		}

		// Check whether any other review items remain OPEN or any other quarantined rows remain unrestored.
		otherOpenReviews, err := countOtherOpenReviews(ctx, txn, incidentID, req.TableName, req.RowKey)
		if err != nil {
			return err
		}
		otherUnrestored, err := countOtherUnrestoredRows(ctx, txn, incidentID, req.TableName, req.RowKey)
		if err != nil {
			return err
		}

		// 2. Buffer all mutations atomically.
		var muts []*spanner.Mutation

		switch req.Choice {
		case store.ReviewChoiceRestoreBase:
			stepID := uuid.NewString()
			var writes []store.Write
			var rowMut *spanner.Mutation
			var headMut *spanner.Mutation

			if baseSnap == nil {
				// EDITED_INSERT: base did not exist, so restore_base deletes the row if still present.
				if currentSnap != nil {
					writes = []store.Write{{
						TableName: table.Name,
						RowKey:    req.RowKey,
						Op:        store.OpDelete,
					}}
					rowMut = spanner.Delete(table.Name, pkKey)
					if sidecar {
						headMut = store.RowHeadDelete(table.Name, req.RowKey)
					}
				}
			} else {
				colMap := make(map[string]any, len(baseSnap.Columns)+2)
				for col, cv := range baseSnap.Columns {
					colMap[col] = cv.Raw
				}
				if sidecar {
					headMut = store.RowHeadUpsert(table.Name, req.RowKey, stepID)
				} else {
					colMap[store.ColRetconStepID] = stepID
					colMap[store.ColRetconCommitTs] = spanner.CommitTimestamp
				}

				if currentSnap != nil {
					writes = []store.Write{{
						TableName: table.Name,
						RowKey:    req.RowKey,
						Op:        store.OpUpdate,
					}}
					rowMut = spanner.UpdateMap(table.Name, colMap)
				} else {
					writes = []store.Write{{
						TableName: table.Name,
						RowKey:    req.RowKey,
						Op:        store.OpInsert,
					}}
					rowMut = spanner.InsertMap(table.Name, colMap)
				}
			}

			if len(writes) > 0 {
				muts = append(muts, store.RetconStep(stepID, incidentID, writes)...)
				muts = append(muts, rowMut)
				if headMut != nil {
					muts = append(muts, headMut)
				}
				result.RetconStepID = stepID
			}

		case store.ReviewChoiceApplyPolicy:
			stepID := uuid.NewString()
			switch effPolicy {
			case store.PolicyAppendReversal:
				ignored := buildIgnoredSet(nil)
				rev, err := buildReversalMutations(
					incidentID, stepID, table, req.RowKey, pkKey,
					currentSnap, snapshotToDisplay(currentSnap, ignored), txnNow, actionHoldSeconds,
				)
				if err != nil {
					return fmt.Errorf("%w: %v", ErrConflict, err)
				}
				if len(rev.writes) > 0 || rev.needRetconStep {
					muts = append(muts, store.RetconStep(stepID, incidentID, rev.writes)...)
					muts = append(muts, rev.bizMuts...)
					result.RetconStepID = stepID
				}
				muts = append(muts, rev.metaMuts...)

			case store.PolicyDeltaReconcile:
				if applyHist == nil || len(applyHist.Commits) == 0 || applyHist.Commits[0].Before == nil {
					return fmt.Errorf("%w: cannot apply DELTA_RECONCILE without historical pre-images", ErrConflict)
				}
				reconcileVals, err := computeApprovedDeltaReconcile(table, applyHist.Commits, currentSnap)
				if err != nil {
					return fmt.Errorf("%w: %v", ErrConflict, err)
				}
				colMap := make(map[string]any, len(table.PrimaryKey)+len(reconcileVals)+2)
				for i, pk := range table.PrimaryKey {
					colMap[pk.Name] = pkKey[i]
				}
				for col, cv := range reconcileVals {
					colMap[col] = cv.Raw
				}
				writes := []store.Write{{
					TableName: table.Name,
					RowKey:    req.RowKey,
					Op:        store.OpUpdate,
				}}
				var headMut *spanner.Mutation
				if sidecar {
					headMut = store.RowHeadUpsert(table.Name, req.RowKey, stepID)
				} else {
					colMap[store.ColRetconStepID] = stepID
					colMap[store.ColRetconCommitTs] = spanner.CommitTimestamp
				}
				muts = append(muts, store.RetconStep(stepID, incidentID, writes)...)
				muts = append(muts, spanner.UpdateMap(table.Name, colMap))
				if headMut != nil {
					muts = append(muts, headMut)
				}
				result.RetconStepID = stepID
			}

		default: // keep_current
			if needCleanStepRestamp {
				// Keep all business columns verbatim, but replace the quarantined writer step
				// with a clean RETCON step so future SDK readers are not blocked by commit gate rule 1.
				// For SIDECAR tables, update only retcon.RowHeads without mutating the customer table.
				stepID := uuid.NewString()
				if sidecar {
					muts = append(muts, store.RetconStep(stepID, incidentID, nil)...)
					muts = append(muts, store.RowHeadUpsert(table.Name, req.RowKey, stepID))
				} else {
					colMap := make(map[string]any, len(table.PrimaryKey)+2)
					for i, pk := range table.PrimaryKey {
						colMap[pk.Name] = pkKey[i]
					}
					colMap[store.ColRetconStepID] = stepID
					colMap[store.ColRetconCommitTs] = spanner.CommitTimestamp
					writes := []store.Write{{
						TableName: table.Name,
						RowKey:    req.RowKey,
						Op:        store.OpUpdate,
					}}
					muts = append(muts, store.RetconStep(stepID, incidentID, writes)...)
					muts = append(muts, spanner.UpdateMap(table.Name, colMap))
				}
				result.RetconStepID = stepID
			}
		}

		muts = append(muts, spanner.UpdateMap(store.TableReviewItems, map[string]any{
			"IncidentId": incidentID,
			"TableName":  req.TableName,
			"RowKey":     req.RowKey,
			"Status":     store.ReviewStatusResolved,
			"Choice":     req.Choice,
			"ResolvedBy": req.ResolvedBy,
			"ResolvedAt": spanner.CommitTimestamp,
		}))

		muts = append(muts, spanner.UpdateMap(store.TableQuarantinedRows, map[string]any{
			"TableName":  req.TableName,
			"RowKey":     req.RowKey,
			"IncidentId": incidentID,
			"RestoredTs": spanner.CommitTimestamp,
		}))

		if otherOpenReviews == 0 && otherUnrestored == 0 {
			muts = append(muts, spanner.UpdateMap(store.TableIncidents, map[string]any{
				"IncidentId": incidentID,
				"Phase":      store.IncidentPhaseResolved,
				"ResolvedAt": spanner.CommitTimestamp,
			}))
			result.IncidentPhase = store.IncidentPhaseResolved
		} else {
			result.IncidentPhase = incidentPhase
		}

		return txn.BufferWrite(muts)
	})
	if err != nil {
		if IsCheckConstraintViolation(err) {
			return nil, fmt.Errorf("%w: %v", ErrConflict, err)
		}
		return nil, err
	}
	return &result, nil
}

func loadIncidentRowCommitTimes(ctx context.Context, ro *spanner.ReadOnlyTransaction, incidentID, tableName, rowKey string) ([]time.Time, error) {
	stmt := spanner.Statement{
		SQL: `SELECT rw.CommitTs
		      FROM retcon.RowWrites@{FORCE_INDEX=` + "`retcon.RowWritesByRow`" + `} rw
		      JOIN retcon.AgentSteps s ON s.StepId = rw.StepId
		      WHERE rw.TableName = @tableName
		        AND rw.RowKey = @rowKey
		        AND s.IncidentId = @incidentID
		      ORDER BY rw.CommitTs ASC`,
		Params: map[string]any{
			"tableName":  tableName,
			"rowKey":     rowKey,
			"incidentID": incidentID,
		},
	}
	iter := ro.Query(ctx, stmt)
	defer iter.Stop()
	var times []time.Time
	for {
		row, err := iter.Next()
		if err == iterator.Done {
			return dedupeAndSortTimes(times), nil
		}
		if err != nil {
			return nil, fmt.Errorf("query incident row commit times: %w", err)
		}
		var ts time.Time
		if err := row.Columns(&ts); err != nil {
			return nil, fmt.Errorf("scan incident row commit time: %w", err)
		}
		times = append(times, ts)
	}
}

func computeApprovedDeltaReconcile(table store.Table, commits []CommitSnapshots, currentSnap *RowSnapshot) (map[string]ColumnValue, error) {
	ignored := buildIgnoredSet(nil)
	pkSet := make(map[string]bool, len(table.PrimaryKey))
	for _, pk := range table.PrimaryKey {
		pkSet[pk.Name] = true
	}
	deltaSet := make(map[string]bool, len(table.Policy.DeltaColumns))
	for _, col := range table.Policy.DeltaColumns {
		if !ignored[col] && !pkSet[col] {
			deltaSet[col] = true
		}
	}

	poisonSet := make(map[string]bool)
	for _, c := range commits {
		for col := range diffSnapshots(c.Before, c.After, ignored) {
			poisonSet[col] = true
		}
	}

	out := make(map[string]ColumnValue)
	for _, col := range sortedKeys(poisonSet) {
		if !deltaSet[col] {
			continue
		}
		curVal, ok := currentSnap.Columns[col]
		if !ok || isNullColumnValue(curVal) {
			return nil, fmt.Errorf("delta column %q is NULL in current row", col)
		}
		pairs := make([]DeltaPair, 0, len(commits))
		for _, c := range commits {
			if c.Before == nil || c.After == nil {
				return nil, fmt.Errorf("delta column %q missing snapshot around poisoned commit", col)
			}
			bVal, bok := c.Before.Columns[col]
			aVal, aok := c.After.Columns[col]
			if !bok || !aok || isNullColumnValue(bVal) || isNullColumnValue(aVal) {
				return nil, fmt.Errorf("delta column %q was NULL in poisoned commit", col)
			}
			pairs = append(pairs, DeltaPair{Before: bVal, After: aVal})
		}
		reconciled, err := SubtractPoisonDeltas(curVal, pairs)
		if err != nil {
			return nil, fmt.Errorf("reconcile column %q: %w", col, err)
		}
		out[col] = reconciled
	}
	if len(out) == 0 {
		return nil, fmt.Errorf("no poisoned delta columns found for table %s", table.Name)
	}
	return out, nil
}

func countOtherOpenReviews(ctx context.Context, txn *spanner.ReadWriteTransaction, incidentID, tableName, rowKey string) (int64, error) {
	stmt := spanner.Statement{
		SQL: `SELECT COUNT(*) FROM retcon.ReviewItems
		      WHERE IncidentId = @incidentID
		        AND Status = @openStatus
		        AND NOT (TableName = @tableName AND RowKey = @rowKey)`,
		Params: map[string]any{
			"incidentID": incidentID,
			"openStatus": store.ReviewStatusOpen,
			"tableName":  tableName,
			"rowKey":     rowKey,
		},
	}
	iter := txn.Query(ctx, stmt)
	defer iter.Stop()
	row, err := iter.Next()
	if err != nil {
		return 0, fmt.Errorf("count open reviews: %w", err)
	}
	var count int64
	if err := row.Columns(&count); err != nil {
		return 0, fmt.Errorf("scan open reviews count: %w", err)
	}
	return count, nil
}

func countOtherUnrestoredRows(ctx context.Context, txn *spanner.ReadWriteTransaction, incidentID, tableName, rowKey string) (int64, error) {
	stmt := spanner.Statement{
		SQL: `SELECT COUNT(*) FROM retcon.QuarantinedRows
		      WHERE IncidentId = @incidentID
		        AND RestoredTs IS NULL
		        AND NOT (TableName = @tableName AND RowKey = @rowKey)`,
		Params: map[string]any{
			"incidentID": incidentID,
			"tableName":  tableName,
			"rowKey":     rowKey,
		},
	}
	iter := txn.Query(ctx, stmt)
	defer iter.Stop()
	row, err := iter.Next()
	if err != nil {
		return 0, fmt.Errorf("count unrestored quarantined rows: %w", err)
	}
	var count int64
	if err := row.Columns(&count); err != nil {
		return 0, fmt.Errorf("scan unrestored count: %w", err)
	}
	return count, nil
}

func decodeNullJSON(nj spanner.NullJSON) any {
	if !nj.Valid {
		return nil
	}
	// nj.Value may already be decoded or json.RawMessage; normalize via round-trip if needed.
	switch v := nj.Value.(type) {
	case json.RawMessage:
		var out any
		if err := json.Unmarshal(v, &out); err == nil {
			return out
		}
		return string(v)
	default:
		return v
	}
}
