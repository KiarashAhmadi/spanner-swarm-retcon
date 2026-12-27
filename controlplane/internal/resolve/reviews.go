package resolve

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"time"

	"cloud.google.com/go/spanner"
	"github.com/google/uuid"
	"google.golang.org/api/iterator"
	"google.golang.org/grpc/codes"

	"github.com/KiarashAhmadi/spanner-swarm-retcon/controlplane/internal/lineage"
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
		table       store.Table
		pkKey       spanner.Key
		baseSnap    *RowSnapshot
		applyHist   *historicalRowData
		coneStepSet map[string]bool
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
		ro := client.ReadOnlyTransaction().WithTimestampBound(spanner.StrongRead())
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
				incRow, err := ro.ReadRow(ctx, store.TableIncidents, spanner.Key{incidentID}, []string{"FlaggedStepId"})
				if err != nil {
					ro.Close()
					if spanner.ErrCode(err) == codes.NotFound {
						return nil, fmt.Errorf("%w: incident %s", ErrNotFound, incidentID)
					}
					return nil, fmt.Errorf("read incident %s: %w", incidentID, err)
				}
				var flaggedStepID string
				if err := incRow.Columns(&flaggedStepID); err != nil {
					ro.Close()
					return nil, fmt.Errorf("scan incident %s: %w", incidentID, err)
				}

				cone, err := lineage.BlastRadius(ctx, ro, flaggedStepID, incidentID)
				if err != nil && !errors.Is(err, lineage.ErrStepNotFound) {
					ro.Close()
					return nil, fmt.Errorf("blast radius for incident %s: %w", incidentID, err)
				}
				coneStepSet = make(map[string]bool)
				if cone != nil {
					for _, sid := range cone.StepIDs() {
						coneStepSet[sid] = true
					}
					for _, r := range cone.Rows {
						if r.TableName == req.TableName && r.RowKey == req.RowKey {
							commitTimes = append(commitTimes, r.CommitTimes...)
						}
					}
				}
				if len(coneStepSet) == 0 {
					coneStepSet, err = loadIncidentStepIDs(ctx, ro, incidentID)
					if err != nil {
						ro.Close()
						return nil, err
					}
				}
				if len(commitTimes) == 0 {
					commitTimes, err = loadIncidentRowCommitTimes(ctx, ro, incidentID, req.TableName, req.RowKey)
					if err != nil {
						ro.Close()
						return nil, err
					}
				}
				if len(commitTimes) == 0 {
					commitTimes = []time.Time{poisonTs}
				}
				commitTimes = dedupeAndSortTimes(commitTimes)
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

		if (req.Choice == store.ReviewChoiceRestoreBase ||
			(req.Choice == store.ReviewChoiceApplyPolicy && effPolicy == store.PolicyDeltaReconcile)) &&
			reason == store.ReviewReasonRetentionExpired {
			return fmt.Errorf("%w: cannot %s when reason is %s", ErrInvalidChoice, req.Choice, reason)
		}

		// Read current business row inside the write transaction.
		// For restore_base we need to know whether the row currently exists; for keep_current
		// we check whether RetconStepId still points at a QUARANTINED step (e.g. rogue write
		// or interleaved poison) so we can re-stamp only tracking columns without touching data.
		var currentSnap *RowSnapshot
		var needCleanStepRestamp bool
		var txnNow time.Time
		actionHoldPolicy := escrowHoldPolicy{holdSeconds: store.DefaultHoldSeconds}
		var deltaPlan *RowPlan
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
			switch effPolicy {
			case store.PolicyAppendReversal:
				if currentSnap == nil {
					return fmt.Errorf("%w: cannot apply_policy on absent row %s(%s)", ErrConflict, table.Name, req.RowKey)
				}
				txnNow, err = readTxnCurrentTimestamp(ctx, txn)
				if err != nil {
					return err
				}
				if cfg := table.Policy.ReversalConfig; cfg != nil && cfg.EffectiveMode() == store.ReversalModeAction {
					at := strings.TrimSpace(cfg.ActionType)
					if at != "" {
						actionHoldPolicy, err = readEscrowHoldPolicy(ctx, txn, at)
						if err != nil {
							return err
						}
					}
				}

			case store.PolicyDeltaReconcile:
				if applyHist == nil || len(applyHist.Commits) == 0 {
					return fmt.Errorf("%w: cannot apply DELTA_RECONCILE for %s(%s) without historical snapshots; operator must choose keep_current or restore_base",
						ErrConflict, table.Name, req.RowKey)
				}
				cleanWriteAfter, err := hasCleanWriteAfterPoison(ctx, txn, req.TableName, req.RowKey, applyHist.Target.CommitTimes, coneStepSet)
				if err != nil {
					return fmt.Errorf("check clean write (%s, %s): %w", req.TableName, req.RowKey, err)
				}
				p := PlanRow(RowHistory{
					TableName:             req.TableName,
					RowKey:                req.RowKey,
					PKColumns:             table.PrimaryKeyNames(),
					Policy:                table.Policy,
					RetentionExpired:      applyHist.RetentionExpired,
					CleanWriteAfterPoison: cleanWriteAfter,
					Commits:               applyHist.Commits,
					Current:               currentSnap,
				})
				if p.Action == PlanReview {
					detail := string(p.ReviewReason)
					if len(p.ConflictColumns) > 0 {
						detail = fmt.Sprintf("%s on %s", p.ReviewReason, strings.Join(p.ConflictColumns, ", "))
					}
					return fmt.Errorf("%w: DELTA_RECONCILE cannot reconcile %s(%s) (%s); operator must choose keep_current or restore_base",
						ErrConflict, table.Name, req.RowKey, detail)
				}
				if p.Action != PlanReconcile {
					return fmt.Errorf("%w: DELTA_RECONCILE planned %s for %s(%s) instead of RECONCILE; operator must choose keep_current or restore_base",
						ErrConflict, p.Action, table.Name, req.RowKey)
				}
				deltaPlan = &p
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
					currentSnap, snapshotToDisplay(currentSnap, ignored), txnNow, actionHoldPolicy,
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
				colMap := make(map[string]any, len(table.PrimaryKey)+len(deltaPlan.RestoreValues)+2)
				for i, pk := range table.PrimaryKey {
					colMap[pk.Name] = pkKey[i]
				}
				for col, cv := range deltaPlan.RestoreValues {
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

func loadIncidentStepIDs(ctx context.Context, ro *spanner.ReadOnlyTransaction, incidentID string) (map[string]bool, error) {
	stmt := spanner.Statement{
		SQL: `SELECT StepId
		      FROM retcon.AgentSteps@{FORCE_INDEX=` + "`retcon.AgentStepsByIncident`" + `}
		      WHERE IncidentId IS NOT NULL AND IncidentId = @incidentID`,
		Params: map[string]any{"incidentID": incidentID},
	}
	iter := ro.Query(ctx, stmt)
	defer iter.Stop()
	out := make(map[string]bool)
	for {
		row, err := iter.Next()
		if err == iterator.Done {
			return out, nil
		}
		if err != nil {
			return nil, fmt.Errorf("query incident step ids: %w", err)
		}
		var sid string
		if err := row.Columns(&sid); err != nil {
			return nil, fmt.Errorf("scan incident step id: %w", err)
		}
		out[sid] = true
	}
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
