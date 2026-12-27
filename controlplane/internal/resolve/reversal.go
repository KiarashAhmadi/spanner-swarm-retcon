package resolve

import (
	"context"
	"fmt"
	"strings"
	"time"

	"cloud.google.com/go/spanner"
	"github.com/google/uuid"
	"google.golang.org/grpc/codes"

	"github.com/KiarashAhmadi/spanner-swarm-retcon/controlplane/internal/store"
)

type reversalMutations struct {
	writes         []store.Write
	bizMuts        []*spanner.Mutation
	metaMuts       []*spanner.Mutation
	needRetconStep bool
}

func readTxnCurrentTimestamp(ctx context.Context, txn *spanner.ReadWriteTransaction) (time.Time, error) {
	iter := txn.Query(ctx, spanner.Statement{SQL: "SELECT CURRENT_TIMESTAMP()"})
	defer iter.Stop()
	row, err := iter.Next()
	if err != nil {
		return time.Time{}, fmt.Errorf("read CURRENT_TIMESTAMP(): %w", err)
	}
	var now time.Time
	if err := row.Columns(&now); err != nil {
		return time.Time{}, fmt.Errorf("scan CURRENT_TIMESTAMP(): %w", err)
	}
	return now.UTC(), nil
}

func readEscrowHoldSeconds(ctx context.Context, txn *spanner.ReadWriteTransaction, actionType string) (int64, error) {
	row, err := txn.ReadRow(ctx, store.TableEscrowPolicies, spanner.Key{actionType}, []string{"HoldSeconds"})
	if err != nil {
		if spanner.ErrCode(err) == codes.NotFound {
			return store.DefaultHoldSeconds, nil
		}
		return 0, fmt.Errorf("read %s(%s): %w", store.TableEscrowPolicies, actionType, err)
	}
	var holdSeconds int64
	if err := row.Columns(&holdSeconds); err != nil {
		return 0, fmt.Errorf("scan %s(%s): %w", store.TableEscrowPolicies, actionType, err)
	}
	return holdSeconds, nil
}

// buildReversalMutations constructs the atomic mutations for an APPEND_REVERSAL
// row: either inserting a compensating reversal row (mode="ROW") or enqueuing a
// compensating action under the RETCON step (mode="ACTION"), plus D22's tracking
// re-stamp on the original poisoned row without altering any business columns.
func buildReversalMutations(
	incidentID, stepID string,
	table store.Table,
	origRowKey string,
	origPKKey spanner.Key,
	currentSnap *RowSnapshot,
	currentDisplay map[string]any,
	now time.Time,
	holdSeconds int64,
) (reversalMutations, error) {
	if currentSnap == nil {
		return reversalMutations{}, fmt.Errorf("cannot build reversal for absent row (%s, %s)", table.Name, origRowKey)
	}

	cfg := table.Policy.ReversalConfig
	mode := cfg.EffectiveMode()
	sidecar := table.IsSidecar()
	var res reversalMutations

	// D22 re-stamp on the original poisoned row (never mutates business columns).
	if sidecar {
		res.needRetconStep = true
		res.metaMuts = append(res.metaMuts, store.RowHeadUpsert(table.Name, origRowKey, stepID))
	} else {
		restampCols := make(map[string]any, len(table.PrimaryKey)+2)
		for i, pk := range table.PrimaryKey {
			restampCols[pk.Name] = origPKKey[i]
		}
		restampCols[store.ColRetconStepID] = stepID
		restampCols[store.ColRetconCommitTs] = spanner.CommitTimestamp
		res.bizMuts = append(res.bizMuts, spanner.UpdateMap(table.Name, restampCols))
		res.writes = append(res.writes, store.Write{
			TableName: table.Name,
			RowKey:    origRowKey,
			Op:        store.OpUpdate,
		})
	}

	switch mode {
	case store.ReversalModeAction:
		if cfg == nil || strings.TrimSpace(cfg.ActionType) == "" {
			return reversalMutations{}, fmt.Errorf("table %s: APPEND_REVERSAL mode=ACTION requires action_type", table.Name)
		}
		actionType := strings.TrimSpace(cfg.ActionType)
		actionID := uuid.NewString()
		if holdSeconds < 0 {
			holdSeconds = store.DefaultHoldSeconds
		}
		holdUntil := now.UTC().Add(time.Duration(holdSeconds) * time.Second)
		payload := map[string]any{
			"table":        table.Name,
			"row_key":      origRowKey,
			"incident_id":  incidentID,
			"original_row": currentDisplay,
		}
		res.needRetconStep = true
		res.metaMuts = append(res.metaMuts,
			spanner.InsertMap(store.TableActions, map[string]any{
				"ActionId":   actionID,
				"StepId":     stepID,
				"ActionType": actionType,
				"Payload":    spanner.NullJSON{Value: payload, Valid: true},
				"Status":     store.ActionStatusPending,
				"HoldUntil":  holdUntil,
				"CreatedAt":  spanner.CommitTimestamp,
			}),
			spanner.Send(
				store.QueueAction,
				spanner.Key{actionID},
				spanner.NullJSON{Value: map[string]any{"action_type": actionType}, Valid: true},
				spanner.WithDeliveryTime(holdUntil),
			),
		)
		return res, nil

	case store.ReversalModeRow:
		colMap := make(map[string]any, len(currentSnap.Columns)+2)
		for col, cv := range currentSnap.Columns {
			if store.IsTrackingColumn(col) {
				continue
			}
			colMap[col] = cv.Raw
		}

		if cfg != nil {
			for _, col := range cfg.NegateColumns {
				cv, ok := currentSnap.Columns[col]
				if !ok {
					return reversalMutations{}, fmt.Errorf("table %s: negate_columns references missing column %q", table.Name, col)
				}
				negated, err := NegateColumnValue(cv)
				if err != nil {
					return reversalMutations{}, fmt.Errorf("table %s: negate column %q: %w", table.Name, col, err)
				}
				colMap[col] = negated.Raw
			}

			for col, val := range cfg.SetColumns {
				colMeta, ok := table.ByName[col]
				if !ok {
					return reversalMutations{}, fmt.Errorf("table %s: set_columns references unknown column %q", table.Name, col)
				}
				typed, err := convertJSONValueToSpanner(val, colMeta)
				if err != nil {
					return reversalMutations{}, fmt.Errorf("table %s: set_columns[%q]: %w", table.Name, col, err)
				}
				colMap[col] = typed
			}

			if refColName := strings.TrimSpace(cfg.ReferenceColumn); refColName != "" {
				refVal, err := resolveReversalReference(table, cfg, origRowKey, currentSnap)
				if err != nil {
					return reversalMutations{}, err
				}
				colMap[refColName] = refVal
			}

			if incColName := strings.TrimSpace(cfg.IncidentColumn); incColName != "" {
				if _, ok := table.ByName[incColName]; !ok {
					return reversalMutations{}, fmt.Errorf("table %s: incident_column references unknown column %q", table.Name, incColName)
				}
				colMap[incColName] = incidentID
			}

			for col, directive := range cfg.KeyColumns {
				colMeta, ok := table.ByName[col]
				if !ok {
					return reversalMutations{}, fmt.Errorf("table %s: key_columns references unknown column %q", table.Name, col)
				}
				switch strings.ToUpper(strings.TrimSpace(directive)) {
				case store.ReversalKeyGenerateUUID:
					u := uuid.New()
					if colMeta.BaseType == "UUID" {
						colMap[col] = u
					} else {
						colMap[col] = u.String()
					}
				case store.ReversalKeyCommitTimestamp:
					colMap[col] = now.UTC()
				default:
					return reversalMutations{}, fmt.Errorf("table %s: unsupported key_columns directive %q for %s", table.Name, directive, col)
				}
			}
		}

		revRowKey, err := table.RowKeyFromValues(colMap)
		if err != nil {
			return reversalMutations{}, fmt.Errorf("table %s: encode reversal row key: %w", table.Name, err)
		}
		if revRowKey == origRowKey {
			return reversalMutations{}, fmt.Errorf("table %s: reversal row key %s collides with original row key (configure key_columns)", table.Name, revRowKey)
		}

		if sidecar {
			res.metaMuts = append(res.metaMuts, store.RowHeadUpsert(table.Name, revRowKey, stepID))
		} else {
			colMap[store.ColRetconStepID] = stepID
			colMap[store.ColRetconCommitTs] = spanner.CommitTimestamp
		}
		res.bizMuts = append(res.bizMuts, spanner.InsertMap(table.Name, colMap))
		res.writes = append(res.writes, store.Write{
			TableName: table.Name,
			RowKey:    revRowKey,
			Op:        store.OpInsert,
		})
		return res, nil

	default:
		return reversalMutations{}, fmt.Errorf("table %s: unsupported reversal mode %q", table.Name, mode)
	}
}

func resolveReversalReference(table store.Table, cfg *store.ReversalConfig, origRowKey string, currentSnap *RowSnapshot) (any, error) {
	refColName := strings.TrimSpace(cfg.ReferenceColumn)
	refCol, ok := table.ByName[refColName]
	if !ok {
		return nil, fmt.Errorf("table %s: reference_column references unknown column %q", table.Name, refColName)
	}

	pickPK := func(pk store.Column) (any, bool) {
		cv, exists := currentSnap.Columns[pk.Name]
		if !exists {
			return nil, false
		}
		if pk.BaseType == refCol.BaseType {
			return cv.Raw, true
		}
		if refCol.BaseType == "STRING" {
			return fmt.Sprint(cv.Display), true
		}
		return nil, false
	}

	if len(table.PrimaryKey) == 1 {
		if v, ok := pickPK(table.PrimaryKey[0]); ok {
			return v, nil
		}
	}

	// For composite PKs (e.g. (AccountId, PostedAt, EntryId) with EntryId=GENERATE_UUID),
	// prefer a unique PK column configured with GENERATE_UUID.
	var genPKs []store.Column
	for _, pk := range table.PrimaryKey {
		if dir, ok := cfg.KeyColumns[pk.Name]; ok && strings.EqualFold(strings.TrimSpace(dir), store.ReversalKeyGenerateUUID) {
			genPKs = append(genPKs, pk)
		}
	}
	if len(genPKs) == 1 {
		if v, ok := pickPK(genPKs[0]); ok {
			return v, nil
		}
	}

	if refCol.BaseType == "STRING" {
		return origRowKey, nil
	}
	return nil, fmt.Errorf("table %s: cannot derive %s value for reference_column %q", table.Name, refCol.BaseType, refColName)
}
