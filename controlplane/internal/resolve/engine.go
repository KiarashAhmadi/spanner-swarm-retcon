package resolve

import (
	"context"
	"fmt"
	"sort"
	"time"

	"cloud.google.com/go/spanner"
	"github.com/google/uuid"
	"google.golang.org/api/iterator"
	"google.golang.org/grpc/codes"

	"github.com/KiarashAhmadi/spanner-swarm-retcon/controlplane/internal/store"
)

// DefaultBatchSize is the maximum number of business rows resolved in one transaction.
const DefaultBatchSize = 25

// RowTarget identifies one contaminated business row and all contaminated commit timestamps on it.
type RowTarget struct {
	TableName   string
	RowKey      string
	CommitTimes []time.Time
}

// ConeInput is the minimal blast-radius data required by preview and resolve.
type ConeInput struct {
	Steps    []string
	Rows     []RowTarget
	Actions  []ActionPreview
	Handoffs []HandoffPreview
}

// PreviewResult is returned by dry-run blast-radius preview (M3.1, I12).
type PreviewResult struct {
	StepID   string           `json:"step_id"`
	Steps    []string         `json:"steps"`
	Rows     []RowPlan        `json:"rows"`
	Actions  []ActionPreview  `json:"actions"`
	Handoffs []HandoffPreview `json:"handoffs"`
	Summary  PlanSummary      `json:"summary"`
}

// ResolveResult is returned by surgical resolve (M3.2–M3.3, I6, I7, I8).
type ResolveResult struct {
	IncidentID   string      `json:"incident_id"`
	Phase        string      `json:"phase"`
	Rows         []RowPlan   `json:"rows"`
	OpenReviews  int         `json:"open_reviews"`
	RetconSteps  []string    `json:"retcon_steps,omitempty"`
	Summary      PlanSummary `json:"summary"`
	AlreadyFinal bool        `json:"already_final,omitempty"`
}

// Options configures optional batching and test hooks for crash-resume testing (I8).
type Options struct {
	// BatchSize overrides DefaultBatchSize when > 0.
	BatchSize int
	// AfterBatchHook, if set, is invoked after each committed batch transaction.
	// Returning a non-nil error aborts resolve before the next batch (used to test I8 crash/resume).
	AfterBatchHook func(batchIndex int) error
}

type historicalRowData struct {
	Target           RowTarget
	Table            store.Table
	PKKey            spanner.Key
	RetentionExpired bool
	Commits          []CommitSnapshots
}

// fetchHistoricalRow reads all immutable MVCC snapshots (Ci - 1µs and Ci) for a single row
// outside any write transaction. Duplicate timestamps are read only once.
func fetchHistoricalRow(ctx context.Context, client *spanner.Client, table store.Table, target RowTarget) (historicalRowData, error) {
	pkKey, err := table.SpannerKey(target.RowKey)
	if err != nil {
		return historicalRowData{}, fmt.Errorf("parse key (%s, %s): %w", table.Name, target.RowKey, err)
	}

	commitTimes := dedupeAndSortTimes(target.CommitTimes)
	res := historicalRowData{
		Target: RowTarget{
			TableName:   target.TableName,
			RowKey:      target.RowKey,
			CommitTimes: commitTimes,
		},
		Table:   table,
		PKKey:   pkKey,
		Commits: make([]CommitSnapshots, len(commitTimes)),
	}

	cache := make(map[int64]*RowSnapshot, len(commitTimes)*2)
	readCached := func(ts time.Time) (*RowSnapshot, bool, error) {
		ns := ts.UnixNano()
		if snap, ok := cache[ns]; ok {
			return snap, false, nil
		}
		snap, expired, err := ReadRowAtTimestamp(ctx, client, table, pkKey, ts)
		if err != nil {
			return nil, false, err
		}
		if expired {
			return nil, true, nil
		}
		cache[ns] = snap
		return snap, false, nil
	}

	for i, ct := range commitTimes {
		beforeSnap, expired, err := readCached(ct.Add(-time.Microsecond))
		if err != nil {
			return historicalRowData{}, fmt.Errorf("read %s(%s) at C-1us: %w", table.Name, target.RowKey, err)
		}
		if expired {
			res.RetentionExpired = true
			return res, nil
		}
		afterSnap, expired, err := readCached(ct)
		if err != nil {
			return historicalRowData{}, fmt.Errorf("read %s(%s) at C: %w", table.Name, target.RowKey, err)
		}
		if expired {
			res.RetentionExpired = true
			return res, nil
		}
		res.Commits[i] = CommitSnapshots{
			CommitTs: ct,
			Before:   beforeSnap,
			After:    afterSnap,
		}
	}

	return res, nil
}

// PreviewFromCone computes the complete dry-run plan for a blast-radius cone using only
// read-only transactions, leaving database state completely unchanged (M3.1, I12).
func PreviewFromCone(
	ctx context.Context,
	client *spanner.Client,
	ro *spanner.ReadOnlyTransaction,
	stepID string,
	cone ConeInput,
) (*PreviewResult, error) {
	catalog, err := store.LoadCatalogWithTx(ctx, ro)
	if err != nil {
		return nil, fmt.Errorf("load catalog for preview: %w", err)
	}

	targets := sortRowTargets(cone.Rows)
	rowPlans := make([]RowPlan, 0, len(targets))
	coneStepSet := make(map[string]bool, len(cone.Steps))
	for _, s := range cone.Steps {
		coneStepSet[s] = true
	}

	for _, target := range targets {
		table, ok := catalog[target.TableName]
		if !ok {
			return nil, fmt.Errorf("preview: unknown business table %q", target.TableName)
		}
		hist, err := fetchHistoricalRow(ctx, client, table, target)
		if err != nil {
			return nil, err
		}
		currentSnap, _, err := ReadRowSnapshot(ctx, ro, table, hist.PKKey)
		if err != nil {
			return nil, fmt.Errorf("preview read current (%s, %s): %w", target.TableName, target.RowKey, err)
		}
		cleanWriteAfter, err := hasCleanWriteAfterPoison(ctx, ro, target.TableName, target.RowKey, hist.Target.CommitTimes, coneStepSet)
		if err != nil {
			return nil, fmt.Errorf("preview check clean write (%s, %s): %w", target.TableName, target.RowKey, err)
		}

		plan := PlanRow(RowHistory{
			TableName:             target.TableName,
			RowKey:                target.RowKey,
			PKColumns:             table.PrimaryKeyNames(),
			RetentionExpired:      hist.RetentionExpired,
			CleanWriteAfterPoison: cleanWriteAfter,
			Commits:               hist.Commits,
			Current:               currentSnap,
		})
		rowPlans = append(rowPlans, plan)
	}

	actions := make([]ActionPreview, len(cone.Actions))
	for i, a := range cone.Actions {
		a.PlannedOutcome = PlanActionOutcome(a.CurrentStatus)
		actions[i] = a
	}

	handoffs := make([]HandoffPreview, len(cone.Handoffs))
	for i, h := range cone.Handoffs {
		h.PlannedOutcome = PlanHandoffOutcome(h.CurrentStatus)
		handoffs[i] = h
	}

	steps := append([]string(nil), cone.Steps...)
	sort.Strings(steps)

	return &PreviewResult{
		StepID:   stepID,
		Steps:    steps,
		Rows:     rowPlans,
		Actions:  actions,
		Handoffs: handoffs,
		Summary:  SummarizePlan(rowPlans, actions),
	}, nil
}

// ResolveFromCone executes surgical MVCC undo for a contained incident in idempotent batches,
// reading current rows inside each write transaction and recording RETCON lineage (D7, D9, I6, I7, I8).
func ResolveFromCone(
	ctx context.Context,
	client *spanner.Client,
	incidentID string,
	cone ConeInput,
	opts Options,
) (*ResolveResult, error) {
	if incidentID == "" {
		return nil, fmt.Errorf("%w: incident_id is required", ErrInvalidInput)
	}

	// 1. Validate incident phase and atomically transition CONTAINED -> RESOLVING.
	var phase string
	var alreadyFinal bool
	_, err := client.ReadWriteTransaction(ctx, func(ctx context.Context, txn *spanner.ReadWriteTransaction) error {
		row, err := txn.ReadRow(ctx, store.TableIncidents, spanner.Key{incidentID}, []string{"Phase"})
		if err != nil {
			if spanner.ErrCode(err) == codes.NotFound {
				return fmt.Errorf("%w: incident %s", ErrNotFound, incidentID)
			}
			return fmt.Errorf("read incident %s: %w", incidentID, err)
		}
		if err := row.Columns(&phase); err != nil {
			return fmt.Errorf("scan incident %s: %w", incidentID, err)
		}

		switch phase {
		case store.IncidentPhaseResolved, store.IncidentPhaseReview:
			alreadyFinal = true
			return nil
		case store.IncidentPhaseResolving:
			alreadyFinal = false
			return nil
		case store.IncidentPhaseContained:
			alreadyFinal = false
			phase = store.IncidentPhaseResolving
			return txn.BufferWrite([]*spanner.Mutation{
				spanner.UpdateMap(store.TableIncidents, map[string]any{
					"IncidentId": incidentID,
					"Phase":      store.IncidentPhaseResolving,
				}),
			})
		default:
			return fmt.Errorf("%w: incident %s is in phase %s", ErrNotContained, incidentID, phase)
		}
	})
	if err != nil {
		return nil, err
	}

	if alreadyFinal {
		openCount, err := countOpenReviewsReadOnly(ctx, client, incidentID)
		if err != nil {
			return nil, err
		}
		return &ResolveResult{
			IncidentID:   incidentID,
			Phase:        phase,
			Rows:         []RowPlan{},
			OpenReviews:  openCount,
			AlreadyFinal: true,
		}, nil
	}

	// 2. Discover business tables and find which QuarantinedRows for this incident
	// still need resolution (RestoredTs IS NULL and not already in ReviewItems).
	catalog, err := store.LoadCatalog(ctx, client)
	if err != nil {
		return nil, fmt.Errorf("load catalog for resolve: %w", err)
	}

	pendingRows, err := loadPendingQuarantinedRows(ctx, client, incidentID)
	if err != nil {
		return nil, err
	}

	// Index cone rows by (TableName, RowKey) to obtain all contaminated commit timestamps.
	coneByKey := make(map[rowIdent]RowTarget, len(cone.Rows))
	for _, r := range cone.Rows {
		id := rowIdent{table: r.TableName, key: r.RowKey}
		existing := coneByKey[id]
		existing.TableName = r.TableName
		existing.RowKey = r.RowKey
		existing.CommitTimes = append(existing.CommitTimes, r.CommitTimes...)
		coneByKey[id] = existing
	}

	coneStepSet := make(map[string]bool, len(cone.Steps))
	for _, s := range cone.Steps {
		coneStepSet[s] = true
	}

	// Build deterministic list of historical data for pending quarantined rows only (I6).
	pendingIDs := make([]rowIdent, 0, len(pendingRows))
	for id := range pendingRows {
		pendingIDs = append(pendingIDs, id)
	}
	sort.Slice(pendingIDs, func(i, j int) bool {
		if pendingIDs[i].table != pendingIDs[j].table {
			return pendingIDs[i].table < pendingIDs[j].table
		}
		return pendingIDs[i].key < pendingIDs[j].key
	})

	// 3. Pre-fetch immutable historical MVCC images outside the write transaction.
	histBatch := make([]historicalRowData, 0, len(pendingIDs))
	for _, id := range pendingIDs {
		table, ok := catalog[id.table]
		if !ok {
			return nil, fmt.Errorf("resolve: unknown business table %q", id.table)
		}
		target, ok := coneByKey[id]
		if !ok || len(target.CommitTimes) == 0 {
			// Fallback to QuarantinedRows.PoisonTs if cone had no commit timestamp.
			target = RowTarget{
				TableName:   id.table,
				RowKey:      id.key,
				CommitTimes: []time.Time{pendingRows[id]},
			}
		}
		hist, err := fetchHistoricalRow(ctx, client, table, target)
		if err != nil {
			return nil, err
		}
		histBatch = append(histBatch, hist)
	}

	// 4. Execute undo in batches, reading current rows INSIDE each ReadWriteTransaction.
	batchSize := opts.BatchSize
	if batchSize <= 0 {
		batchSize = DefaultBatchSize
	}

	allPlans := make([]RowPlan, 0, len(histBatch))
	var retconSteps []string

	batchIndex := 0
	for start := 0; start < len(histBatch); start += batchSize {
		end := start + batchSize
		if end > len(histBatch) {
			end = len(histBatch)
		}
		chunk := histBatch[start:end]

		plans, stepID, err := applyResolveBatch(ctx, client, incidentID, coneStepSet, chunk)
		if err != nil {
			return nil, err
		}
		allPlans = append(allPlans, plans...)
		if stepID != "" {
			retconSteps = append(retconSteps, stepID)
		}

		if opts.AfterBatchHook != nil {
			if err := opts.AfterBatchHook(batchIndex); err != nil {
				return nil, err
			}
		}
		batchIndex++
	}

	// 5. Finalize incident phase: REVIEW if any OPEN ReviewItems remain, else RESOLVED.
	var finalPhase string
	var openReviews int64
	_, err = client.ReadWriteTransaction(ctx, func(ctx context.Context, txn *spanner.ReadWriteTransaction) error {
		// Check remaining open reviews.
		stmt := spanner.Statement{
			SQL: `SELECT COUNT(*) FROM retcon.ReviewItems
			      WHERE IncidentId = @incidentID AND Status = @openStatus`,
			Params: map[string]any{
				"incidentID": incidentID,
				"openStatus": store.ReviewStatusOpen,
			},
		}
		iter := txn.Query(ctx, stmt)
		row, err := iter.Next()
		iter.Stop()
		if err != nil {
			return fmt.Errorf("count open reviews: %w", err)
		}
		if err := row.Columns(&openReviews); err != nil {
			return fmt.Errorf("scan open reviews: %w", err)
		}

		if openReviews > 0 {
			finalPhase = store.IncidentPhaseReview
			return txn.BufferWrite([]*spanner.Mutation{
				spanner.UpdateMap(store.TableIncidents, map[string]any{
					"IncidentId": incidentID,
					"Phase":      store.IncidentPhaseReview,
				}),
			})
		}

		finalPhase = store.IncidentPhaseResolved
		return txn.BufferWrite([]*spanner.Mutation{
			spanner.UpdateMap(store.TableIncidents, map[string]any{
				"IncidentId": incidentID,
				"Phase":      store.IncidentPhaseResolved,
				"ResolvedAt": spanner.CommitTimestamp,
			}),
		})
	})
	if err != nil {
		return nil, err
	}

	return &ResolveResult{
		IncidentID:  incidentID,
		Phase:       finalPhase,
		Rows:        allPlans,
		OpenReviews: int(openReviews),
		RetconSteps: retconSteps,
		Summary:     SummarizePlan(allPlans, nil),
	}, nil
}

// applyResolveBatch reads current rows INSIDE a single ReadWriteTransaction, computes plans,
// and atomically applies business-table undos + RETCON step/RowWrites + QuarantinedRows.RestoredTs
// or inserts OPEN ReviewItems.
func applyResolveBatch(
	ctx context.Context,
	client *spanner.Client,
	incidentID string,
	coneStepSet map[string]bool,
	chunk []historicalRowData,
) ([]RowPlan, string, error) {
	var batchPlans []RowPlan
	var batchStepID string

	_, err := client.ReadWriteTransaction(ctx, func(ctx context.Context, txn *spanner.ReadWriteTransaction) error {
		// Reset outputs on Spanner retry.
		batchPlans = make([]RowPlan, 0, len(chunk))
		batchStepID = ""

		type plannedEntry struct {
			hist          historicalRowData
			plan          RowPlan
			currentSnap   *RowSnapshot
			currentStepID string
		}
		entries := make([]plannedEntry, 0, len(chunk))

		// 1. Perform ALL reads (QuarantinedRows, ReviewItems, current business rows) before buffering mutations.
		for _, hist := range chunk {
			qRow, err := txn.ReadRow(ctx, store.TableQuarantinedRows, spanner.Key{hist.Target.TableName, hist.Target.RowKey, incidentID}, []string{"RestoredTs"})
			if err != nil {
				if spanner.ErrCode(err) == codes.NotFound {
					// Not quarantined by this incident; skip (I6).
					continue
				}
				return fmt.Errorf("read QuarantinedRows(%s, %s): %w", hist.Target.TableName, hist.Target.RowKey, err)
			}
			var restoredTs spanner.NullTime
			if err := qRow.Columns(&restoredTs); err != nil {
				return fmt.Errorf("scan QuarantinedRows(%s, %s): %w", hist.Target.TableName, hist.Target.RowKey, err)
			}
			if restoredTs.Valid {
				// Already restored (idempotent resume, I8).
				continue
			}

			// Skip if a ReviewItem already exists for this row in this incident.
			_, err = txn.ReadRow(ctx, store.TableReviewItems, spanner.Key{incidentID, hist.Target.TableName, hist.Target.RowKey}, []string{"Status"})
			if err == nil {
				continue
			}
			if spanner.ErrCode(err) != codes.NotFound {
				return fmt.Errorf("read ReviewItems(%s, %s): %w", hist.Target.TableName, hist.Target.RowKey, err)
			}

			// Read current row and check for clean post-poison writes INSIDE the write transaction!
			currentSnap, currentStepID, err := ReadRowSnapshot(ctx, txn, hist.Table, hist.PKKey)
			if err != nil {
				return fmt.Errorf("read current row (%s, %s): %w", hist.Target.TableName, hist.Target.RowKey, err)
			}
			cleanWriteAfter, err := hasCleanWriteAfterPoison(ctx, txn, hist.Target.TableName, hist.Target.RowKey, hist.Target.CommitTimes, coneStepSet)
			if err != nil {
				return fmt.Errorf("check clean write (%s, %s): %w", hist.Target.TableName, hist.Target.RowKey, err)
			}

			plan := PlanRow(RowHistory{
				TableName:             hist.Target.TableName,
				RowKey:                hist.Target.RowKey,
				PKColumns:             hist.Table.PrimaryKeyNames(),
				RetentionExpired:      hist.RetentionExpired,
				CleanWriteAfterPoison: cleanWriteAfter,
				Commits:               hist.Commits,
				Current:               currentSnap,
			})
			entries = append(entries, plannedEntry{
				hist:          hist,
				plan:          plan,
				currentSnap:   currentSnap,
				currentStepID: currentStepID,
			})
			batchPlans = append(batchPlans, plan)
		}

		if len(entries) == 0 {
			return nil
		}

		// 2. Build mutations atomically: RETCON step + RowWrites + business writes + QuarantinedRows / ReviewItems.
		stepID := uuid.NewString()
		var writes []store.Write
		var bizMuts []*spanner.Mutation
		var metaMuts []*spanner.Mutation

		for _, e := range entries {
			tableName := e.hist.Target.TableName
			rowKey := e.hist.Target.RowKey

			switch e.plan.Action {
			case PlanDelete:
				writes = append(writes, store.Write{TableName: tableName, RowKey: rowKey, Op: store.OpDelete})
				bizMuts = append(bizMuts, spanner.Delete(tableName, e.hist.PKKey))
				metaMuts = append(metaMuts, restoredMutation(tableName, rowKey, incidentID))

			case PlanReinsert:
				colMap := make(map[string]any, len(e.plan.RestoreValues)+2)
				for col, cv := range e.plan.RestoreValues {
					colMap[col] = cv.Raw
				}
				colMap[store.ColRetconStepID] = stepID
				colMap[store.ColRetconCommitTs] = spanner.CommitTimestamp
				writes = append(writes, store.Write{TableName: tableName, RowKey: rowKey, Op: store.OpInsert})
				bizMuts = append(bizMuts, spanner.InsertMap(tableName, colMap))
				metaMuts = append(metaMuts, restoredMutation(tableName, rowKey, incidentID))

			case PlanRestore, PlanMerge:
				colMap := make(map[string]any, len(e.hist.Table.PrimaryKey)+len(e.plan.RestoreValues)+2)
				for i, pk := range e.hist.Table.PrimaryKey {
					colMap[pk.Name] = e.hist.PKKey[i]
				}
				for col, cv := range e.plan.RestoreValues {
					colMap[col] = cv.Raw
				}
				colMap[store.ColRetconStepID] = stepID
				colMap[store.ColRetconCommitTs] = spanner.CommitTimestamp
				writes = append(writes, store.Write{TableName: tableName, RowKey: rowKey, Op: store.OpUpdate})
				bizMuts = append(bizMuts, spanner.UpdateMap(tableName, colMap))
				metaMuts = append(metaMuts, restoredMutation(tableName, rowKey, incidentID))

			case PlanNoop:
				// If row still exists and its RetconStepId still points at a quarantined step
				// (e.g. a no-op poison update), re-stamp RetconStepId to a clean RETCON step
				// so future healthy readers are not falsely blocked by the commit gate.
				if e.currentSnap != nil && coneStepSet[e.currentStepID] {
					colMap := make(map[string]any, len(e.hist.Table.PrimaryKey)+2)
					for i, pk := range e.hist.Table.PrimaryKey {
						colMap[pk.Name] = e.hist.PKKey[i]
					}
					colMap[store.ColRetconStepID] = stepID
					colMap[store.ColRetconCommitTs] = spanner.CommitTimestamp
					writes = append(writes, store.Write{TableName: tableName, RowKey: rowKey, Op: store.OpUpdate})
					bizMuts = append(bizMuts, spanner.UpdateMap(tableName, colMap))
				}
				metaMuts = append(metaMuts, restoredMutation(tableName, rowKey, incidentID))

			case PlanReview:
				// Row stays untouched and still quarantined (RestoredTs remains NULL).
				conflicts := e.plan.ConflictColumns
				if conflicts == nil {
					conflicts = []string{}
				}
				metaMuts = append(metaMuts, spanner.InsertMap(store.TableReviewItems, map[string]any{
					"IncidentId":      incidentID,
					"TableName":       tableName,
					"RowKey":          rowKey,
					"Reason":          string(e.plan.ReviewReason),
					"ConflictColumns": conflicts,
					"BaseImage":       nullJSONMap(e.plan.BaseImage),
					"PoisonImage":     nullJSONMap(e.plan.PoisonImage),
					"CurrentImage":    nullJSONMap(e.plan.CurrentImage),
					"Status":          store.ReviewStatusOpen,
					"CreatedAt":       spanner.CommitTimestamp,
				}))
			}
		}

		var allMuts []*spanner.Mutation
		if len(writes) > 0 {
			// Parent AgentSteps before interleaved RowWrites (store.RetconStep preserves order).
			allMuts = append(allMuts, store.RetconStep(stepID, incidentID, writes)...)
			allMuts = append(allMuts, bizMuts...)
			batchStepID = stepID
		}
		allMuts = append(allMuts, metaMuts...)

		if len(allMuts) == 0 {
			return nil
		}
		return txn.BufferWrite(allMuts)
	})
	if err != nil {
		return nil, "", err
	}
	return batchPlans, batchStepID, nil
}

type rowIdent struct {
	table string
	key   string
}

type rowQueryer interface {
	Query(ctx context.Context, stmt spanner.Statement) *spanner.RowIterator
}

// hasCleanWriteAfterPoison reports whether RowWrites records any write to
// (tableName, rowKey) after C1 (minPoisonTs) authored by a step outside coneStepSet.
// Must run inside the same ReadWriteTransaction as the current-row read during resolve
// (and inside the ReadOnlyTransaction during preview).
func hasCleanWriteAfterPoison(
	ctx context.Context,
	q rowQueryer,
	tableName, rowKey string,
	commitTimes []time.Time,
	coneStepSet map[string]bool,
) (bool, error) {
	if len(commitTimes) == 0 {
		return false, nil
	}
	minPoisonTs := commitTimes[0]
	stmt := spanner.Statement{
		SQL: `SELECT StepId
		      FROM retcon.RowWrites@{FORCE_INDEX=` + "`retcon.RowWritesByRow`" + `}
		      WHERE TableName = @tableName
		        AND RowKey = @rowKey
		        AND CommitTs > @minPoisonTs`,
		Params: map[string]any{
			"tableName":   tableName,
			"rowKey":      rowKey,
			"minPoisonTs": minPoisonTs,
		},
	}
	iter := q.Query(ctx, stmt)
	defer iter.Stop()
	for {
		row, err := iter.Next()
		if err == iterator.Done {
			return false, nil
		}
		if err != nil {
			return false, fmt.Errorf("query RowWritesByRow: %w", err)
		}
		var stepID string
		if err := row.Columns(&stepID); err != nil {
			return false, fmt.Errorf("scan RowWritesByRow: %w", err)
		}
		if !coneStepSet[stepID] {
			return true, nil
		}
	}
}

func loadPendingQuarantinedRows(ctx context.Context, client *spanner.Client, incidentID string) (map[rowIdent]time.Time, error) {
	ro := client.ReadOnlyTransaction()
	defer ro.Close()

	// Find QuarantinedRows for this incident with RestoredTs IS NULL that do not already have a ReviewItem.
	stmt := spanner.Statement{
		SQL: `SELECT q.TableName, q.RowKey, q.PoisonTs
		      FROM retcon.QuarantinedRows q
		      LEFT JOIN retcon.ReviewItems r
		        ON r.IncidentId = q.IncidentId
		       AND r.TableName = q.TableName
		       AND r.RowKey = q.RowKey
		      WHERE q.IncidentId = @incidentID
		        AND q.RestoredTs IS NULL
		        AND r.IncidentId IS NULL`,
		Params: map[string]any{"incidentID": incidentID},
	}

	iter := ro.Query(ctx, stmt)
	defer iter.Stop()

	out := make(map[rowIdent]time.Time)
	for {
		row, err := iter.Next()
		if err == iterator.Done {
			break
		}
		if err != nil {
			return nil, fmt.Errorf("query pending QuarantinedRows: %w", err)
		}
		var tbl, rk string
		var poisonTs time.Time
		if err := row.Columns(&tbl, &rk, &poisonTs); err != nil {
			return nil, fmt.Errorf("scan pending QuarantinedRows: %w", err)
		}
		out[rowIdent{table: tbl, key: rk}] = poisonTs
	}
	return out, nil
}

func countOpenReviewsReadOnly(ctx context.Context, client *spanner.Client, incidentID string) (int, error) {
	stmt := spanner.Statement{
		SQL: `SELECT COUNT(*) FROM retcon.ReviewItems
		      WHERE IncidentId = @incidentID AND Status = @openStatus`,
		Params: map[string]any{
			"incidentID": incidentID,
			"openStatus": store.ReviewStatusOpen,
		},
	}
	iter := client.Single().Query(ctx, stmt)
	defer iter.Stop()
	row, err := iter.Next()
	if err != nil {
		return 0, fmt.Errorf("count open reviews: %w", err)
	}
	var count int64
	if err := row.Columns(&count); err != nil {
		return 0, fmt.Errorf("scan open reviews count: %w", err)
	}
	return int(count), nil
}

func restoredMutation(tableName, rowKey, incidentID string) *spanner.Mutation {
	return spanner.UpdateMap(store.TableQuarantinedRows, map[string]any{
		"TableName":  tableName,
		"RowKey":     rowKey,
		"IncidentId": incidentID,
		"RestoredTs": spanner.CommitTimestamp,
	})
}

func nullJSONMap(m map[string]any) spanner.NullJSON {
	if m == nil {
		return spanner.NullJSON{Valid: false}
	}
	return spanner.NullJSON{Value: m, Valid: true}
}

func dedupeAndSortTimes(times []time.Time) []time.Time {
	cp := append([]time.Time(nil), times...)
	sort.Slice(cp, func(i, j int) bool {
		return cp[i].Before(cp[j])
	})
	out := make([]time.Time, 0, len(cp))
	for _, t := range cp {
		if len(out) == 0 || !out[len(out)-1].Equal(t) {
			out = append(out, t)
		}
	}
	return out
}

func sortRowTargets(in []RowTarget) []RowTarget {
	out := append([]RowTarget(nil), in...)
	sort.Slice(out, func(i, j int) bool {
		if out[i].TableName != out[j].TableName {
			return out[i].TableName < out[j].TableName
		}
		return out[i].RowKey < out[j].RowKey
	})
	return out
}
