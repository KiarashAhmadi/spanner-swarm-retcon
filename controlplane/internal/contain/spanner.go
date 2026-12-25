package contain

import (
	"context"
	"fmt"
	"time"

	"cloud.google.com/go/spanner"
	"github.com/google/uuid"
	"google.golang.org/api/iterator"
	"google.golang.org/grpc/codes"

	"github.com/KiarashAhmadi/spanner-swarm-retcon/controlplane/internal/lineage"
	"github.com/KiarashAhmadi/spanner-swarm-retcon/controlplane/internal/store"
)

// NewRunner creates a live containment Runner backed by Cloud Spanner.
func NewRunner(client *spanner.Client, opts ...Option) *Runner {
	return newRunnerWithBackend(&spannerBackend{client: client}, opts...)
}

type spannerBackend struct {
	client *spanner.Client
}

func (s *spannerBackend) FlagStep(ctx context.Context, req FlagRequest, newIncidentID string) (*Incident, error) {
	if newIncidentID == "" {
		newIncidentID = uuid.NewString()
	}

	var result Incident
	var createdNew bool

	commitTs, err := s.client.ReadWriteTransaction(ctx, func(ctx context.Context, txn *spanner.ReadWriteTransaction) error {
		createdNew = false

		// 1. Verify the flagged step exists.
		stepRow, err := txn.ReadRow(ctx, "AgentSteps", spanner.Key{req.StepID}, []string{"Status", "IncidentId"})
		if err != nil {
			if spanner.ErrCode(err) == codes.NotFound {
				return fmt.Errorf("%w: %s", ErrStepNotFound, req.StepID)
			}
			return fmt.Errorf("read flagged step %s: %w", req.StepID, err)
		}
		var stepStatus string
		var stepIncident spanner.NullString
		if err := stepRow.Columns(&stepStatus, &stepIncident); err != nil {
			return fmt.Errorf("scan flagged step %s: %w", req.StepID, err)
		}

		// 2. Check if an incident already exists for this FlaggedStepId (idempotent).
		existing, found, err := loadIncidentByStepInTxn(ctx, txn, req.StepID)
		if err != nil {
			return err
		}
		if found {
			result = existing
			if existing.Phase == store.IncidentPhaseFlagged {
				// Ensure the flagged step itself is quarantined atomically (I4).
				muts, err := quarantineStepsInTxn(ctx, txn, existing.IncidentID, []string{req.StepID}, nil)
				if err != nil {
					return err
				}
				if len(muts) > 0 {
					return txn.BufferWrite(muts)
				}
			}
			return nil
		}

		// 3. Create new Incidents row and atomically quarantine the flagged step alone (I4).
		createdNew = true
		var reason spanner.NullString
		if req.Reason != "" {
			reason = spanner.NullString{StringVal: req.Reason, Valid: true}
		}

		var muts []*spanner.Mutation
		muts = append(muts, spanner.Insert(
			"Incidents",
			[]string{"IncidentId", "FlaggedStepId", "Reason", "FlaggedBy", "Phase", "Sweeps", "CreatedAt"},
			[]any{
				newIncidentID,
				req.StepID,
				reason,
				req.FlaggedBy,
				store.IncidentPhaseFlagged,
				int64(0),
				spanner.CommitTimestamp,
			},
		))

		rowMin, err := readStepRowWritesMinInTxn(ctx, txn, req.StepID)
		if err != nil {
			return err
		}

		qMuts, err := quarantineStepsInTxn(ctx, txn, newIncidentID, []string{req.StepID}, rowMin)
		if err != nil {
			return err
		}
		muts = append(muts, qMuts...)

		result = Incident{
			IncidentID:    newIncidentID,
			FlaggedStepID: req.StepID,
			Reason:        req.Reason,
			FlaggedBy:     req.FlaggedBy,
			Phase:         store.IncidentPhaseFlagged,
			Sweeps:        0,
		}
		return txn.BufferWrite(muts)
	})
	if err != nil {
		// Defense-in-depth if a concurrent transaction inserted IncidentsByStep first.
		if spanner.ErrCode(err) == codes.AlreadyExists {
			inc, found, lookupErr := s.loadIncidentByStepStrong(ctx, req.StepID)
			if lookupErr == nil && found {
				return &inc, nil
			}
		}
		return nil, err
	}

	if createdNew {
		result.CreatedAt = commitTs.UTC()
	}
	return &result, nil
}

func (s *spannerBackend) LoadIncident(ctx context.Context, incidentID string) (*Incident, error) {
	ro := s.client.Single().WithTimestampBound(spanner.StrongRead())
	row, err := ro.ReadRow(ctx, "Incidents", spanner.Key{incidentID}, incidentColumns)
	if err != nil {
		if spanner.ErrCode(err) == codes.NotFound {
			return nil, fmt.Errorf("%w: %s", ErrIncidentNotFound, incidentID)
		}
		return nil, fmt.Errorf("read incident %s: %w", incidentID, err)
	}
	inc, err := scanIncident(row)
	if err != nil {
		return nil, err
	}
	return &inc, nil
}

func (s *spannerBackend) StrongSweep(ctx context.Context, flaggedStepID, incidentID string) (*lineage.Cone, map[lineage.RowRef]time.Time, error) {
	ro := s.client.ReadOnlyTransaction().WithTimestampBound(spanner.StrongRead())
	defer ro.Close()

	cone, err := lineage.BlastRadius(ctx, ro, flaggedStepID, incidentID)
	if err != nil {
		return nil, nil, err
	}

	existing, err := loadQuarantinedRowsInRO(ctx, ro, incidentID)
	if err != nil {
		return nil, nil, err
	}
	return cone, existing, nil
}

func (s *spannerBackend) QuarantineBatch(ctx context.Context, incidentID string, batch BatchPlan) error {
	if len(batch.StepIDs) == 0 {
		return nil
	}

	_, err := s.client.ReadWriteTransaction(ctx, func(ctx context.Context, txn *spanner.ReadWriteTransaction) error {
		var muts []*spanner.Mutation

		// Transition FLAGGED -> CONTAINING on the first batch without downgrading later phases.
		incRow, err := txn.ReadRow(ctx, "Incidents", spanner.Key{incidentID}, []string{"Phase"})
		if err != nil {
			if spanner.ErrCode(err) == codes.NotFound {
				return fmt.Errorf("%w: %s", ErrIncidentNotFound, incidentID)
			}
			return fmt.Errorf("read incident %s phase: %w", incidentID, err)
		}
		var phase string
		if err := incRow.Columns(&phase); err != nil {
			return err
		}
		if phase == store.IncidentPhaseFlagged {
			muts = append(muts, spanner.Update(
				"Incidents",
				[]string{"IncidentId", "Phase"},
				[]any{incidentID, store.IncidentPhaseContaining},
			))
		}

		qMuts, err := quarantineStepsInTxn(ctx, txn, incidentID, batch.StepIDs, batch.RowMinPoisonTs)
		if err != nil {
			return err
		}
		muts = append(muts, qMuts...)

		if len(muts) == 0 {
			return nil
		}
		return txn.BufferWrite(muts)
	})
	return err
}

func (s *spannerBackend) RecordSweep(ctx context.Context, incidentID string) error {
	_, err := s.client.ReadWriteTransaction(ctx, func(ctx context.Context, txn *spanner.ReadWriteTransaction) error {
		row, err := txn.ReadRow(ctx, "Incidents", spanner.Key{incidentID}, []string{"Phase", "Sweeps"})
		if err != nil {
			if spanner.ErrCode(err) == codes.NotFound {
				return fmt.Errorf("%w: %s", ErrIncidentNotFound, incidentID)
			}
			return err
		}
		var phase string
		var sweeps int64
		if err := row.Columns(&phase, &sweeps); err != nil {
			return err
		}
		if phase != store.IncidentPhaseFlagged && phase != store.IncidentPhaseContaining {
			return nil
		}
		return txn.BufferWrite([]*spanner.Mutation{
			spanner.Update(
				"Incidents",
				[]string{"IncidentId", "Phase", "Sweeps"},
				[]any{incidentID, store.IncidentPhaseContaining, sweeps + 1},
			),
		})
	})
	return err
}

func (s *spannerBackend) MarkContained(ctx context.Context, incidentID string) (*Incident, error) {
	var result Incident
	var transitioned bool

	commitTs, err := s.client.ReadWriteTransaction(ctx, func(ctx context.Context, txn *spanner.ReadWriteTransaction) error {
		transitioned = false
		row, err := txn.ReadRow(ctx, "Incidents", spanner.Key{incidentID}, incidentColumns)
		if err != nil {
			if spanner.ErrCode(err) == codes.NotFound {
				return fmt.Errorf("%w: %s", ErrIncidentNotFound, incidentID)
			}
			return err
		}
		inc, err := scanIncident(row)
		if err != nil {
			return err
		}
		result = inc

		if inc.Phase != store.IncidentPhaseFlagged && inc.Phase != store.IncidentPhaseContaining {
			return nil
		}

		transitioned = true
		result.Phase = store.IncidentPhaseContained
		result.Sweeps = inc.Sweeps + 1

		return txn.BufferWrite([]*spanner.Mutation{
			spanner.Update(
				"Incidents",
				[]string{"IncidentId", "Phase", "Sweeps", "ContainedAt"},
				[]any{incidentID, store.IncidentPhaseContained, inc.Sweeps + 1, spanner.CommitTimestamp},
			),
		})
	})
	if err != nil {
		return nil, err
	}

	if transitioned {
		t := commitTs.UTC()
		result.ContainedAt = &t
	}
	return &result, nil
}

func (s *spannerBackend) ListIncompleteIncidents(ctx context.Context) ([]Incident, error) {
	stmt := spanner.Statement{
		SQL: `SELECT IncidentId, FlaggedStepId, Reason, FlaggedBy, Phase, Sweeps, CreatedAt, ContainedAt, ResolvedAt
		      FROM Incidents
		      WHERE Phase IN (@flagged, @containing, @resolving)
		      ORDER BY CreatedAt ASC`,
		Params: map[string]any{
			"flagged":    store.IncidentPhaseFlagged,
			"containing": store.IncidentPhaseContaining,
			"resolving":  store.IncidentPhaseResolving,
		},
	}
	iter := s.client.Single().WithTimestampBound(spanner.StrongRead()).Query(ctx, stmt)
	defer iter.Stop()

	var out []Incident
	for {
		row, err := iter.Next()
		if err == iterator.Done {
			return out, nil
		}
		if err != nil {
			return nil, err
		}
		inc, err := scanIncident(row)
		if err != nil {
			return nil, err
		}
		out = append(out, inc)
	}
}

const (
	sqlLoadIncidentByStep = `SELECT IncidentId, FlaggedStepId, Reason, FlaggedBy, Phase, Sweeps, CreatedAt, ContainedAt, ResolvedAt
		      FROM Incidents@{FORCE_INDEX=IncidentsByStep}
		      WHERE FlaggedStepId = @stepID`
	sqlActionsByStep = `SELECT ActionId, Status, IncidentId
		      FROM Actions@{FORCE_INDEX=ActionsByStep}
		      WHERE StepId IN UNNEST(@stepIDs)`
	sqlHandoffsByStep = `SELECT HandoffId, Status, IncidentId
		      FROM Handoffs@{FORCE_INDEX=HandoffsByStep}
		      WHERE StepId IN UNNEST(@stepIDs)`
	sqlRowWritesByStep = `SELECT TableName, RowKey, CommitTs
		      FROM RowWrites
		      WHERE StepId IN UNNEST(@stepIDs)`
	sqlQuarantinedRowsByIncident = `SELECT TableName, RowKey, PoisonTs
		      FROM QuarantinedRows@{FORCE_INDEX=QuarantinedRowsByIncident}
		      WHERE IncidentId = @incidentID`
)

// QueryStatementsForPlanCheck returns the exact SQL statements executed by
// containment on Actions, Handoffs, Incidents, RowWrites, and QuarantinedRows
// so integration tests can inspect their real Spanner query plans.
func QueryStatementsForPlanCheck() map[string]spanner.Statement {
	return map[string]spanner.Statement{
		"IncidentsByStep": {
			SQL:    sqlLoadIncidentByStep,
			Params: map[string]any{"stepID": "step-1"},
		},
		"ActionsByStep": {
			SQL:    sqlActionsByStep,
			Params: map[string]any{"stepIDs": []string{"step-1", "step-2"}},
		},
		"HandoffsByStep": {
			SQL:    sqlHandoffsByStep,
			Params: map[string]any{"stepIDs": []string{"step-1", "step-2"}},
		},
		"RowWritesByStep": {
			SQL:    sqlRowWritesByStep,
			Params: map[string]any{"stepIDs": []string{"step-1", "step-2"}},
		},
		"QuarantinedRowsByIncident": {
			SQL:    sqlQuarantinedRowsByIncident,
			Params: map[string]any{"incidentID": "inc-1"},
		},
	}
}

func (s *spannerBackend) loadIncidentByStepStrong(ctx context.Context, stepID string) (Incident, bool, error) {
	stmt := spanner.Statement{
		SQL:    sqlLoadIncidentByStep,
		Params: map[string]any{"stepID": stepID},
	}
	iter := s.client.Single().WithTimestampBound(spanner.StrongRead()).Query(ctx, stmt)
	defer iter.Stop()
	row, err := iter.Next()
	if err == iterator.Done {
		return Incident{}, false, nil
	}
	if err != nil {
		return Incident{}, false, err
	}
	inc, err := scanIncident(row)
	if err != nil {
		return Incident{}, false, err
	}
	return inc, true, nil
}

// quarantineStepsInTxn performs all reads inside txn and returns the atomic
// mutations to quarantine stepIDs, upsert QuarantinedRows with minimum PoisonTs,
// transition Actions/Handoffs, and delete pending ActionQueue/HandoffQueue
// messages in the same ReadWriteTransaction (I4).
func quarantineStepsInTxn(
	ctx context.Context,
	txn *spanner.ReadWriteTransaction,
	incidentID string,
	stepIDs []string,
	rowMinPoisonTs map[lineage.RowRef]time.Time,
) ([]*spanner.Mutation, error) {
	if len(stepIDs) == 0 {
		return nil, nil
	}
	if rowMinPoisonTs == nil {
		var err error
		rowMinPoisonTs, err = readStepsRowWritesMinInTxn(ctx, txn, stepIDs)
		if err != nil {
			return nil, err
		}
	}

	var muts []*spanner.Mutation

	// 1. Re-read AgentSteps inside the write txn so overlapping incidents never
	// overwrite each other's IncidentId.
	stepKeys := make([]spanner.KeySet, 0, len(stepIDs))
	for _, sid := range stepIDs {
		stepKeys = append(stepKeys, spanner.Key{sid})
	}
	stepIter := txn.Read(ctx, "AgentSteps", spanner.KeySets(stepKeys...), []string{"StepId", "Status", "IncidentId"})
	defer stepIter.Stop()
	for {
		row, err := stepIter.Next()
		if err == iterator.Done {
			break
		}
		if err != nil {
			return nil, fmt.Errorf("read AgentSteps for batch: %w", err)
		}
		var sid, status string
		var existingInc spanner.NullString
		if err := row.Columns(&sid, &status, &existingInc); err != nil {
			return nil, err
		}
		needUpdate, setInc := ShouldUpdateStep(status, existingInc.StringVal)
		if !needUpdate {
			continue
		}
		cols := map[string]any{
			"StepId": sid,
		}
		if status != store.StepStatusQuarantined {
			cols["Status"] = store.StepStatusQuarantined
			cols["QuarantinedAt"] = spanner.CommitTimestamp
		}
		if setInc {
			cols["IncidentId"] = incidentID
		}
		muts = append(muts, spanner.UpdateMap("AgentSteps", cols))
	}

	// 2. Re-read QuarantinedRows for (TableName, RowKey, incidentID) and upsert minimum PoisonTs.
	if len(rowMinPoisonTs) > 0 {
		qrKeys := make([]spanner.KeySet, 0, len(rowMinPoisonTs))
		for ref := range rowMinPoisonTs {
			qrKeys = append(qrKeys, spanner.Key{ref.TableName, ref.RowKey, incidentID})
		}
		existingQR := make(map[lineage.RowRef]time.Time, len(rowMinPoisonTs))
		qrIter := txn.Read(ctx, "QuarantinedRows", spanner.KeySets(qrKeys...), []string{"TableName", "RowKey", "PoisonTs"})
		defer qrIter.Stop()
		for {
			row, err := qrIter.Next()
			if err == iterator.Done {
				break
			}
			if err != nil {
				return nil, fmt.Errorf("read QuarantinedRows for batch: %w", err)
			}
			var tableName, rowKey string
			var poisonTs time.Time
			if err := row.Columns(&tableName, &rowKey, &poisonTs); err != nil {
				return nil, err
			}
			existingQR[lineage.RowRef{TableName: tableName, RowKey: rowKey}] = poisonTs
		}

		for ref, newMinTs := range rowMinPoisonTs {
			existingTs, exists := existingQR[ref]
			if !ShouldUpsertQuarantinedRow(exists, existingTs, newMinTs) {
				continue
			}
			if !exists {
				muts = append(muts, spanner.Insert(
					"QuarantinedRows",
					[]string{"TableName", "RowKey", "IncidentId", "PoisonTs"},
					[]any{ref.TableName, ref.RowKey, incidentID, newMinTs},
				))
			} else {
				muts = append(muts, spanner.Update(
					"QuarantinedRows",
					[]string{"TableName", "RowKey", "IncidentId", "PoisonTs"},
					[]any{ref.TableName, ref.RowKey, incidentID, newMinTs},
				))
			}
		}
	}

	// 3. Re-read Actions for stepIDs inside the write txn:
	//    PENDING -> CANCELLED + Ack/delete ActionQueue in same txn (I4).
	//    SENDING/SENT -> COMPENSATION_REQUIRED.
	actStmt := spanner.Statement{
		SQL:    sqlActionsByStep,
		Params: map[string]any{"stepIDs": stepIDs},
	}
	actIter := txn.Query(ctx, actStmt)
	defer actIter.Stop()
	for {
		row, err := actIter.Next()
		if err == iterator.Done {
			break
		}
		if err != nil {
			return nil, fmt.Errorf("query Actions for batch: %w", err)
		}
		var actionID, status string
		var existingInc spanner.NullString
		if err := row.Columns(&actionID, &status, &existingInc); err != nil {
			return nil, err
		}
		nextStatus, deleteQueue, changed := NextActionStatus(status)
		if !changed {
			continue
		}
		cols := map[string]any{
			"ActionId": actionID,
			"Status":   nextStatus,
		}
		if !existingInc.Valid || existingInc.StringVal == "" {
			cols["IncidentId"] = incidentID
		}
		muts = append(muts, spanner.UpdateMap("Actions", cols))
		if deleteQueue {
			muts = append(muts, spanner.Ack(
				store.QueueAction,
				spanner.Key{actionID},
				spanner.WithIgnoreNotFound(true),
			))
		}
	}

	// 4. Re-read Handoffs for stepIDs inside the write txn:
	//    QUEUED -> CANCELLED + Ack/delete HandoffQueue in same txn (I4).
	hStmt := spanner.Statement{
		SQL:    sqlHandoffsByStep,
		Params: map[string]any{"stepIDs": stepIDs},
	}
	hIter := txn.Query(ctx, hStmt)
	defer hIter.Stop()
	for {
		row, err := hIter.Next()
		if err == iterator.Done {
			break
		}
		if err != nil {
			return nil, fmt.Errorf("query Handoffs for batch: %w", err)
		}
		var handoffID, status string
		var existingInc spanner.NullString
		if err := row.Columns(&handoffID, &status, &existingInc); err != nil {
			return nil, err
		}
		nextStatus, deleteQueue, changed := NextHandoffStatus(status)
		if !changed {
			continue
		}
		cols := map[string]any{
			"HandoffId": handoffID,
			"Status":    nextStatus,
		}
		if !existingInc.Valid || existingInc.StringVal == "" {
			cols["IncidentId"] = incidentID
		}
		muts = append(muts, spanner.UpdateMap("Handoffs", cols))
		if deleteQueue {
			muts = append(muts, spanner.Ack(
				store.QueueHandoff,
				spanner.Key{handoffID},
				spanner.WithIgnoreNotFound(true),
			))
		}
	}

	return muts, nil
}

func readStepRowWritesMinInTxn(ctx context.Context, txn *spanner.ReadWriteTransaction, stepID string) (map[lineage.RowRef]time.Time, error) {
	return readStepsRowWritesMinInTxn(ctx, txn, []string{stepID})
}

func readStepsRowWritesMinInTxn(ctx context.Context, txn *spanner.ReadWriteTransaction, stepIDs []string) (map[lineage.RowRef]time.Time, error) {
	stmt := spanner.Statement{
		SQL:    sqlRowWritesByStep,
		Params: map[string]any{"stepIDs": stepIDs},
	}
	iter := txn.Query(ctx, stmt)
	defer iter.Stop()

	out := make(map[lineage.RowRef]time.Time)
	for {
		row, err := iter.Next()
		if err == iterator.Done {
			return out, nil
		}
		if err != nil {
			return nil, fmt.Errorf("query RowWrites for batch: %w", err)
		}
		var tableName, rowKey string
		var commitTs time.Time
		if err := row.Columns(&tableName, &rowKey, &commitTs); err != nil {
			return nil, err
		}
		ref := lineage.RowRef{TableName: tableName, RowKey: rowKey}
		if cur, ok := out[ref]; !ok || commitTs.Before(cur) {
			out[ref] = commitTs
		}
	}
}

func loadQuarantinedRowsInRO(ctx context.Context, ro *spanner.ReadOnlyTransaction, incidentID string) (map[lineage.RowRef]time.Time, error) {
	stmt := spanner.Statement{
		SQL:    sqlQuarantinedRowsByIncident,
		Params: map[string]any{"incidentID": incidentID},
	}
	iter := ro.Query(ctx, stmt)
	defer iter.Stop()

	out := make(map[lineage.RowRef]time.Time)
	for {
		row, err := iter.Next()
		if err == iterator.Done {
			return out, nil
		}
		if err != nil {
			return nil, err
		}
		var tableName, rowKey string
		var poisonTs time.Time
		if err := row.Columns(&tableName, &rowKey, &poisonTs); err != nil {
			return nil, err
		}
		out[lineage.RowRef{TableName: tableName, RowKey: rowKey}] = poisonTs
	}
}

var incidentColumns = []string{
	"IncidentId", "FlaggedStepId", "Reason", "FlaggedBy",
	"Phase", "Sweeps", "CreatedAt", "ContainedAt", "ResolvedAt",
}

func loadIncidentByStepInTxn(ctx context.Context, txn *spanner.ReadWriteTransaction, stepID string) (Incident, bool, error) {
	stmt := spanner.Statement{
		SQL:    sqlLoadIncidentByStep,
		Params: map[string]any{"stepID": stepID},
	}
	iter := txn.Query(ctx, stmt)
	defer iter.Stop()
	row, err := iter.Next()
	if err == iterator.Done {
		return Incident{}, false, nil
	}
	if err != nil {
		return Incident{}, false, fmt.Errorf("query IncidentsByStep %s: %w", stepID, err)
	}
	inc, err := scanIncident(row)
	if err != nil {
		return Incident{}, false, err
	}
	return inc, true, nil
}

func scanIncident(row *spanner.Row) (Incident, error) {
	var (
		inc         Incident
		reason      spanner.NullString
		containedAt spanner.NullTime
		resolvedAt  spanner.NullTime
	)
	if err := row.Columns(
		&inc.IncidentID, &inc.FlaggedStepID, &reason, &inc.FlaggedBy,
		&inc.Phase, &inc.Sweeps, &inc.CreatedAt, &containedAt, &resolvedAt,
	); err != nil {
		return Incident{}, err
	}
	inc.CreatedAt = inc.CreatedAt.UTC()
	if reason.Valid {
		inc.Reason = reason.StringVal
	}
	if containedAt.Valid {
		t := containedAt.Time.UTC()
		inc.ContainedAt = &t
	}
	if resolvedAt.Valid {
		t := resolvedAt.Time.UTC()
		inc.ResolvedAt = &t
	}
	return inc, nil
}
