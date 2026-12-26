package lineage

import (
	"context"
	"fmt"
	"time"

	"cloud.google.com/go/spanner"
	"google.golang.org/api/iterator"
	"google.golang.org/grpc/codes"

	"github.com/KiarashAhmadi/spanner-swarm-retcon/controlplane/internal/store"
)

// BlastRadius computes the full forward causal blast radius of stepID on txn
// using hop-by-hop concurrent BFS over RetconGraph and StepInputs (both direct
// step edges and row-carry edges bounded by RestoredTs when incidentID is set).
func BlastRadius(ctx context.Context, txn *spanner.ReadOnlyTransaction, stepID, incidentID string) (*Cone, error) {
	if txn == nil {
		return nil, fmt.Errorf("lineage: nil ReadOnlyTransaction")
	}
	return blastRadius(ctx, &spannerGraphReader{txn: txn}, stepID, incidentID)
}

type spannerGraphReader struct {
	txn *spanner.ReadOnlyTransaction
}

func (r *spannerGraphReader) GetStep(ctx context.Context, stepID string) (Step, bool, error) {
	row, err := r.txn.ReadRow(ctx, store.TableAgentSteps, spanner.Key{stepID}, []string{
		"StepId", "AgentId", "RunId", "Kind", "Status", "IncidentId", "CommitTs",
	})
	if err != nil {
		if spanner.ErrCode(err) == codes.NotFound {
			return Step{}, false, nil
		}
		return Step{}, false, err
	}
	s, err := scanStep(row)
	if err != nil {
		return Step{}, false, err
	}
	return s, true, nil
}

const (
	sqlRestoredRows = `SELECT TableName, RowKey, RestoredTs
		      FROM retcon.QuarantinedRows@{FORCE_INDEX=` + "`retcon.QuarantinedRowsByIncident`" + `}
		      WHERE IncidentId = @incidentID AND RestoredTs IS NOT NULL`
	sqlLineageHandoffsByStep = `SELECT HandoffId, StepId, ToAgent, Status, ConsumedByStepId, ReplayOf, IncidentId, CreatedAt
		      FROM retcon.Handoffs@{FORCE_INDEX=` + "`retcon.HandoffsByStep`" + `}
		      WHERE StepId IN UNNEST(@stepIDs)`
	sqlLineageActionsByStep = `SELECT ActionId, StepId, ActionType, Status, HoldUntil, SendingAt, SentAt, IncidentId, CreatedAt
		      FROM retcon.Actions@{FORCE_INDEX=` + "`retcon.ActionsByStep`" + `}
		      WHERE StepId IN UNNEST(@stepIDs)`
	sqlRowCarryBatched = `WITH targets AS (
		        SELECT t AS TableName, k AS RowKey, m AS MinTs, hu AS HasUpper, u AS UpperBound
		        FROM UNNEST(@tables) AS t WITH OFFSET pos
		        JOIN UNNEST(@keys) AS k WITH OFFSET pos2 ON pos = pos2
		        JOIN UNNEST(@minTs) AS m WITH OFFSET pos3 ON pos = pos3
		        JOIN UNNEST(@hasUpper) AS hu WITH OFFSET pos4 ON pos = pos4
		        JOIN UNNEST(@upperBounds) AS u WITH OFFSET pos5 ON pos = pos5
		      )
		      SELECT DISTINCT s.StepId, s.AgentId, s.RunId, s.Kind, s.Status, s.IncidentId, s.CommitTs
		      FROM targets AS r
		      JOIN@{JOIN_METHOD=APPLY_JOIN} retcon.StepInputs@{FORCE_INDEX=` + "`retcon.StepInputsByRow`" + `} AS si
		        ON si.TableName = r.TableName
		       AND si.RowKey = r.RowKey
		       AND si.SnapshotTs >= r.MinTs
		       AND (NOT r.HasUpper OR si.SnapshotTs < r.UpperBound)
		      JOIN@{JOIN_METHOD=APPLY_JOIN} retcon.AgentSteps AS s
		        ON s.StepId = si.StepId
		      WHERE si.Kind = @kind`
)

// QueryStatementsForPlanCheck returns the exact SQL statements executed by
// lineage on Actions, Handoffs, QuarantinedRows, and StepInputs so integration
// tests can inspect their real Spanner query plans.
func QueryStatementsForPlanCheck() map[string]spanner.Statement {
	t0 := time.Date(2026, 12, 25, 10, 0, 0, 0, time.UTC)
	return map[string]spanner.Statement{
		"LineageActionsByStep": {
			SQL:    sqlLineageActionsByStep,
			Params: map[string]any{"stepIDs": []string{"step-1", "step-2"}},
		},
		"LineageHandoffsByStep": {
			SQL:    sqlLineageHandoffsByStep,
			Params: map[string]any{"stepIDs": []string{"step-1", "step-2"}},
		},
		"LineageQuarantinedRowsByIncident": {
			SQL:    sqlRestoredRows,
			Params: map[string]any{"incidentID": "inc-1"},
		},
		"LineageRowCarryBatched": {
			SQL: sqlRowCarryBatched,
			Params: map[string]any{
				"tables":      []string{"TableA", "TableB"},
				"keys":        []string{`["c42"]`, `["o1"]`},
				"minTs":       []time.Time{t0, t0},
				"hasUpper":    []bool{false, true},
				"upperBounds": []time.Time{t0, t0.Add(time.Minute)},
				"kind":        store.InputKindRead,
			},
		},
	}
}

func (r *spannerGraphReader) GetRestoredRows(ctx context.Context, incidentID string) (map[RowRef]time.Time, error) {
	stmt := spanner.Statement{
		SQL: sqlRestoredRows,
		Params: map[string]any{
			"incidentID": incidentID,
		},
	}
	iter := r.txn.Query(ctx, stmt)
	defer iter.Stop()

	out := make(map[RowRef]time.Time)
	for {
		row, err := iter.Next()
		if err == iterator.Done {
			return out, nil
		}
		if err != nil {
			return nil, err
		}
		var tableName, rowKey string
		var restoredTs time.Time
		if err := row.Columns(&tableName, &rowKey, &restoredTs); err != nil {
			return nil, err
		}
		out[RowRef{TableName: tableName, RowKey: rowKey}] = restoredTs.UTC()
	}
}

func (r *spannerGraphReader) QueryFedSteps(ctx context.Context, sourceStepIDs []string) ([]Step, error) {
	stmt := spanner.Statement{
		SQL: `GRAPH retcon.RetconGraph
		      MATCH (src:Step)-[:Fed]->(dst:Step)
		      WHERE src.StepId IN UNNEST(@stepIDs)
		      RETURN DISTINCT dst.StepId, dst.AgentId, dst.RunId, dst.Kind, dst.Status, dst.IncidentId, dst.CommitTs`,
		Params: map[string]any{
			"stepIDs": sourceStepIDs,
		},
	}
	return r.querySteps(ctx, stmt)
}

func (r *spannerGraphReader) QueryWroteRows(ctx context.Context, stepIDs []string) ([]RowWrite, error) {
	stmt := spanner.Statement{
		SQL: `GRAPH retcon.RetconGraph
		      MATCH (s:Step)-[:Wrote]->(w:WrittenRow)
		      WHERE s.StepId IN UNNEST(@stepIDs)
		      RETURN s.StepId, w.TableName, w.RowKey, w.Op, w.CommitTs`,
		Params: map[string]any{
			"stepIDs": stepIDs,
		},
	}
	iter := r.txn.Query(ctx, stmt)
	defer iter.Stop()

	var out []RowWrite
	for {
		row, err := iter.Next()
		if err == iterator.Done {
			return out, nil
		}
		if err != nil {
			return nil, err
		}
		var w RowWrite
		if err := row.Columns(&w.StepID, &w.TableName, &w.RowKey, &w.Op, &w.CommitTs); err != nil {
			return nil, err
		}
		w.CommitTs = w.CommitTs.UTC()
		out = append(out, w)
	}
}

func (r *spannerGraphReader) QueryHandoffs(ctx context.Context, stepIDs []string) ([]Handoff, error) {
	stmt := spanner.Statement{
		SQL: sqlLineageHandoffsByStep,
		Params: map[string]any{
			"stepIDs": stepIDs,
		},
	}
	iter := r.txn.Query(ctx, stmt)
	defer iter.Stop()

	var out []Handoff
	for {
		row, err := iter.Next()
		if err == iterator.Done {
			return out, nil
		}
		if err != nil {
			return nil, err
		}
		var (
			h          Handoff
			consumedBy spanner.NullString
			replayOf   spanner.NullString
			incidentID spanner.NullString
		)
		if err := row.Columns(
			&h.HandoffID, &h.StepID, &h.ToAgent, &h.Status,
			&consumedBy, &replayOf, &incidentID, &h.CreatedAt,
		); err != nil {
			return nil, err
		}
		if consumedBy.Valid {
			h.ConsumedByStepID = consumedBy.StringVal
		}
		if replayOf.Valid {
			h.ReplayOf = replayOf.StringVal
		}
		if incidentID.Valid {
			h.IncidentID = incidentID.StringVal
		}
		h.CreatedAt = h.CreatedAt.UTC()
		out = append(out, h)
	}
}

func (r *spannerGraphReader) QueryActions(ctx context.Context, stepIDs []string) ([]Action, error) {
	stmt := spanner.Statement{
		SQL: sqlLineageActionsByStep,
		Params: map[string]any{
			"stepIDs": stepIDs,
		},
	}
	iter := r.txn.Query(ctx, stmt)
	defer iter.Stop()

	var out []Action
	for {
		row, err := iter.Next()
		if err == iterator.Done {
			return out, nil
		}
		if err != nil {
			return nil, err
		}
		var (
			a          Action
			sendingAt  spanner.NullTime
			sentAt     spanner.NullTime
			incidentID spanner.NullString
		)
		if err := row.Columns(
			&a.ActionID, &a.StepID, &a.ActionType, &a.Status,
			&a.HoldUntil, &sendingAt, &sentAt, &incidentID, &a.CreatedAt,
		); err != nil {
			return nil, err
		}
		a.HoldUntil = a.HoldUntil.UTC()
		if sendingAt.Valid {
			a.SendingAt = sendingAt.Time.UTC()
		}
		if sentAt.Valid {
			a.SentAt = sentAt.Time.UTC()
		}
		if incidentID.Valid {
			a.IncidentID = incidentID.StringVal
		}
		a.CreatedAt = a.CreatedAt.UTC()
		out = append(out, a)
	}
}

func (r *spannerGraphReader) QueryRowCarrySteps(ctx context.Context, queries []rowCarryQuery) ([]Step, error) {
	if len(queries) == 0 {
		return nil, nil
	}
	tables := make([]string, len(queries))
	keys := make([]string, len(queries))
	minTs := make([]time.Time, len(queries))
	hasUpper := make([]bool, len(queries))
	upperBounds := make([]time.Time, len(queries))
	for i, q := range queries {
		tables[i] = q.Ref.TableName
		keys[i] = q.Ref.RowKey
		minTs[i] = q.MinTs
		hasUpper[i] = q.HasUpper
		if q.HasUpper {
			upperBounds[i] = q.UpperBound
		} else {
			upperBounds[i] = q.MinTs
		}
	}
	stmt := spanner.Statement{
		SQL: sqlRowCarryBatched,
		Params: map[string]any{
			"tables":      tables,
			"keys":        keys,
			"minTs":       minTs,
			"hasUpper":    hasUpper,
			"upperBounds": upperBounds,
			"kind":        store.InputKindRead,
		},
	}
	return r.querySteps(ctx, stmt)
}

func (r *spannerGraphReader) querySteps(ctx context.Context, stmt spanner.Statement) ([]Step, error) {
	iter := r.txn.Query(ctx, stmt)
	defer iter.Stop()

	var out []Step
	for {
		row, err := iter.Next()
		if err == iterator.Done {
			return out, nil
		}
		if err != nil {
			return nil, err
		}
		s, err := scanStep(row)
		if err != nil {
			return nil, err
		}
		out = append(out, s)
	}
}

func scanStep(row *spanner.Row) (Step, error) {
	var (
		s          Step
		incidentID spanner.NullString
	)
	if err := row.Columns(&s.StepID, &s.AgentID, &s.RunID, &s.Kind, &s.Status, &incidentID, &s.CommitTs); err != nil {
		return Step{}, err
	}
	if incidentID.Valid {
		s.IncidentID = incidentID.StringVal
	}
	s.CommitTs = s.CommitTs.UTC()
	return s, nil
}
