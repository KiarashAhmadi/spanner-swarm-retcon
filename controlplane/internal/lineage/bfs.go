package lineage

import (
	"context"
	"fmt"
	"sort"
	"sync"
	"time"
)

const (
	stepChunkSize     = 500
	rowCarryChunkSize = 200
)

type rowCarryQuery struct {
	Ref        RowRef
	MinTs      time.Time
	HasUpper   bool
	UpperBound time.Time
}

// graphReader abstracts the read-only lineage queries executed against a single
// Spanner ReadOnlyTransaction (or an in-memory mock in offline unit tests).
type graphReader interface {
	GetStep(ctx context.Context, stepID string) (Step, bool, error)
	GetRestoredRows(ctx context.Context, incidentID string) (map[RowRef]time.Time, error)
	QueryFedSteps(ctx context.Context, sourceStepIDs []string) ([]Step, error)
	QueryWroteRows(ctx context.Context, stepIDs []string) ([]RowWrite, error)
	QueryHandoffs(ctx context.Context, stepIDs []string) ([]Handoff, error)
	QueryActions(ctx context.Context, stepIDs []string) ([]Action, error)
	QueryRowCarrySteps(ctx context.Context, queries []rowCarryQuery) ([]Step, error)
}

// blastRadius executes a concurrent hop-by-hop BFS over both direct step edges
// (StepInputs.SourceStepId) and batched row-carry edges (StepInputs READ on rows
// written by contaminated steps with SnapshotTs >= write.CommitTs and < RestoredTs).
func blastRadius(ctx context.Context, reader graphReader, stepID, incidentID string) (*Cone, error) {
	if stepID == "" {
		return nil, fmt.Errorf("%w: empty step_id", ErrStepNotFound)
	}

	rootStep, ok, err := reader.GetStep(ctx, stepID)
	if err != nil {
		return nil, fmt.Errorf("lineage: get flagged step %q: %w", stepID, err)
	}
	if !ok {
		return nil, fmt.Errorf("%w: %s", ErrStepNotFound, stepID)
	}

	visitedSteps := map[string]Step{rootStep.StepID: rootStep}
	frontierSteps := []string{rootStep.StepID}

	// Track all writes per row and the minimum CommitTs already queried for row carry.
	writesByRow := make(map[RowRef]map[string]RowWrite) // row -> stepID -> RowWrite
	queriedRowMinTs := make(map[RowRef]time.Time)
	var pendingRowQueries []rowCarryQuery

	var restoredRows map[RowRef]time.Time
	needRestoredRows := incidentID != ""

	handoffsByID := make(map[string]Handoff)
	actionsByID := make(map[string]Action)

	for len(frontierSteps) > 0 || len(pendingRowQueries) > 0 {
		if err := ctx.Err(); err != nil {
			return nil, err
		}

		waveCtx, cancelWave := context.WithCancel(ctx)
		var (
			wg        sync.WaitGroup
			mu        sync.Mutex
			firstErr  error
			waveSteps []Step
			waveRows  []RowWrite
			waveHando []Handoff
			waveActs  []Action
		)

		recordErr := func(e error) {
			if e == nil {
				return
			}
			mu.Lock()
			if firstErr == nil {
				firstErr = e
				cancelWave()
			}
			mu.Unlock()
		}

		// Overlap GetRestoredRows with Wave 0 (restoredRows is only needed once
		// Wave 0's QueryWroteRows returns, saving a full sequential RTT).
		if needRestoredRows {
			needRestoredRows = false
			wg.Add(1)
			go func() {
				defer wg.Done()
				rows, e := reader.GetRestoredRows(waveCtx, incidentID)
				if e != nil {
					recordErr(fmt.Errorf("lineage: get restored rows for incident %q: %w", incidentID, e))
					return
				}
				mu.Lock()
				restoredRows = rows
				mu.Unlock()
			}()
		}

		if len(frontierSteps) > 0 {
			chunks := chunkStrings(frontierSteps, stepChunkSize)
			for _, chunk := range chunks {
				chunk := chunk

				wg.Add(4)
				go func() {
					defer wg.Done()
					steps, e := reader.QueryFedSteps(waveCtx, chunk)
					if e != nil {
						recordErr(fmt.Errorf("lineage: query fed steps: %w", e))
						return
					}
					mu.Lock()
					waveSteps = append(waveSteps, steps...)
					mu.Unlock()
				}()

				go func() {
					defer wg.Done()
					rows, e := reader.QueryWroteRows(waveCtx, chunk)
					if e != nil {
						recordErr(fmt.Errorf("lineage: query wrote rows: %w", e))
						return
					}
					mu.Lock()
					waveRows = append(waveRows, rows...)
					mu.Unlock()
				}()

				go func() {
					defer wg.Done()
					handoffs, e := reader.QueryHandoffs(waveCtx, chunk)
					if e != nil {
						recordErr(fmt.Errorf("lineage: query handoffs: %w", e))
						return
					}
					mu.Lock()
					waveHando = append(waveHando, handoffs...)
					mu.Unlock()
				}()

				go func() {
					defer wg.Done()
					actions, e := reader.QueryActions(waveCtx, chunk)
					if e != nil {
						recordErr(fmt.Errorf("lineage: query actions: %w", e))
						return
					}
					mu.Lock()
					waveActs = append(waveActs, actions...)
					mu.Unlock()
				}()
			}
		}

		if len(pendingRowQueries) > 0 {
			for _, chunk := range chunkRowCarryQueries(pendingRowQueries, rowCarryChunkSize) {
				chunk := chunk
				wg.Add(1)
				go func() {
					defer wg.Done()
					steps, e := reader.QueryRowCarrySteps(waveCtx, chunk)
					if e != nil {
						recordErr(fmt.Errorf("lineage: query batched row carry (%d rows): %w", len(chunk), e))
						return
					}
					mu.Lock()
					waveSteps = append(waveSteps, steps...)
					mu.Unlock()
				}()
			}
		}

		wg.Wait()
		cancelWave()

		if firstErr != nil {
			return nil, firstErr
		}

		// Merge handoffs and actions from this wave.
		for _, h := range waveHando {
			handoffsByID[h.HandoffID] = h
		}
		for _, a := range waveActs {
			actionsByID[a.ActionID] = a
		}

		// Merge newly discovered steps into the next frontier.
		var nextFrontier []string
		for _, s := range waveSteps {
			if _, seen := visitedSteps[s.StepID]; seen {
				continue
			}
			visitedSteps[s.StepID] = s
			nextFrontier = append(nextFrontier, s.StepID)
		}
		sort.Strings(nextFrontier)

		// Merge row writes and schedule row-carry queries for any newly discovered
		// row or any row where a newly discovered step wrote at an earlier CommitTs.
		waveMinTs := make(map[RowRef]time.Time)
		for _, w := range waveRows {
			ref := RowRef{TableName: w.TableName, RowKey: w.RowKey}
			if writesByRow[ref] == nil {
				writesByRow[ref] = make(map[string]RowWrite)
			}
			writesByRow[ref][w.StepID] = w
			if cur, ok := waveMinTs[ref]; !ok || w.CommitTs.Before(cur) {
				waveMinTs[ref] = w.CommitTs
			}
		}

		var nextRowQueries []rowCarryQuery
		for ref, minTs := range waveMinTs {
			prevMin, alreadyQueried := queriedRowMinTs[ref]
			if alreadyQueried && !minTs.Before(prevMin) {
				continue
			}

			q := rowCarryQuery{
				Ref:   ref,
				MinTs: minTs,
			}
			if restoredTs, hasRestored := restoredRows[ref]; hasRestored {
				if !minTs.Before(restoredTs) {
					// All writes at or after RestoredTs cannot carry poison before RestoredTs.
					queriedRowMinTs[ref] = minTs
					continue
				}
				q.HasUpper = true
				q.UpperBound = restoredTs
			}
			if alreadyQueried && (!q.HasUpper || prevMin.Before(q.UpperBound)) {
				// We already scanned [prevMin, upper), so only need [minTs, prevMin).
				q.HasUpper = true
				q.UpperBound = prevMin
			}

			queriedRowMinTs[ref] = minTs
			nextRowQueries = append(nextRowQueries, q)
		}
		sort.Slice(nextRowQueries, func(i, j int) bool {
			if nextRowQueries[i].Ref.TableName != nextRowQueries[j].Ref.TableName {
				return nextRowQueries[i].Ref.TableName < nextRowQueries[j].Ref.TableName
			}
			return nextRowQueries[i].Ref.RowKey < nextRowQueries[j].Ref.RowKey
		})

		frontierSteps = nextFrontier
		pendingRowQueries = nextRowQueries
	}

	return buildCone(stepID, incidentID, visitedSteps, writesByRow, handoffsByID, actionsByID), nil
}

func buildCone(
	flaggedStepID, incidentID string,
	visitedSteps map[string]Step,
	writesByRow map[RowRef]map[string]RowWrite,
	handoffsByID map[string]Handoff,
	actionsByID map[string]Action,
) *Cone {
	steps := make([]Step, 0, len(visitedSteps))
	for _, s := range visitedSteps {
		steps = append(steps, s)
	}
	sort.Slice(steps, func(i, j int) bool {
		if !steps[i].CommitTs.Equal(steps[j].CommitTs) {
			return steps[i].CommitTs.Before(steps[j].CommitTs)
		}
		return steps[i].StepID < steps[j].StepID
	})

	rows := make([]AffectedRow, 0, len(writesByRow))
	for ref, byStep := range writesByRow {
		writes := make([]RowWrite, 0, len(byStep))
		for _, w := range byStep {
			writes = append(writes, w)
		}
		sort.Slice(writes, func(i, j int) bool {
			if !writes[i].CommitTs.Equal(writes[j].CommitTs) {
				return writes[i].CommitTs.Before(writes[j].CommitTs)
			}
			return writes[i].StepID < writes[j].StepID
		})

		commitTimes := make([]time.Time, 0, len(writes))
		for _, w := range writes {
			if len(commitTimes) == 0 || !commitTimes[len(commitTimes)-1].Equal(w.CommitTs) {
				commitTimes = append(commitTimes, w.CommitTs)
			}
		}

		rows = append(rows, AffectedRow{
			TableName:   ref.TableName,
			RowKey:      ref.RowKey,
			CommitTimes: commitTimes,
			Writes:      writes,
		})
	}
	sort.Slice(rows, func(i, j int) bool {
		if rows[i].TableName != rows[j].TableName {
			return rows[i].TableName < rows[j].TableName
		}
		return rows[i].RowKey < rows[j].RowKey
	})

	handoffs := make([]Handoff, 0, len(handoffsByID))
	for _, h := range handoffsByID {
		handoffs = append(handoffs, h)
	}
	sort.Slice(handoffs, func(i, j int) bool {
		return handoffs[i].HandoffID < handoffs[j].HandoffID
	})

	actions := make([]Action, 0, len(actionsByID))
	for _, a := range actionsByID {
		actions = append(actions, a)
	}
	sort.Slice(actions, func(i, j int) bool {
		return actions[i].ActionID < actions[j].ActionID
	})

	return &Cone{
		FlaggedStepID: flaggedStepID,
		IncidentID:    incidentID,
		Steps:         steps,
		StepsByID:     visitedSteps,
		Rows:          rows,
		Handoffs:      handoffs,
		Actions:       actions,
	}
}

func chunkStrings(in []string, size int) [][]string {
	if len(in) == 0 {
		return nil
	}
	if size <= 0 || len(in) <= size {
		return [][]string{in}
	}
	var out [][]string
	for start := 0; start < len(in); start += size {
		end := start + size
		if end > len(in) {
			end = len(in)
		}
		out = append(out, in[start:end])
	}
	return out
}

func chunkRowCarryQueries(in []rowCarryQuery, size int) [][]rowCarryQuery {
	if len(in) == 0 {
		return nil
	}
	if size <= 0 || len(in) <= size {
		return [][]rowCarryQuery{in}
	}
	var out [][]rowCarryQuery
	for start := 0; start < len(in); start += size {
		end := start + size
		if end > len(in) {
			end = len(in)
		}
		out = append(out, in[start:end])
	}
	return out
}
