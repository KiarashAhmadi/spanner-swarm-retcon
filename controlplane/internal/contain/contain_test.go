package contain

import (
	"context"
	"errors"
	"fmt"
	"sort"
	"sync"
	"testing"
	"time"

	"github.com/KiarashAhmadi/spanner-swarm-retcon/controlplane/internal/lineage"
)

type fakeEdge struct {
	source string
	dst    string
	kind   string
	table  string
	rowKey string
	snapTs time.Time
}

type fakeBackend struct {
	mu              sync.Mutex
	now             time.Time
	nextID          int
	steps           map[string]lineage.Step
	edges           []fakeEdge
	writes          []lineage.RowWrite
	handoffs        map[string]lineage.Handoff
	handoffQueue    map[string]bool
	actions         map[string]lineage.Action
	actionQueue     map[string]bool
	incidents       map[string]Incident
	incidentByStep  map[string]string
	quarantinedRows map[string]map[lineage.RowRef]time.Time // incidentID -> row -> PoisonTs
	strongSweeps    int
	onSweepStart    func(sweep int, b *fakeBackend)
	batchTxns       int
}

func newFakeBackend() *fakeBackend {
	return &fakeBackend{
		now:             time.Date(2026, 12, 25, 12, 0, 0, 0, time.UTC),
		steps:           make(map[string]lineage.Step),
		handoffs:        make(map[string]lineage.Handoff),
		handoffQueue:    make(map[string]bool),
		actions:         make(map[string]lineage.Action),
		actionQueue:     make(map[string]bool),
		incidents:       make(map[string]Incident),
		incidentByStep:  make(map[string]string),
		quarantinedRows: make(map[string]map[lineage.RowRef]time.Time),
	}
}

func (f *fakeBackend) tick() time.Time {
	f.now = f.now.Add(time.Second)
	return f.now
}

func (f *fakeBackend) applyBatchLocked(incidentID string, batch BatchPlan) {
	inc := f.incidents[incidentID]
	if inc.Phase == incidentPhaseFlagged {
		inc.Phase = incidentPhaseContaining
		f.incidents[incidentID] = inc
	}

	stepSet := make(map[string]struct{}, len(batch.StepIDs))
	for _, sid := range batch.StepIDs {
		stepSet[sid] = struct{}{}
		s := f.steps[sid]
		needUpdate, setInc := ShouldUpdateStep(s.Status, s.IncidentID)
		if needUpdate {
			s.Status = stepStatusQuarantined
			if setInc {
				s.IncidentID = incidentID
			}
			f.steps[sid] = s
		}
	}

	if f.quarantinedRows[incidentID] == nil {
		f.quarantinedRows[incidentID] = make(map[lineage.RowRef]time.Time)
	}
	for ref, minTs := range batch.RowMinPoisonTs {
		existing, ok := f.quarantinedRows[incidentID][ref]
		if ShouldUpsertQuarantinedRow(ok, existing, minTs) {
			f.quarantinedRows[incidentID][ref] = minTs
		}
	}

	for id, a := range f.actions {
		if _, ok := stepSet[a.StepID]; !ok {
			continue
		}
		next, delQ, changed := NextActionStatus(a.Status)
		if !changed {
			continue
		}
		a.Status = next
		if a.IncidentID == "" {
			a.IncidentID = incidentID
		}
		f.actions[id] = a
		if delQ {
			delete(f.actionQueue, id)
		}
	}

	for id, h := range f.handoffs {
		if _, ok := stepSet[h.StepID]; !ok {
			continue
		}
		next, delQ, changed := NextHandoffStatus(h.Status)
		if !changed {
			continue
		}
		h.Status = next
		if h.IncidentID == "" {
			h.IncidentID = incidentID
		}
		f.handoffs[id] = h
		if delQ {
			delete(f.handoffQueue, id)
		}
	}
}

func (f *fakeBackend) FlagStep(_ context.Context, req FlagRequest, newIncidentID string) (*Incident, error) {
	f.mu.Lock()
	defer f.mu.Unlock()

	if _, ok := f.steps[req.StepID]; !ok {
		return nil, fmt.Errorf("%w: %s", ErrStepNotFound, req.StepID)
	}
	if existingID, ok := f.incidentByStep[req.StepID]; ok {
		inc := f.incidents[existingID]
		return &inc, nil
	}

	if newIncidentID == "" {
		f.nextID++
		newIncidentID = fmt.Sprintf("inc-%d", f.nextID)
	}
	inc := Incident{
		IncidentID:    newIncidentID,
		FlaggedStepID: req.StepID,
		Reason:        req.Reason,
		FlaggedBy:     req.FlaggedBy,
		Phase:         incidentPhaseFlagged,
		Sweeps:        0,
		CreatedAt:     f.tick(),
	}
	f.incidents[newIncidentID] = inc
	f.incidentByStep[req.StepID] = newIncidentID

	// Atomically quarantine the flagged step alone first (I4).
	rowMin := make(map[lineage.RowRef]time.Time)
	for _, w := range f.writes {
		if w.StepID != req.StepID {
			continue
		}
		ref := lineage.RowRef{TableName: w.TableName, RowKey: w.RowKey}
		if cur, ok := rowMin[ref]; !ok || w.CommitTs.Before(cur) {
			rowMin[ref] = w.CommitTs
		}
	}
	f.applyBatchLocked(newIncidentID, BatchPlan{
		StepIDs:        []string{req.StepID},
		RowMinPoisonTs: rowMin,
	})
	// Keep phase FLAGGED right after FlagStep (applyBatchLocked moves FLAGGED -> CONTAINING; restore FLAGGED so first sweep records CONTAINING).
	inc = f.incidents[newIncidentID]
	inc.Phase = incidentPhaseFlagged
	f.incidents[newIncidentID] = inc
	return &inc, nil
}

func (f *fakeBackend) LoadIncident(_ context.Context, incidentID string) (*Incident, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	inc, ok := f.incidents[incidentID]
	if !ok {
		return nil, fmt.Errorf("%w: %s", ErrIncidentNotFound, incidentID)
	}
	return &inc, nil
}

func (f *fakeBackend) StrongSweep(_ context.Context, flaggedStepID, incidentID string) (*lineage.Cone, map[lineage.RowRef]time.Time, error) {
	f.mu.Lock()
	f.strongSweeps++
	sweepNum := f.strongSweeps
	cb := f.onSweepStart
	f.mu.Unlock()

	if cb != nil {
		cb(sweepNum, f)
	}

	f.mu.Lock()
	defer f.mu.Unlock()

	// BFS over steps + row carry.
	visited := map[string]lineage.Step{flaggedStepID: f.steps[flaggedStepID]}
	changed := true
	for changed {
		changed = false
		rowMin := make(map[lineage.RowRef]time.Time)
		for _, w := range f.writes {
			if _, ok := visited[w.StepID]; !ok {
				continue
			}
			ref := lineage.RowRef{TableName: w.TableName, RowKey: w.RowKey}
			if cur, ok := rowMin[ref]; !ok || w.CommitTs.Before(cur) {
				rowMin[ref] = w.CommitTs
			}
		}
		for _, e := range f.edges {
			if _, ok := visited[e.dst]; ok {
				continue
			}
			_, srcContam := visited[e.source]
			rowCarry := false
			if e.kind == "READ" {
				if minTs, ok := rowMin[lineage.RowRef{TableName: e.table, RowKey: e.rowKey}]; ok && !e.snapTs.Before(minTs) {
					rowCarry = true
				}
			}
			if srcContam || rowCarry {
				visited[e.dst] = f.steps[e.dst]
				changed = true
			}
		}
	}

	steps := make([]lineage.Step, 0, len(visited))
	for _, s := range visited {
		steps = append(steps, s)
	}
	sort.Slice(steps, func(i, j int) bool {
		if !steps[i].CommitTs.Equal(steps[j].CommitTs) {
			return steps[i].CommitTs.Before(steps[j].CommitTs)
		}
		return steps[i].StepID < steps[j].StepID
	})

	writesByRow := make(map[lineage.RowRef][]lineage.RowWrite)
	for _, w := range f.writes {
		if _, ok := visited[w.StepID]; ok {
			ref := lineage.RowRef{TableName: w.TableName, RowKey: w.RowKey}
			writesByRow[ref] = append(writesByRow[ref], w)
		}
	}
	rows := make([]lineage.AffectedRow, 0, len(writesByRow))
	for ref, ws := range writesByRow {
		sort.Slice(ws, func(i, j int) bool { return ws[i].CommitTs.Before(ws[j].CommitTs) })
		times := make([]time.Time, 0, len(ws))
		for _, w := range ws {
			times = append(times, w.CommitTs)
		}
		rows = append(rows, lineage.AffectedRow{
			TableName:   ref.TableName,
			RowKey:      ref.RowKey,
			CommitTimes: times,
			Writes:      ws,
		})
	}

	var handoffs []lineage.Handoff
	for _, h := range f.handoffs {
		if _, ok := visited[h.StepID]; ok {
			handoffs = append(handoffs, h)
		}
	}
	var actions []lineage.Action
	for _, a := range f.actions {
		if _, ok := visited[a.StepID]; ok {
			actions = append(actions, a)
		}
	}

	existing := make(map[lineage.RowRef]time.Time)
	for ref, ts := range f.quarantinedRows[incidentID] {
		existing[ref] = ts
	}

	return &lineage.Cone{
		FlaggedStepID: flaggedStepID,
		IncidentID:    incidentID,
		Steps:         steps,
		StepsByID:     visited,
		Rows:          rows,
		Handoffs:      handoffs,
		Actions:       actions,
	}, existing, nil
}

func (f *fakeBackend) QuarantineBatch(_ context.Context, incidentID string, batch BatchPlan) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.batchTxns++
	f.applyBatchLocked(incidentID, batch)
	return nil
}

func (f *fakeBackend) RecordSweep(_ context.Context, incidentID string) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	inc := f.incidents[incidentID]
	inc.Sweeps++
	f.incidents[incidentID] = inc
	return nil
}

func (f *fakeBackend) MarkContained(_ context.Context, incidentID string) (*Incident, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	inc := f.incidents[incidentID]
	if inc.Phase == incidentPhaseFlagged || inc.Phase == incidentPhaseContaining {
		now := f.tick()
		inc.Phase = incidentPhaseContained
		inc.Sweeps++
		inc.ContainedAt = &now
		f.incidents[incidentID] = inc
	}
	return &inc, nil
}

func (f *fakeBackend) ListIncompleteIncidents(_ context.Context) ([]Incident, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	var out []Incident
	for _, inc := range f.incidents {
		if inc.Phase == incidentPhaseFlagged || inc.Phase == incidentPhaseContaining || inc.Phase == incidentPhaseResolving {
			out = append(out, inc)
		}
	}
	sort.Slice(out, func(i, j int) bool { return out[i].IncidentID < out[j].IncidentID })
	return out, nil
}

func TestI4_I5_I6_ContainmentActionsHandoffsAndMidSweepCommit(t *testing.T) {
	b := newFakeBackend()
	t0 := b.now

	b.steps["s0"] = lineage.Step{StepID: "s0", Status: stepStatusClean, CommitTs: t0.Add(1 * time.Second)}
	b.steps["s1"] = lineage.Step{StepID: "s1", Status: stepStatusClean, CommitTs: t0.Add(2 * time.Second)}
	b.steps["healthy"] = lineage.Step{StepID: "healthy", Status: stepStatusClean, CommitTs: t0.Add(2 * time.Second)}

	b.edges = append(b.edges, fakeEdge{source: "s0", dst: "s1", kind: "READ", table: "Customers", rowKey: `["c42"]`, snapTs: t0.Add(2 * time.Second)})
	b.writes = append(b.writes,
		lineage.RowWrite{StepID: "s0", TableName: "Customers", RowKey: `["c42"]`, Op: "UPDATE", CommitTs: t0.Add(1 * time.Second)},
		lineage.RowWrite{StepID: "s1", TableName: "Customers", RowKey: `["c42"]`, Op: "UPDATE", CommitTs: t0.Add(2 * time.Second)},
		lineage.RowWrite{StepID: "healthy", TableName: "Customers", RowKey: `["c99"]`, Op: "UPDATE", CommitTs: t0.Add(2 * time.Second)},
	)

	// Actions: PENDING -> CANCELLED + queue deleted; SENDING & SENT -> COMPENSATION_REQUIRED; healthy untouched.
	b.actions["a_pending"] = lineage.Action{ActionID: "a_pending", StepID: "s1", Status: actionStatusPending}
	b.actionQueue["a_pending"] = true
	b.actions["a_sending"] = lineage.Action{ActionID: "a_sending", StepID: "s1", Status: actionStatusSending}
	b.actions["a_sent"] = lineage.Action{ActionID: "a_sent", StepID: "s1", Status: actionStatusSent}
	b.actions["a_healthy"] = lineage.Action{ActionID: "a_healthy", StepID: "healthy", Status: actionStatusPending}
	b.actionQueue["a_healthy"] = true

	// Handoffs: QUEUED -> CANCELLED + queue deleted; CONSUMED stays CONSUMED; healthy untouched.
	b.handoffs["h_queued"] = lineage.Handoff{HandoffID: "h_queued", StepID: "s1", Status: handoffStatusQueued}
	b.handoffQueue["h_queued"] = true
	b.handoffs["h_consumed"] = lineage.Handoff{HandoffID: "h_consumed", StepID: "s0", Status: handoffStatusConsumed}
	b.handoffs["h_healthy"] = lineage.Handoff{HandoffID: "h_healthy", StepID: "healthy", Status: handoffStatusQueued}
	b.handoffQueue["h_healthy"] = true

	// Simulate an agent commit landing between sweep 1 and sweep 2 (I5).
	b.onSweepStart = func(sweep int, fb *fakeBackend) {
		if sweep == 2 {
			fb.mu.Lock()
			defer fb.mu.Unlock()
			fb.steps["s_late"] = lineage.Step{StepID: "s_late", Status: stepStatusClean, CommitTs: t0.Add(10 * time.Second)}
			fb.edges = append(fb.edges, fakeEdge{source: "s1", dst: "s_late", kind: "READ", table: "Customers", rowKey: `["c42"]`, snapTs: t0.Add(9 * time.Second)})
			fb.actions["a_late"] = lineage.Action{ActionID: "a_late", StepID: "s_late", Status: actionStatusPending}
			fb.actionQueue["a_late"] = true
		}
	}

	runner := newRunnerWithBackend(b)
	inc, err := runner.FlagAndContain(context.Background(), FlagRequest{
		StepID:    "s0",
		Reason:    "fake VIP",
		FlaggedBy: "operator",
	})
	if err != nil {
		t.Fatalf("FlagAndContain error: %v", err)
	}

	if inc.Phase != incidentPhaseContained {
		t.Fatalf("phase = %q, want CONTAINED", inc.Phase)
	}
	if inc.Steps != 3 {
		t.Fatalf("steps = %d, want 3 (s0, s1, s_late)", inc.Steps)
	}
	if inc.Sweeps != 3 {
		t.Fatalf("sweeps = %d, want 3 (sweep1 catches s1, sweep2 catches s_late, sweep3 confirms clean)", inc.Sweeps)
	}
	if inc.ContainedAt == nil {
		t.Fatal("ContainedAt must be set")
	}

	// Verify I4: pending actions & queued handoffs cancelled and queue rows deleted.
	if b.actions["a_pending"].Status != actionStatusCancelled || b.actionQueue["a_pending"] {
		t.Fatalf("a_pending not cancelled+deleted: %+v inQueue=%v", b.actions["a_pending"], b.actionQueue["a_pending"])
	}
	if b.actions["a_late"].Status != actionStatusCancelled || b.actionQueue["a_late"] {
		t.Fatalf("a_late not cancelled+deleted: %+v inQueue=%v", b.actions["a_late"], b.actionQueue["a_late"])
	}
	if b.actions["a_sending"].Status != actionStatusCompensationRequired {
		t.Fatalf("a_sending status = %q, want COMPENSATION_REQUIRED", b.actions["a_sending"].Status)
	}
	if b.actions["a_sent"].Status != actionStatusCompensationRequired {
		t.Fatalf("a_sent status = %q, want COMPENSATION_REQUIRED", b.actions["a_sent"].Status)
	}
	if b.handoffs["h_queued"].Status != handoffStatusCancelled || b.handoffQueue["h_queued"] {
		t.Fatalf("h_queued not cancelled+deleted: %+v inQueue=%v", b.handoffs["h_queued"], b.handoffQueue["h_queued"])
	}
	if b.handoffs["h_consumed"].Status != handoffStatusConsumed {
		t.Fatalf("h_consumed status = %q, want CONSUMED", b.handoffs["h_consumed"].Status)
	}

	// Verify QuarantinedRows recorded minimum PoisonTs (s0's t0+1s, not s1's t0+2s).
	ref := lineage.RowRef{TableName: "Customers", RowKey: `["c42"]`}
	if got := b.quarantinedRows[inc.IncidentID][ref]; !got.Equal(t0.Add(1 * time.Second)) {
		t.Fatalf("QuarantinedRows PoisonTs = %v, want %v", got, t0.Add(1*time.Second))
	}

	// Verify I6: healthy step, row, action, and handoff completely untouched.
	if b.steps["healthy"].Status != stepStatusClean {
		t.Fatalf("healthy step modified: %+v", b.steps["healthy"])
	}
	if b.actions["a_healthy"].Status != actionStatusPending || !b.actionQueue["a_healthy"] {
		t.Fatalf("healthy action modified: %+v inQueue=%v", b.actions["a_healthy"], b.actionQueue["a_healthy"])
	}
	if b.handoffs["h_healthy"].Status != handoffStatusQueued || !b.handoffQueue["h_healthy"] {
		t.Fatalf("healthy handoff modified: %+v inQueue=%v", b.handoffs["h_healthy"], b.handoffQueue["h_healthy"])
	}

	// Duplicate FlagAndContain returns the existing incident without re-creating.
	dup, err := runner.FlagAndContain(context.Background(), FlagRequest{
		StepID:    "s0",
		Reason:    "duplicate",
		FlaggedBy: "operator",
	})
	if err != nil {
		t.Fatalf("duplicate FlagAndContain error: %v", err)
	}
	if dup.IncidentID != inc.IncidentID {
		t.Fatalf("duplicate returned %q, want %q", dup.IncidentID, inc.IncidentID)
	}
}

func TestI8_CrashAfterFirstBatchAndResume(t *testing.T) {
	b := newFakeBackend()
	t0 := b.now

	// Create root + 5 downstream steps with batchSize=2 -> 3 batches needed.
	b.steps["root"] = lineage.Step{StepID: "root", Status: stepStatusClean, CommitTs: t0}
	for i := 1; i <= 5; i++ {
		id := fmt.Sprintf("d%d", i)
		b.steps[id] = lineage.Step{StepID: id, Status: stepStatusClean, CommitTs: t0.Add(time.Duration(i) * time.Second)}
		b.edges = append(b.edges, fakeEdge{source: "root", dst: id, kind: "TURN"})
	}

	crashErr := errors.New("simulated coordinator crash after batch 1")
	crashedRunner := newRunnerWithBackend(b,
		WithBatchSize(2),
		WithAfterBatchHook(func(_ context.Context, sweep, batch int) error {
			if sweep == 1 && batch == 1 {
				return crashErr
			}
			return nil
		}),
	)

	_, err := crashedRunner.FlagAndContain(context.Background(), FlagRequest{
		StepID:    "root",
		FlaggedBy: "op",
	})
	if !errors.Is(err, crashErr) {
		t.Fatalf("expected crashErr, got %v", err)
	}

	// Confirm partial progress is persisted in Spanner (root + 2 steps quarantined, phase=CONTAINING).
	quarantinedCount := 0
	for _, s := range b.steps {
		if s.Status == stepStatusQuarantined {
			quarantinedCount++
		}
	}
	if quarantinedCount != 3 {
		t.Fatalf("after crash after batch 1, quarantinedCount = %d, want 3", quarantinedCount)
	}

	// Fresh coordinator instance resumes from Spanner state alone (I8).
	freshRunner := newRunnerWithBackend(b, WithBatchSize(2))
	res, err := freshRunner.ResumeAll(context.Background(), nil)
	if err != nil {
		t.Fatalf("ResumeAll error: %v", err)
	}
	if len(res.Contained) != 1 {
		t.Fatalf("res.Contained = %v, want 1 incident", res.Contained)
	}

	inc, err := freshRunner.GetIncident(context.Background(), res.Contained[0])
	if err != nil {
		t.Fatalf("GetIncident error: %v", err)
	}
	if inc.Phase != incidentPhaseContained || inc.Steps != 6 {
		t.Fatalf("resumed incident = %+v, want CONTAINED with 6 steps", inc)
	}
	for id, s := range b.steps {
		if s.Status != stepStatusQuarantined {
			t.Fatalf("step %s not quarantined after resume", id)
		}
	}
}

func TestOverlappingIncidentsPreserveIncidentID(t *testing.T) {
	b := newFakeBackend()
	t0 := b.now

	// r1 -> shared, r2 -> shared
	b.steps["r1"] = lineage.Step{StepID: "r1", Status: stepStatusClean, CommitTs: t0.Add(1 * time.Second)}
	b.steps["r2"] = lineage.Step{StepID: "r2", Status: stepStatusClean, CommitTs: t0.Add(2 * time.Second)}
	b.steps["shared"] = lineage.Step{StepID: "shared", Status: stepStatusClean, CommitTs: t0.Add(3 * time.Second)}
	b.edges = append(b.edges,
		fakeEdge{source: "r1", dst: "shared", kind: "TURN"},
		fakeEdge{source: "r2", dst: "shared", kind: "TURN"},
	)
	b.writes = append(b.writes, lineage.RowWrite{
		StepID: "shared", TableName: "Orders", RowKey: `["o1"]`, Op: "UPDATE", CommitTs: t0.Add(3 * time.Second),
	})

	runner := newRunnerWithBackend(b)
	inc1, err := runner.FlagAndContain(context.Background(), FlagRequest{StepID: "r1", FlaggedBy: "op"})
	if err != nil {
		t.Fatalf("inc1 error: %v", err)
	}
	inc2, err := runner.FlagAndContain(context.Background(), FlagRequest{StepID: "r2", FlaggedBy: "op"})
	if err != nil {
		t.Fatalf("inc2 error: %v", err)
	}

	if b.steps["shared"].IncidentID != inc1.IncidentID {
		t.Fatalf("shared.IncidentID = %q, want %q (must not be overwritten by %q)",
			b.steps["shared"].IncidentID, inc1.IncidentID, inc2.IncidentID)
	}
	// Both incidents must have their own QuarantinedRows entry for shared's row.
	ref := lineage.RowRef{TableName: "Orders", RowKey: `["o1"]`}
	if _, ok := b.quarantinedRows[inc1.IncidentID][ref]; !ok {
		t.Fatal("missing QuarantinedRows for inc1")
	}
	if _, ok := b.quarantinedRows[inc2.IncidentID][ref]; !ok {
		t.Fatal("missing QuarantinedRows for inc2")
	}
}

func TestPlanSweep_DefaultBatchSize25(t *testing.T) {
	t0 := time.Date(2026, 12, 25, 10, 0, 0, 0, time.UTC)
	steps := make([]lineage.Step, 60)
	for i := range steps {
		steps[i] = lineage.Step{
			StepID:   fmt.Sprintf("s%02d", i),
			Status:   stepStatusClean,
			CommitTs: t0.Add(time.Duration(i) * time.Second),
		}
	}
	cone := &lineage.Cone{Steps: steps}
	batches := PlanSweep(cone, nil, 0)
	if len(batches) != 3 {
		t.Fatalf("len(batches) = %d, want 3", len(batches))
	}
	if len(batches[0].StepIDs) != 25 || len(batches[1].StepIDs) != 25 || len(batches[2].StepIDs) != 10 {
		t.Fatalf("batch sizes = [%d, %d, %d], want [25, 25, 10]",
			len(batches[0].StepIDs), len(batches[1].StepIDs), len(batches[2].StepIDs))
	}
}

func TestFlagAndContain_SingleStepNoDescendantsRunsConfirmingSweep(t *testing.T) {
	b := newFakeBackend()
	b.steps["solo"] = lineage.Step{StepID: "solo", Status: stepStatusClean, CommitTs: b.now}
	runner := newRunnerWithBackend(b)

	inc, err := runner.FlagAndContain(context.Background(), FlagRequest{
		StepID:    "solo",
		FlaggedBy: "op",
	})
	if err != nil {
		t.Fatalf("FlagAndContain error: %v", err)
	}
	if inc.Phase != incidentPhaseContained || inc.Steps != 1 || inc.Sweeps != 1 {
		t.Fatalf("inc = %+v, want CONTAINED with 1 step and 1 confirming sweep", inc)
	}
}

func TestResumeAll_InvokesResolverForResolvingOnly(t *testing.T) {
	b := newFakeBackend()
	b.steps["s1"] = lineage.Step{StepID: "s1", Status: stepStatusClean, CommitTs: b.now}
	b.incidents["inc-contained"] = Incident{IncidentID: "inc-contained", FlaggedStepID: "s1", Phase: incidentPhaseContained}
	b.incidents["inc-resolving"] = Incident{IncidentID: "inc-resolving", FlaggedStepID: "s1", Phase: incidentPhaseResolving}
	b.incidents["inc-resolved"] = Incident{IncidentID: "inc-resolved", FlaggedStepID: "s1", Phase: incidentPhaseResolved}

	var resolved []string
	runner := newRunnerWithBackend(b)
	res, err := runner.ResumeAll(context.Background(), func(_ context.Context, id string) error {
		resolved = append(resolved, id)
		return nil
	})
	if err != nil {
		t.Fatalf("ResumeAll error: %v", err)
	}
	if len(resolved) != 1 || resolved[0] != "inc-resolving" {
		t.Fatalf("resolved = %v, want [inc-resolving]", resolved)
	}
	if len(res.Contained) != 0 || len(res.Resolved) != 1 || res.Resolved[0] != "inc-resolving" {
		t.Fatalf("res = %+v, want only inc-resolving", res)
	}
}
