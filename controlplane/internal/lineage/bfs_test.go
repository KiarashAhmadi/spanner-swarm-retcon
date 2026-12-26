package lineage

import (
	"context"
	"errors"
	"reflect"
	"testing"
	"time"
)

type fakeInput struct {
	SourceStepID string
	StepID       string
	Kind         string
	TableName    string
	RowKey       string
	SnapshotTs   time.Time
}

type fakeGraphReader struct {
	steps         map[string]Step
	inputs        []fakeInput
	writes        []RowWrite
	handoffs      []Handoff
	actions       []Action
	restoredRows  map[string]map[RowRef]time.Time // incidentID -> row -> RestoredTs
	rowCarryCalls int
}

func (f *fakeGraphReader) GetStep(_ context.Context, stepID string) (Step, bool, error) {
	s, ok := f.steps[stepID]
	return s, ok, nil
}

func (f *fakeGraphReader) GetRestoredRows(_ context.Context, incidentID string) (map[RowRef]time.Time, error) {
	out := make(map[RowRef]time.Time)
	for ref, ts := range f.restoredRows[incidentID] {
		out[ref] = ts
	}
	return out, nil
}

func (f *fakeGraphReader) QueryFedSteps(_ context.Context, sourceStepIDs []string) ([]Step, error) {
	srcSet := make(map[string]struct{}, len(sourceStepIDs))
	for _, id := range sourceStepIDs {
		srcSet[id] = struct{}{}
	}
	seen := make(map[string]struct{})
	var out []Step
	for _, in := range f.inputs {
		if _, ok := srcSet[in.SourceStepID]; !ok {
			continue
		}
		if _, dup := seen[in.StepID]; dup {
			continue
		}
		if dst, ok := f.steps[in.StepID]; ok {
			seen[in.StepID] = struct{}{}
			out = append(out, dst)
		}
	}
	return out, nil
}

func (f *fakeGraphReader) QueryWroteRows(_ context.Context, stepIDs []string) ([]RowWrite, error) {
	set := make(map[string]struct{}, len(stepIDs))
	for _, id := range stepIDs {
		set[id] = struct{}{}
	}
	var out []RowWrite
	for _, w := range f.writes {
		if _, ok := set[w.StepID]; ok {
			out = append(out, w)
		}
	}
	return out, nil
}

func (f *fakeGraphReader) QueryHandoffs(_ context.Context, stepIDs []string) ([]Handoff, error) {
	set := make(map[string]struct{}, len(stepIDs))
	for _, id := range stepIDs {
		set[id] = struct{}{}
	}
	var out []Handoff
	for _, h := range f.handoffs {
		if _, ok := set[h.StepID]; ok {
			out = append(out, h)
		}
	}
	return out, nil
}

func (f *fakeGraphReader) QueryActions(_ context.Context, stepIDs []string) ([]Action, error) {
	set := make(map[string]struct{}, len(stepIDs))
	for _, id := range stepIDs {
		set[id] = struct{}{}
	}
	var out []Action
	for _, a := range f.actions {
		if _, ok := set[a.StepID]; ok {
			out = append(out, a)
		}
	}
	return out, nil
}

func (f *fakeGraphReader) QueryRowCarrySteps(_ context.Context, queries []rowCarryQuery) ([]Step, error) {
	f.rowCarryCalls++
	seen := make(map[string]struct{})
	var out []Step
	for _, q := range queries {
		for _, in := range f.inputs {
			if in.Kind != "READ" || in.TableName != q.Ref.TableName || in.RowKey != q.Ref.RowKey {
				continue
			}
			if in.SnapshotTs.Before(q.MinTs) {
				continue
			}
			if q.HasUpper && !in.SnapshotTs.Before(q.UpperBound) {
				continue
			}
			if _, dup := seen[in.StepID]; dup {
				continue
			}
			if dst, ok := f.steps[in.StepID]; ok {
				seen[in.StepID] = struct{}{}
				out = append(out, dst)
			}
		}
	}
	return out, nil
}

func TestBlastRadius_BranchAndDiamondAndHealthyIsolation(t *testing.T) {
	t0 := time.Date(2026, 12, 25, 10, 0, 0, 0, time.UTC)
	ts := func(sec int) time.Time { return t0.Add(time.Duration(sec) * time.Second) }

	// Graph:
	// s0 -> s1, s2 (branches)
	// s1 -> s3, s2 -> s3 (shared descendant / diamond)
	// s3 -> s4 (turn edge)
	// healthy1 -> healthy2 (disconnected healthy graph, must NOT be included - I6)
	reader := &fakeGraphReader{
		steps: map[string]Step{
			"s0":       {StepID: "s0", AgentID: "a1", RunID: "r1", Kind: "AGENT", Status: "CLEAN", CommitTs: ts(1)},
			"s1":       {StepID: "s1", AgentID: "a2", RunID: "r2", Kind: "AGENT", Status: "CLEAN", CommitTs: ts(2)},
			"s2":       {StepID: "s2", AgentID: "a3", RunID: "r3", Kind: "AGENT", Status: "CLEAN", CommitTs: ts(3)},
			"s3":       {StepID: "s3", AgentID: "a4", RunID: "r4", Kind: "AGENT", Status: "CLEAN", CommitTs: ts(4)},
			"s4":       {StepID: "s4", AgentID: "a4", RunID: "r4", Kind: "AGENT", Status: "CLEAN", CommitTs: ts(5)},
			"healthy1": {StepID: "healthy1", AgentID: "h1", RunID: "rh", Kind: "AGENT", Status: "CLEAN", CommitTs: ts(1)},
			"healthy2": {StepID: "healthy2", AgentID: "h2", RunID: "rh2", Kind: "AGENT", Status: "CLEAN", CommitTs: ts(2)},
		},
		inputs: []fakeInput{
			{SourceStepID: "s0", StepID: "s1", Kind: "READ", TableName: "Entities", RowKey: `["e42"]`, SnapshotTs: ts(1)},
			{SourceStepID: "s0", StepID: "s2", Kind: "HANDOFF", RowKey: "h0", SnapshotTs: ts(2)},
			{SourceStepID: "s1", StepID: "s3", Kind: "READ", TableName: "Records", RowKey: `["r1"]`, SnapshotTs: ts(3)},
			{SourceStepID: "s2", StepID: "s3", Kind: "READ", TableName: "app.Assets", RowKey: `["a1"]`, SnapshotTs: ts(3)},
			{SourceStepID: "s3", StepID: "s4", Kind: "TURN", RowKey: "s4", SnapshotTs: ts(4)},
			{SourceStepID: "healthy1", StepID: "healthy2", Kind: "READ", TableName: "Entities", RowKey: `["e99"]`, SnapshotTs: ts(1)},
		},
		writes: []RowWrite{
			{StepID: "s0", TableName: "Entities", RowKey: `["e42"]`, Op: "UPDATE", CommitTs: ts(1)},
			{StepID: "s1", TableName: "Records", RowKey: `["r1"]`, Op: "INSERT", CommitTs: ts(2)},
			{StepID: "s2", TableName: "app.Assets", RowKey: `["a1"]`, Op: "UPDATE", CommitTs: ts(3)},
			{StepID: "s3", TableName: "Entities", RowKey: `["e42"]`, Op: "UPDATE", CommitTs: ts(4)},
			{StepID: "healthy1", TableName: "Entities", RowKey: `["e99"]`, Op: "UPDATE", CommitTs: ts(1)},
		},
		handoffs: []Handoff{
			{HandoffID: "h0", StepID: "s0", ToAgent: "a3", Status: "CONSUMED", ConsumedByStepID: "s2", CreatedAt: ts(1)},
			{HandoffID: "h1", StepID: "s4", ToAgent: "a5", Status: "QUEUED", CreatedAt: ts(5)},
			{HandoffID: "hh", StepID: "healthy1", ToAgent: "h2", Status: "QUEUED", CreatedAt: ts(1)},
		},
		actions: []Action{
			{ActionID: "act1", StepID: "s3", ActionType: "dispatch_webhook", Status: "PENDING", HoldUntil: ts(60), CreatedAt: ts(4)},
			{ActionID: "act2", StepID: "s4", ActionType: "send_notice", Status: "SENT", HoldUntil: ts(10), CreatedAt: ts(5)},
			{ActionID: "acth", StepID: "healthy2", ActionType: "dispatch_webhook", Status: "PENDING", HoldUntil: ts(60), CreatedAt: ts(2)},
		},
	}

	cone, err := blastRadius(context.Background(), reader, "s0", "")
	if err != nil {
		t.Fatalf("blastRadius returned error: %v", err)
	}

	wantSteps := []string{"s0", "s1", "s2", "s3", "s4"}
	if !reflect.DeepEqual(cone.StepIDs(), wantSteps) {
		t.Fatalf("steps = %v, want %v", cone.StepIDs(), wantSteps)
	}
	if cone.HasStep("healthy1") || cone.HasStep("healthy2") {
		t.Fatalf("healthy steps leaked into cone: %v", cone.StepIDs())
	}

	if len(cone.Rows) != 3 {
		t.Fatalf("len(rows) = %d, want 3", len(cone.Rows))
	}
	e42, ok := cone.Row("Entities", `["e42"]`)
	if !ok {
		t.Fatal("missing Entities [e42]")
	}
	wantE42Times := []time.Time{ts(1), ts(4)}
	if !reflect.DeepEqual(e42.CommitTimes, wantE42Times) {
		t.Fatalf("e42 CommitTimes = %v, want %v", e42.CommitTimes, wantE42Times)
	}

	if len(cone.Handoffs) != 2 || cone.Handoffs[0].HandoffID != "h0" || cone.Handoffs[1].HandoffID != "h1" {
		t.Fatalf("handoffs = %+v, want [h0, h1]", cone.Handoffs)
	}
	if len(cone.Actions) != 2 || cone.Actions[0].ActionID != "act1" || cone.Actions[1].ActionID != "act2" {
		t.Fatalf("actions = %+v, want [act1, act2]", cone.Actions)
	}
}

func TestBlastRadius_CarriedTaintAndRestoredBound(t *testing.T) {
	t0 := time.Date(2026, 12, 25, 10, 0, 0, 0, time.UTC)
	ts := func(sec int) time.Time { return t0.Add(time.Duration(sec) * time.Second) }

	// s_poison writes Entities["e42"] at t=10.
	// s_clean_blind updates Entities["e42"] at t=15 WITHOUT reading it (healthy edit).
	// s_reader_before read Entities["e42"] at t=5 (< 10) -> NOT contaminated.
	// s_reader_carried read Entities["e42"] at t=20 (after s_clean_blind overwrote RetconStepId,
	//   so its SourceStepId is s_clean_blind, NOT s_poison!) -> MUST be contaminated via row carry!
	// s_downstream fed by s_reader_carried -> MUST be contaminated!
	// Row is restored at t=30 for incident "inc-1".
	// s_reader_after_restore read Entities["e42"] at t=30 (>= RestoredTs) -> NOT contaminated!
	reader := &fakeGraphReader{
		steps: map[string]Step{
			"s_poison":               {StepID: "s_poison", CommitTs: ts(10)},
			"s_clean_blind":          {StepID: "s_clean_blind", CommitTs: ts(15)},
			"s_reader_before":        {StepID: "s_reader_before", CommitTs: ts(8)},
			"s_reader_carried":       {StepID: "s_reader_carried", CommitTs: ts(22)},
			"s_downstream":           {StepID: "s_downstream", CommitTs: ts(25)},
			"s_reader_after_restore": {StepID: "s_reader_after_restore", CommitTs: ts(32)},
		},
		inputs: []fakeInput{
			{SourceStepID: "untracked", StepID: "s_reader_before", Kind: "READ", TableName: "Entities", RowKey: `["e42"]`, SnapshotTs: ts(5)},
			{SourceStepID: "s_clean_blind", StepID: "s_reader_carried", Kind: "READ", TableName: "Entities", RowKey: `["e42"]`, SnapshotTs: ts(20)},
			{SourceStepID: "s_reader_carried", StepID: "s_downstream", Kind: "TURN", RowKey: "s_downstream", SnapshotTs: ts(22)},
			{SourceStepID: "retcon-undo", StepID: "s_reader_after_restore", Kind: "READ", TableName: "Entities", RowKey: `["e42"]`, SnapshotTs: ts(30)},
		},
		writes: []RowWrite{
			{StepID: "s_poison", TableName: "Entities", RowKey: `["e42"]`, Op: "UPDATE", CommitTs: ts(10)},
			{StepID: "s_clean_blind", TableName: "Entities", RowKey: `["e42"]`, Op: "UPDATE", CommitTs: ts(15)},
		},
		restoredRows: map[string]map[RowRef]time.Time{
			"inc-1": {
				{TableName: "Entities", RowKey: `["e42"]`}: ts(30),
			},
		},
	}

	cone, err := blastRadius(context.Background(), reader, "s_poison", "inc-1")
	if err != nil {
		t.Fatalf("blastRadius returned error: %v", err)
	}

	want := []string{"s_poison", "s_reader_carried", "s_downstream"}
	if !reflect.DeepEqual(cone.StepIDs(), want) {
		t.Fatalf("steps = %v, want %v", cone.StepIDs(), want)
	}
	if cone.HasStep("s_clean_blind") {
		t.Fatal("blind healthy writer s_clean_blind must NOT be contaminated")
	}
	if cone.HasStep("s_reader_before") {
		t.Fatal("pre-poison reader s_reader_before must NOT be contaminated")
	}
	if cone.HasStep("s_reader_after_restore") {
		t.Fatal("post-restore reader s_reader_after_restore must NOT be contaminated")
	}
}

func TestBlastRadius_EarlierWriteOnDeeperBranchRequeriesRowCarry(t *testing.T) {
	t0 := time.Date(2026, 12, 25, 10, 0, 0, 0, time.UTC)
	ts := func(sec int) time.Time { return t0.Add(time.Duration(sec) * time.Second) }

	// s0 -> s_late (depth 1, writes R at t=10)
	// s0 -> s1 (depth 1) -> s_early (depth 2, writes R at t=4)
	// s_mid read R at t=6 (from an unrelated clean partial update), between t=4 and t=10!
	reader := &fakeGraphReader{
		steps: map[string]Step{
			"s0":      {StepID: "s0", CommitTs: ts(1)},
			"s1":      {StepID: "s1", CommitTs: ts(2)},
			"s_early": {StepID: "s_early", CommitTs: ts(4)},
			"s_mid":   {StepID: "s_mid", CommitTs: ts(7)},
			"s_late":  {StepID: "s_late", CommitTs: ts(10)},
		},
		inputs: []fakeInput{
			{SourceStepID: "s0", StepID: "s_late", Kind: "TURN", RowKey: "s_late", SnapshotTs: ts(9)},
			{SourceStepID: "s0", StepID: "s1", Kind: "TURN", RowKey: "s1", SnapshotTs: ts(1)},
			{SourceStepID: "s1", StepID: "s_early", Kind: "TURN", RowKey: "s_early", SnapshotTs: ts(3)},
			{SourceStepID: "clean_other", StepID: "s_mid", Kind: "READ", TableName: "Records", RowKey: `["r9"]`, SnapshotTs: ts(6)},
		},
		writes: []RowWrite{
			{StepID: "s_late", TableName: "Records", RowKey: `["r9"]`, Op: "UPDATE", CommitTs: ts(10)},
			{StepID: "s_early", TableName: "Records", RowKey: `["r9"]`, Op: "UPDATE", CommitTs: ts(4)},
		},
	}

	cone, err := blastRadius(context.Background(), reader, "s0", "")
	if err != nil {
		t.Fatalf("blastRadius returned error: %v", err)
	}

	want := []string{"s0", "s1", "s_early", "s_mid", "s_late"}
	if !reflect.DeepEqual(cone.StepIDs(), want) {
		t.Fatalf("steps = %v, want %v", cone.StepIDs(), want)
	}
	row, ok := cone.Row("Records", `["r9"]`)
	if !ok {
		t.Fatal("missing Records [r9]")
	}
	wantTimes := []time.Time{ts(4), ts(10)}
	if !reflect.DeepEqual(row.CommitTimes, wantTimes) {
		t.Fatalf("CommitTimes = %v, want %v", row.CommitTimes, wantTimes)
	}
}

func TestBlastRadius_StepNotFound(t *testing.T) {
	reader := &fakeGraphReader{steps: map[string]Step{}}
	_, err := blastRadius(context.Background(), reader, "missing", "")
	if !errors.Is(err, ErrStepNotFound) {
		t.Fatalf("err = %v, want ErrStepNotFound", err)
	}
	_, err = blastRadius(context.Background(), reader, "", "")
	if !errors.Is(err, ErrStepNotFound) {
		t.Fatalf("empty stepID err = %v, want ErrStepNotFound", err)
	}
}

func TestBlastRadius_CycleResilience(t *testing.T) {
	t0 := time.Date(2026, 12, 25, 10, 0, 0, 0, time.UTC)
	reader := &fakeGraphReader{
		steps: map[string]Step{
			"s0": {StepID: "s0", CommitTs: t0},
			"s1": {StepID: "s1", CommitTs: t0.Add(time.Second)},
		},
		inputs: []fakeInput{
			{SourceStepID: "s0", StepID: "s1", Kind: "TURN"},
			{SourceStepID: "s1", StepID: "s0", Kind: "TURN"},
			{SourceStepID: "s0", StepID: "s0", Kind: "TURN"},
		},
	}
	cone, err := blastRadius(context.Background(), reader, "s0", "")
	if err != nil {
		t.Fatalf("blastRadius error: %v", err)
	}
	want := []string{"s0", "s1"}
	if !reflect.DeepEqual(cone.StepIDs(), want) {
		t.Fatalf("steps = %v, want %v", cone.StepIDs(), want)
	}
}

func TestChunkStrings(t *testing.T) {
	chunks := chunkStrings([]string{"a", "b", "c", "d", "e"}, 2)
	want := [][]string{{"a", "b"}, {"c", "d"}, {"e"}}
	if !reflect.DeepEqual(chunks, want) {
		t.Fatalf("chunks = %v, want %v", chunks, want)
	}
}

func TestBlastRadius_BatchesRowCarryPerLevel(t *testing.T) {
	t0 := time.Date(2026, 12, 25, 10, 0, 0, 0, time.UTC)
	reader := &fakeGraphReader{
		steps: map[string]Step{
			"s0": {StepID: "s0", CommitTs: t0},
			"s1": {StepID: "s1", CommitTs: t0.Add(2 * time.Second)},
		},
		writes: []RowWrite{
			{StepID: "s0", TableName: "Entities", RowKey: `["e1"]`, Op: "UPDATE", CommitTs: t0},
			{StepID: "s0", TableName: "Entities", RowKey: `["e2"]`, Op: "UPDATE", CommitTs: t0},
			{StepID: "s0", TableName: "Records", RowKey: `["r1"]`, Op: "INSERT", CommitTs: t0},
			{StepID: "s0", TableName: "Embeddings", RowKey: `["m1"]`, Op: "INSERT", CommitTs: t0},
			{StepID: "s0", TableName: "app.Assets", RowKey: `["a1"]`, Op: "INSERT", CommitTs: t0},
		},
		inputs: []fakeInput{
			{SourceStepID: "clean", StepID: "s1", Kind: "READ", TableName: "app.Assets", RowKey: `["a1"]`, SnapshotTs: t0.Add(time.Second)},
		},
	}

	cone, err := blastRadius(context.Background(), reader, "s0", "")
	if err != nil {
		t.Fatalf("blastRadius error: %v", err)
	}
	if !cone.HasStep("s1") {
		t.Fatalf("expected s1 in cone, got %v", cone.StepIDs())
	}
	if reader.rowCarryCalls != 1 {
		t.Fatalf("rowCarryCalls = %d, want 1 batched call for 5 rows written in wave 0", reader.rowCarryCalls)
	}
}
