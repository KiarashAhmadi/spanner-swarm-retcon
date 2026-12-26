package resolve

import (
	"reflect"
	"testing"

	"github.com/KiarashAhmadi/spanner-swarm-retcon/controlplane/internal/store"
)

func TestPhaseForAction(t *testing.T) {
	if got := PhaseForAction(PlanReinsert); got != PhaseReinsert {
		t.Fatalf("PlanReinsert -> %v, want PhaseReinsert", got)
	}
	if got := PhaseForAction(PlanDelete); got != PhaseDelete {
		t.Fatalf("PlanDelete -> %v, want PhaseDelete", got)
	}
	for _, act := range []PlanAction{PlanRestore, PlanMerge, PlanNoop, PlanReview} {
		if got := PhaseForAction(act); got != PhaseUpdate {
			t.Fatalf("%s -> %v, want PhaseUpdate", act, got)
		}
	}
}

func TestBuildDependencyGraph_InterleavedChainFKDAGAndSelfFK(t *testing.T) {
	catalog := map[string]store.Table{
		"AParents": {
			Name: "AParents",
			ReferencingChildren: []store.ChildRef{
				{ChildTable: "ZUntracked", Kind: store.ChildRefKindForeignKey, DeleteRule: "CASCADE", ChildTracked: false},
			},
		},
		"ZChildren": {
			Name:        "ZChildren",
			ParentTable: "AParents",
		},
		"AGrandChildren": {
			Name:        "AGrandChildren",
			ParentTable: "ZChildren",
		},
		// Diamond FK DAG: ZRoot -> ALeft -> ZBottom, ZRoot -> ZBottom.
		"ZRoot": {Name: "ZRoot"},
		"ALeft": {
			Name: "ALeft",
			ForeignKeys: []store.ForeignKey{
				{ConstraintName: "FK_ALeft_ZRoot", Columns: []string{"RootId"}, ReferencedTable: "ZRoot", ReferencedColumns: []string{"Id"}},
			},
		},
		"ZBottom": {
			Name: "ZBottom",
			ForeignKeys: []store.ForeignKey{
				{ConstraintName: "FK_ZBottom_ZRoot", Columns: []string{"RootId"}, ReferencedTable: "ZRoot", ReferencedColumns: []string{"Id"}},
				{ConstraintName: "FK_ZBottom_ALeft", Columns: []string{"LeftId"}, ReferencedTable: "ALeft", ReferencedColumns: []string{"Id"}},
			},
		},
		// Self-referential FK must NOT inflate SCCSize > 1.
		"TreeNodes": {
			Name: "TreeNodes",
			ForeignKeys: []store.ForeignKey{
				{ConstraintName: "FK_Tree_Parent", Columns: []string{"ParentNodeId"}, ReferencedTable: "TreeNodes", ReferencedColumns: []string{"NodeId"}},
			},
		},
	}

	g := BuildDependencyGraph(catalog)

	if _, ok := g.Tables["ZUntracked"]; ok {
		t.Fatal("untracked table should not be added to DependencyGraph.Tables")
	}
	wantDepths := map[string]int{
		"AParents":       0,
		"ZChildren":      1,
		"AGrandChildren": 2,
		"ZRoot":          0,
		"ALeft":          1,
		"ZBottom":        2, // longest path ZRoot -> ALeft -> ZBottom
		"TreeNodes":      0,
	}
	for tbl, want := range wantDepths {
		if got := g.Depth[tbl]; got != want {
			t.Errorf("Depth[%s] = %d, want %d", tbl, got, want)
		}
		if got := g.SCCSize[tbl]; got != 1 {
			t.Errorf("SCCSize[%s] = %d, want 1", tbl, got)
		}
	}
	if len(g.SelfFKs["TreeNodes"]) != 1 {
		t.Fatalf("SelfFKs[TreeNodes] = %+v, want 1 entry", g.SelfFKs["TreeNodes"])
	}
}

func TestBuildDependencyGraph_MutualFKCycleSCC(t *testing.T) {
	catalog := map[string]store.Table{
		"Root": {Name: "Root"},
		"CycleA": {
			Name: "CycleA",
			ForeignKeys: []store.ForeignKey{
				{ConstraintName: "FK_A_Root", Columns: []string{"RootId"}, ReferencedTable: "Root", ReferencedColumns: []string{"Id"}},
				{ConstraintName: "FK_A_B", Columns: []string{"BId"}, ReferencedTable: "CycleB", ReferencedColumns: []string{"Id"}},
			},
		},
		"CycleB": {
			Name: "CycleB",
			ForeignKeys: []store.ForeignKey{
				{ConstraintName: "FK_B_A", Columns: []string{"AId"}, ReferencedTable: "CycleA", ReferencedColumns: []string{"Id"}},
			},
		},
		"Tail": {
			Name: "Tail",
			ForeignKeys: []store.ForeignKey{
				{ConstraintName: "FK_Tail_B", Columns: []string{"BId"}, ReferencedTable: "CycleB", ReferencedColumns: []string{"Id"}},
			},
		},
	}

	g := BuildDependencyGraph(catalog)
	if g.SCCIndex["CycleA"] != g.SCCIndex["CycleB"] {
		t.Fatalf("CycleA and CycleB should share an SCC: %v vs %v", g.SCCIndex["CycleA"], g.SCCIndex["CycleB"])
	}
	if g.SCCSize["CycleA"] != 2 || g.SCCSize["CycleB"] != 2 {
		t.Fatalf("expected SCCSize=2 for cycle tables, got %d / %d", g.SCCSize["CycleA"], g.SCCSize["CycleB"])
	}
	if !(g.Depth["Root"] < g.Depth["CycleA"] && g.Depth["CycleA"] == g.Depth["CycleB"] && g.Depth["CycleB"] < g.Depth["Tail"]) {
		t.Fatalf("unexpected depths for cycle graph: %v", g.Depth)
	}
}

func TestPlanTopologicalBatches_ThreePhasesAndSCCAtomicity(t *testing.T) {
	catalog := map[string]store.Table{
		"Root": {Name: "Root"},
		"CycleA": {
			Name: "CycleA",
			ForeignKeys: []store.ForeignKey{
				{ConstraintName: "FK_A_Root", Columns: []string{"R"}, ReferencedTable: "Root", ReferencedColumns: []string{"Id"}},
				{ConstraintName: "FK_A_B", Columns: []string{"B"}, ReferencedTable: "CycleB", ReferencedColumns: []string{"Id"}},
			},
		},
		"CycleB": {
			Name: "CycleB",
			ForeignKeys: []store.ForeignKey{
				{ConstraintName: "FK_B_A", Columns: []string{"A"}, ReferencedTable: "CycleA", ReferencedColumns: []string{"Id"}},
			},
		},
		"ZChild": {
			Name:        "ZChild",
			ParentTable: "Root",
		},
	}
	g := BuildDependencyGraph(catalog)

	items := []TopoItem{
		{Index: 0, TableName: "Root", RowKey: `["r-del"]`, Action: PlanDelete},
		{Index: 1, TableName: "ZChild", RowKey: `["r-del","c1"]`, Action: PlanDelete},
		{Index: 2, TableName: "ZChild", RowKey: `["r-ins","c1"]`, Action: PlanReinsert},
		{Index: 3, TableName: "Root", RowKey: `["r-ins"]`, Action: PlanReinsert},
		{Index: 4, TableName: "Root", RowKey: `["r-upd"]`, Action: PlanRestore},
		{Index: 5, TableName: "CycleB", RowKey: `["b1"]`, Action: PlanDelete},
		{Index: 6, TableName: "CycleA", RowKey: `["a1"]`, Action: PlanDelete},
		{Index: 7, TableName: "CycleA", RowKey: `["a2"]`, Action: PlanDelete},
	}

	// Even with batchSize=1, the 3-row CycleA/CycleB SCC stays together in a single batch,
	// phases never mix, REINSERT is Root -> ZChild, and DELETE is depth-DESC before Root.
	batches := PlanTopologicalBatches(g, items, 1)

	var got [][]string
	var lastPhase UndoPhase
	for _, b := range batches {
		var p UndoPhase
		var labels []string
		for i, it := range b {
			ip := PhaseForAction(it.Action)
			if i == 0 {
				p = ip
			} else if ip != p {
				t.Fatalf("batch mixes phases: %+v", b)
			}
			labels = append(labels, it.TableName+":"+it.RowKey+":"+string(it.Action))
		}
		if p < lastPhase {
			t.Fatalf("phases out of order: %v after %v in %+v", p, lastPhase, batches)
		}
		lastPhase = p
		got = append(got, labels)
	}

	want := [][]string{
		{`Root:["r-ins"]:REINSERT`},
		{`ZChild:["r-ins","c1"]:REINSERT`},
		{`Root:["r-upd"]:RESTORE`},
		{`CycleA:["a1"]:DELETE`, `CycleA:["a2"]:DELETE`, `CycleB:["b1"]:DELETE`},
		{`ZChild:["r-del","c1"]:DELETE`},
		{`Root:["r-del"]:DELETE`},
	}
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("batches =\n  %v\nwant\n  %v", got, want)
	}

	// Verify phase boundary is preserved even when batchSize is large.
	largeBatches := PlanTopologicalBatches(g, items, 100)
	if len(largeBatches) != 3 {
		t.Fatalf("expected 3 phase-separated batches with batchSize=100, got %d: %+v", len(largeBatches), largeBatches)
	}
}

func TestOrderPlannedEntries_SelfFKRowLevelAndCycles(t *testing.T) {
	catalog := map[string]store.Table{
		"TreeNodes": {
			Name: "TreeNodes",
			ForeignKeys: []store.ForeignKey{
				{ConstraintName: "FK_Tree_Parent", Columns: []string{"ParentNodeId"}, ReferencedTable: "TreeNodes", ReferencedColumns: []string{"NodeId"}},
			},
		},
	}
	g := BuildDependencyGraph(catalog)

	// Reinsert with reversed lexical IDs (z-root -> m-mid -> a-leaf): ancestor MUST come first.
	reinsertItems := []TopoItem{
		{TableName: "TreeNodes", RowKey: `["a-leaf"]`, Action: PlanReinsert, Snapshot: snap(map[string]any{"NodeId": "a-leaf", "ParentNodeId": "m-mid"})},
		{TableName: "TreeNodes", RowKey: `["m-mid"]`, Action: PlanReinsert, Snapshot: snap(map[string]any{"NodeId": "m-mid", "ParentNodeId": "z-root"})},
		{TableName: "TreeNodes", RowKey: `["z-root"]`, Action: PlanReinsert, Snapshot: snap(map[string]any{"NodeId": "z-root", "ParentNodeId": nil})},
	}
	gotReins := OrderPlannedEntries(g, reinsertItems)
	wantReins := []string{`["z-root"]`, `["m-mid"]`, `["a-leaf"]`}
	if keys := topoRowKeys(gotReins); !reflect.DeepEqual(keys, wantReins) {
		t.Fatalf("self-FK REINSERT order = %v, want %v", keys, wantReins)
	}

	// Delete with ascending lexical IDs (a-root -> m-mid -> z-leaf): descendant MUST come first.
	deleteItems := []TopoItem{
		{TableName: "TreeNodes", RowKey: `["a-root"]`, Action: PlanDelete, Snapshot: snap(map[string]any{"NodeId": "a-root", "ParentNodeId": nil})},
		{TableName: "TreeNodes", RowKey: `["m-mid"]`, Action: PlanDelete, Snapshot: snap(map[string]any{"NodeId": "m-mid", "ParentNodeId": "a-root"})},
		{TableName: "TreeNodes", RowKey: `["z-leaf"]`, Action: PlanDelete, Snapshot: snap(map[string]any{"NodeId": "z-leaf", "ParentNodeId": "m-mid"})},
	}
	gotDel := OrderPlannedEntries(g, deleteItems)
	wantDel := []string{`["z-leaf"]`, `["m-mid"]`, `["a-root"]`}
	if keys := topoRowKeys(gotDel); !reflect.DeepEqual(keys, wantDel) {
		t.Fatalf("self-FK DELETE order = %v, want %v", keys, wantDel)
	}

	// Row-level 2-node cycle does not hang and preserves deterministic order.
	cycleItems := []TopoItem{
		{TableName: "TreeNodes", RowKey: `["n2"]`, Action: PlanDelete, Snapshot: snap(map[string]any{"NodeId": "n2", "ParentNodeId": "n1"})},
		{TableName: "TreeNodes", RowKey: `["n1"]`, Action: PlanDelete, Snapshot: snap(map[string]any{"NodeId": "n1", "ParentNodeId": "n2"})},
	}
	gotCycle := OrderPlannedEntries(g, cycleItems)
	wantCycle := []string{`["n1"]`, `["n2"]`}
	if keys := topoRowKeys(gotCycle); !reflect.DeepEqual(keys, wantCycle) {
		t.Fatalf("self-FK cycle order = %v, want %v", keys, wantCycle)
	}

	// Empty inputs and nil graph safety.
	if got := OrderPlannedEntries(nil, nil); got != nil {
		t.Fatalf("OrderPlannedEntries(nil, nil) = %v, want nil", got)
	}
	if got := PlanTopologicalBatches(nil, nil, 10); got != nil {
		t.Fatalf("PlanTopologicalBatches(nil, nil) = %v, want nil", got)
	}
}

func topoRowKeys(items []TopoItem) []string {
	out := make([]string, len(items))
	for i, it := range items {
		out[i] = it.RowKey
	}
	return out
}
