package resolve

import (
	"fmt"
	"sort"
	"strings"

	"cloud.google.com/go/spanner"
	"google.golang.org/protobuf/types/known/structpb"

	"github.com/KiarashAhmadi/spanner-swarm-retcon/controlplane/internal/store"
)

// DefaultMaxSCCBatchSize is the maximum combined row count for which a
// multi-table FK cycle (SCC size > 1) is kept together inside a single batch.
const DefaultMaxSCCBatchSize = 1000

// UndoPhase classifies a planned row operation into the three execution phases:
//   - PhaseReinsert (1): REINSERT — top-down (depth ASC, parent before child).
//   - PhaseUpdate   (2): RESTORE, MERGE, NOOP, REVIEW — middle.
//   - PhaseDelete   (3): DELETE — bottom-up (depth DESC, child before parent).
type UndoPhase int

const (
	PhaseReinsert UndoPhase = 1
	PhaseUpdate   UndoPhase = 2
	PhaseDelete   UndoPhase = 3
)

// PhaseForAction maps a PlanAction to its UndoPhase.
func PhaseForAction(action PlanAction) UndoPhase {
	switch action {
	case PlanReinsert:
		return PhaseReinsert
	case PlanDelete:
		return PhaseDelete
	default:
		return PhaseUpdate
	}
}

// DependencyGraph encodes the parent -> child referential topology across
// catalog tables (interleaving and foreign keys), together with Tarjan SCCs
// and topological depths such that Depth[Parent] < Depth[Child] for every
// inter-SCC edge Parent -> Child.
type DependencyGraph struct {
	Tables   map[string]store.Table
	Children map[string][]string           // sorted unique non-self child tables (Parent -> Child)
	Parents  map[string][]string           // sorted unique non-self parent tables (Child -> Parent)
	SelfFKs  map[string][]store.ForeignKey // self-referential FKs keyed by table name
	SCCs     [][]string                    // deterministic SCCs (each sorted), ordered (Depth ASC, first table ASC)
	SCCIndex map[string]int                // table -> index in SCCs
	SCCSize  map[string]int                // table -> len(SCCs[SCCIndex[table]])
	Depth    map[string]int                // table -> longest-path depth in SCC DAG (roots have depth 0)
}

// BuildDependencyGraph constructs a deterministic DependencyGraph from catalog
// using Tarjan's strongly connected components algorithm.
func BuildDependencyGraph(catalog map[string]store.Table) *DependencyGraph {
	g := &DependencyGraph{
		Tables:   make(map[string]store.Table, len(catalog)),
		Children: make(map[string][]string, len(catalog)),
		Parents:  make(map[string][]string, len(catalog)),
		SelfFKs:  make(map[string][]store.ForeignKey),
		SCCIndex: make(map[string]int, len(catalog)),
		SCCSize:  make(map[string]int, len(catalog)),
		Depth:    make(map[string]int, len(catalog)),
	}
	if len(catalog) == 0 {
		return g
	}

	nodes := make([]string, 0, len(catalog))
	for name, tbl := range catalog {
		g.Tables[name] = tbl
		nodes = append(nodes, name)
	}
	sort.Strings(nodes)

	childSets := make(map[string]map[string]bool, len(nodes))
	parentSets := make(map[string]map[string]bool, len(nodes))
	addEdge := func(parent, child string) {
		if parent == "" || child == "" || parent == child {
			return
		}
		if _, ok := g.Tables[parent]; !ok {
			return
		}
		if _, ok := g.Tables[child]; !ok {
			return
		}
		if childSets[parent] == nil {
			childSets[parent] = make(map[string]bool)
		}
		if !childSets[parent][child] {
			childSets[parent][child] = true
			if parentSets[child] == nil {
				parentSets[child] = make(map[string]bool)
			}
			parentSets[child][parent] = true
		}
	}

	for _, name := range nodes {
		tbl := g.Tables[name]
		if tbl.ParentTable != "" {
			addEdge(tbl.ParentTable, name)
		}
		for _, fk := range tbl.ForeignKeys {
			if fk.ReferencedTable == name {
				g.SelfFKs[name] = append(g.SelfFKs[name], fk)
			} else if fk.ReferencedTable != "" {
				addEdge(fk.ReferencedTable, name)
			}
		}
		for _, ref := range tbl.ReferencingChildren {
			if ref.ChildTable != name {
				addEdge(name, ref.ChildTable)
			}
		}
	}

	for _, name := range nodes {
		if cs := childSets[name]; len(cs) > 0 {
			list := make([]string, 0, len(cs))
			for c := range cs {
				list = append(list, c)
			}
			sort.Strings(list)
			g.Children[name] = list
		}
		if ps := parentSets[name]; len(ps) > 0 {
			list := make([]string, 0, len(ps))
			for p := range ps {
				list = append(list, p)
			}
			sort.Strings(list)
			g.Parents[name] = list
		}
	}

	// Tarjan's SCC over Parent -> Child edges.
	nextIdx := 0
	disc := make(map[string]int, len(nodes))
	low := make(map[string]int, len(nodes))
	onStack := make(map[string]bool, len(nodes))
	var stack []string
	var rawSCCs [][]string

	var strongConnect func(v string)
	strongConnect = func(v string) {
		disc[v] = nextIdx
		low[v] = nextIdx
		nextIdx++
		stack = append(stack, v)
		onStack[v] = true

		for _, w := range g.Children[v] {
			if _, visited := disc[w]; !visited {
				strongConnect(w)
				if low[w] < low[v] {
					low[v] = low[w]
				}
			} else if onStack[w] {
				if disc[w] < low[v] {
					low[v] = disc[w]
				}
			}
		}

		if low[v] == disc[v] {
			var comp []string
			for {
				w := stack[len(stack)-1]
				stack = stack[:len(stack)-1]
				onStack[w] = false
				comp = append(comp, w)
				if w == v {
					break
				}
			}
			sort.Strings(comp)
			rawSCCs = append(rawSCCs, comp)
		}
	}

	for _, name := range nodes {
		if _, visited := disc[name]; !visited {
			strongConnect(name)
		}
	}

	// Reverse Tarjan output so parent SCCs appear before child SCCs.
	for i, j := 0, len(rawSCCs)-1; i < j; i, j = i+1, j-1 {
		rawSCCs[i], rawSCCs[j] = rawSCCs[j], rawSCCs[i]
	}

	rawIdx := make(map[string]int, len(nodes))
	for i, comp := range rawSCCs {
		for _, t := range comp {
			rawIdx[t] = i
		}
	}

	rawDepth := make([]int, len(rawSCCs))
	for i, comp := range rawSCCs {
		d := 0
		for _, t := range comp {
			for _, p := range g.Parents[t] {
				pi := rawIdx[p]
				if pi != i && rawDepth[pi]+1 > d {
					d = rawDepth[pi] + 1
				}
			}
		}
		rawDepth[i] = d
	}

	// Canonicalize SCC ordering by (depth ASC, first table name ASC) for determinism.
	type sccWithDepth struct {
		comp  []string
		depth int
	}
	ordered := make([]sccWithDepth, len(rawSCCs))
	for i, comp := range rawSCCs {
		ordered[i] = sccWithDepth{comp: comp, depth: rawDepth[i]}
	}
	sort.Slice(ordered, func(i, j int) bool {
		if ordered[i].depth != ordered[j].depth {
			return ordered[i].depth < ordered[j].depth
		}
		return ordered[i].comp[0] < ordered[j].comp[0]
	})

	g.SCCs = make([][]string, len(ordered))
	for i, s := range ordered {
		g.SCCs[i] = s.comp
		for _, t := range s.comp {
			g.SCCIndex[t] = i
			g.SCCSize[t] = len(s.comp)
			g.Depth[t] = s.depth
		}
	}

	return g
}

// TopoItem describes a single row scheduled by PlanTopologicalBatches or
// OrderPlannedEntries.
type TopoItem struct {
	Index        int        // caller-assigned index into its original slice
	TableName    string     // canonical table name
	RowKey       string     // canonical Retcon RowKey
	Action       PlanAction // planned undo action
	IsolateBatch bool       // when true, run this item in its own single-row batch (REVERSE/RECONCILE)
	// Snapshot supplies column values for self-referential FK ordering:
	// the base snapshot (pre-delete) for REINSERT, or the current live snapshot
	// for DELETE.
	Snapshot *RowSnapshot
}

// OrderPlannedEntries returns items ordered for safe intra-transaction execution:
//   - Phase 1 (REINSERT): top-down (depth ASC; ancestor before descendant for self-FKs).
//   - Phase 2 (RESTORE/MERGE/NOOP/REVIEW): deterministic (depth ASC, table ASC, row key ASC).
//   - Phase 3 (DELETE): bottom-up (depth DESC; descendant before ancestor for self-FKs).
func OrderPlannedEntries(graph *DependencyGraph, items []TopoItem) []TopoItem {
	if len(items) == 0 {
		return nil
	}
	byPhase := partitionByPhase(items)
	out := make([]TopoItem, 0, len(items))
	for _, phase := range []UndoPhase{PhaseReinsert, PhaseUpdate, PhaseDelete} {
		for _, grp := range orderPhaseGroups(graph, phase, byPhase[phase]) {
			out = append(out, grp.items...)
		}
	}
	return out
}

// PlanTopologicalBatches groups items into ordered batches respecting:
//   - strict phase boundaries (Phase 1 REINSERT, then Phase 2 UPDATE/MERGE/NOOP/REVIEW, then Phase 3 DELETE),
//   - topological ordering (depth ASC for REINSERT, depth DESC for DELETE),
//   - row-level self-FK ordering (ancestor before descendant for REINSERT, descendant before ancestor for DELETE),
//   - atomic multi-table SCCs (SCC size > 1 kept in a single batch whenever its row count <= DefaultMaxSCCBatchSize).
func PlanTopologicalBatches(graph *DependencyGraph, items []TopoItem, batchSize int) [][]TopoItem {
	if len(items) == 0 {
		return nil
	}
	if batchSize <= 0 {
		batchSize = DefaultBatchSize
	}

	byPhase := partitionByPhase(items)
	var batches [][]TopoItem

	for _, phase := range []UndoPhase{PhaseReinsert, PhaseUpdate, PhaseDelete} {
		groups := orderPhaseGroups(graph, phase, byPhase[phase])
		if len(groups) == 0 {
			continue
		}

		var cur []TopoItem
		flush := func() {
			if len(cur) > 0 {
				batches = append(batches, cur)
				cur = nil
			}
		}

		for _, grp := range groups {
			if grp.sccSize > 1 && len(grp.items) <= DefaultMaxSCCBatchSize {
				// Keep the entire multi-table SCC together as one atomic unit.
				if len(cur) > 0 && len(cur)+len(grp.items) > batchSize {
					flush()
				}
				cur = append(cur, grp.items...)
				if len(cur) >= batchSize {
					flush()
				}
				continue
			}

			for _, it := range grp.items {
				if it.IsolateBatch || it.Action == PlanReverse || it.Action == PlanReconcile {
					flush()
					batches = append(batches, []TopoItem{it})
					continue
				}
				if len(cur) >= batchSize {
					flush()
				}
				cur = append(cur, it)
			}
		}
		flush()
	}

	return batches
}

func partitionByPhase(items []TopoItem) map[UndoPhase][]TopoItem {
	byPhase := make(map[UndoPhase][]TopoItem, 3)
	for _, it := range items {
		p := PhaseForAction(it.Action)
		byPhase[p] = append(byPhase[p], it)
	}
	return byPhase
}

type orderedSCCGroup struct {
	key     string // deterministic tie-breaker (first table name in SCC)
	depth   int
	sccSize int
	items   []TopoItem
}

func orderPhaseGroups(graph *DependencyGraph, phase UndoPhase, items []TopoItem) []orderedSCCGroup {
	if len(items) == 0 {
		return nil
	}

	type groupKey struct {
		known  bool
		sccIdx int
		table  string
	}
	grouped := make(map[groupKey]*orderedSCCGroup)
	for _, it := range items {
		var (
			gk      groupKey
			depth   int
			sccSize = 1
			sortKey = it.TableName
		)
		if graph != nil {
			if idx, ok := graph.SCCIndex[it.TableName]; ok {
				gk = groupKey{known: true, sccIdx: idx}
				depth = graph.Depth[it.TableName]
				sccSize = graph.SCCSize[it.TableName]
				sortKey = graph.SCCs[idx][0]
			} else {
				gk = groupKey{known: false, table: it.TableName}
			}
		} else {
			gk = groupKey{known: false, table: it.TableName}
		}
		grp, ok := grouped[gk]
		if !ok {
			grp = &orderedSCCGroup{
				key:     sortKey,
				depth:   depth,
				sccSize: sccSize,
			}
			grouped[gk] = grp
		}
		grp.items = append(grp.items, it)
	}

	groups := make([]orderedSCCGroup, 0, len(grouped))
	for _, grp := range grouped {
		grp.items = orderItemsWithinSCC(graph, phase, grp.items)
		groups = append(groups, *grp)
	}

	sort.Slice(groups, func(i, j int) bool {
		if groups[i].depth != groups[j].depth {
			if phase == PhaseDelete {
				return groups[i].depth > groups[j].depth
			}
			return groups[i].depth < groups[j].depth
		}
		return groups[i].key < groups[j].key
	})

	return groups
}

func orderItemsWithinSCC(graph *DependencyGraph, phase UndoPhase, items []TopoItem) []TopoItem {
	byTable := make(map[string][]TopoItem)
	var tables []string
	for _, it := range items {
		if _, ok := byTable[it.TableName]; !ok {
			tables = append(tables, it.TableName)
		}
		byTable[it.TableName] = append(byTable[it.TableName], it)
	}
	sort.Strings(tables)

	out := make([]TopoItem, 0, len(items))
	for _, t := range tables {
		rows := byTable[t]
		var selfFKs []store.ForeignKey
		if graph != nil {
			selfFKs = graph.SelfFKs[t]
		}
		if len(selfFKs) > 0 && len(rows) > 1 && (phase == PhaseReinsert || phase == PhaseDelete) {
			rows = orderSelfFKRows(selfFKs, rows, phase == PhaseDelete)
		} else {
			sort.Slice(rows, func(i, j int) bool {
				if rows[i].RowKey != rows[j].RowKey {
					return rows[i].RowKey < rows[j].RowKey
				}
				return rows[i].Index < rows[j].Index
			})
		}
		out = append(out, rows...)
	}
	return out
}

func orderSelfFKRows(selfFKs []store.ForeignKey, rows []TopoItem, childFirst bool) []TopoItem {
	n := len(rows)
	sorted := append([]TopoItem(nil), rows...)
	sort.Slice(sorted, func(i, j int) bool {
		if sorted[i].RowKey != sorted[j].RowKey {
			return sorted[i].RowKey < sorted[j].RowKey
		}
		return sorted[i].Index < sorted[j].Index
	})

	adj := make([]map[int]bool, n)
	inDeg := make([]int, n)
	addEdge := func(u, v int) {
		if u == v {
			return
		}
		if adj[u] == nil {
			adj[u] = make(map[int]bool)
		}
		if !adj[u][v] {
			adj[u][v] = true
			inDeg[v]++
		}
	}

	for _, fk := range selfFKs {
		if len(fk.Columns) == 0 || len(fk.Columns) != len(fk.ReferencedColumns) {
			continue
		}
		byTarget := make(map[string][]int, n)
		for i, r := range sorted {
			if tk, ok := snapshotTupleKey(r.Snapshot, fk.ReferencedColumns); ok {
				byTarget[tk] = append(byTarget[tk], i)
			}
		}
		for childIdx, r := range sorted {
			fkKey, ok := snapshotTupleKey(r.Snapshot, fk.Columns)
			if !ok {
				continue
			}
			for _, parentIdx := range byTarget[fkKey] {
				if childFirst {
					addEdge(childIdx, parentIdx)
				} else {
					addEdge(parentIdx, childIdx)
				}
			}
		}
	}

	// Kahn's algorithm with deterministic lowest-index (sorted by RowKey) tie-breaking.
	ready := make([]int, 0, n)
	for i := 0; i < n; i++ {
		if inDeg[i] == 0 {
			ready = append(ready, i)
		}
	}

	out := make([]TopoItem, 0, n)
	visited := make([]bool, n)
	for len(ready) > 0 {
		u := ready[0]
		ready = ready[1:]
		visited[u] = true
		out = append(out, sorted[u])
		for v := range adj[u] {
			inDeg[v]--
			if inDeg[v] == 0 {
				pos := sort.SearchInts(ready, v)
				ready = append(ready, 0)
				copy(ready[pos+1:], ready[pos:])
				ready[pos] = v
			}
		}
	}

	// Append any remaining nodes (row-level FK cycle) in deterministic RowKey order.
	if len(out) < n {
		for i := 0; i < n; i++ {
			if !visited[i] {
				out = append(out, sorted[i])
			}
		}
	}
	return out
}

func snapshotTupleKey(snap *RowSnapshot, cols []string) (string, bool) {
	if snap == nil || len(cols) == 0 {
		return "", false
	}
	var b strings.Builder
	for _, col := range cols {
		cv, ok := snap.Columns[col]
		if !ok || isNullColumnValue(cv) {
			return "", false
		}
		fmt.Fprintf(&b, "%d:%s|", len(cv.Key), cv.Key)
	}
	return b.String(), true
}

func isNullColumnValue(cv ColumnValue) bool {
	if gcv, ok := cv.Raw.(spanner.GenericColumnValue); ok {
		if gcv.Value == nil {
			return true
		}
		_, isNull := gcv.Value.Kind.(*structpb.Value_NullValue)
		return isNull
	}
	return cv.Raw == nil && cv.Display == nil
}
