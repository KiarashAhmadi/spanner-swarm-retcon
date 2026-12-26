package dashboard

import (
	"context"
	"fmt"
	"sort"
	"sync"
	"time"

	"github.com/KiarashAhmadi/spanner-swarm-retcon/controlplane/internal/store"
)

const (
	lineageStepChunkSize = 500
	lineageRowChunkSize  = 200
)

type rowRef struct {
	Table  string
	RowKey string
}

type stepInputRecord struct {
	SourceStepID string
	StepID       string
	Kind         string
	Table        string
	RowKey       string
	SnapshotTs   time.Time
}

type rowWriteRecord struct {
	StepID   string
	Table    string
	RowKey   string
	Op       string
	CommitTs time.Time
}

type forwardRowCarryQuery struct {
	Ref        rowRef
	MinTs      time.Time
	HasUpper   bool
	UpperBound time.Time
}

type upstreamRowCarryQuery struct {
	Ref        rowRef
	MaxTs      time.Time
	HasLower   bool
	LowerBound time.Time
}

// lineageReader abstracts read-only lineage queries executed against a single
// strong ReadOnlyTransaction (or an in-memory stub in offline unit tests).
type lineageReader interface {
	GetSteps(ctx context.Context, stepIDs []string) (map[string]StepSummary, error)
	GetRestoredRows(ctx context.Context, incidentID string) (map[rowRef]time.Time, error)
	QueryOutgoingInputs(ctx context.Context, sourceStepIDs []string) ([]stepInputRecord, error)
	QueryIncomingInputs(ctx context.Context, stepIDs []string) ([]stepInputRecord, error)
	QueryRowWritesBySteps(ctx context.Context, stepIDs []string) ([]rowWriteRecord, error)
	QueryForwardRowCarry(ctx context.Context, queries []forwardRowCarryQuery) ([]stepInputRecord, error)
	QueryUpstreamRowCarry(ctx context.Context, queries []upstreamRowCarryQuery) ([]rowWriteRecord, error)
	QueryActiveQuarantinedRows(ctx context.Context, refs []rowRef) (map[rowRef]string, error)
	QueryHandoffsBySteps(ctx context.Context, stepIDs []string) ([]HandoffSummary, error)
	QueryActionsBySteps(ctx context.Context, stepIDs []string) ([]ActionSummary, error)
}

type lineageBuilder struct {
	opts       LineageOptions
	nodes      map[string]LineageNode
	edges      map[string]LineageEdge
	writes     map[writeKey]rowWriteRecord
	writesRead map[string]bool
	truncated  bool
}

type writeKey struct {
	StepID string
	Table  string
	RowKey string
}

func traverseLineage(ctx context.Context, reader lineageReader, rootStepID string, rawOpts LineageOptions) (*LineageGraph, error) {
	if rootStepID == "" {
		return nil, fmt.Errorf("%w: step_id is required", ErrInvalidInput)
	}
	opts, err := NormalizeLineageOptions(rawOpts)
	if err != nil {
		return nil, err
	}

	rootMap, err := reader.GetSteps(ctx, []string{rootStepID})
	if err != nil {
		return nil, fmt.Errorf("dashboard lineage: get root step %q: %w", rootStepID, err)
	}
	rootStep, ok := rootMap[rootStepID]
	if !ok {
		return nil, fmt.Errorf("%w: %s", ErrStepNotFound, rootStepID)
	}

	b := &lineageBuilder{
		opts: opts,
		nodes: map[string]LineageNode{
			rootStep.StepID: nodeFromStep(rootStep, 0, RelationRoot),
		},
		edges:      make(map[string]LineageEdge),
		writes:     make(map[writeKey]rowWriteRecord),
		writesRead: make(map[string]bool),
	}

	var restoredRows map[rowRef]time.Time
	if (opts.Direction == DirectionForward || opts.Direction == DirectionBoth) && rootStep.IncidentID != "" {
		restoredRows, err = reader.GetRestoredRows(ctx, rootStep.IncidentID)
		if err != nil {
			return nil, fmt.Errorf("dashboard lineage: get restored rows for incident %q: %w", rootStep.IncidentID, err)
		}
	}

	if opts.Direction == DirectionForward || opts.Direction == DirectionBoth {
		if err := b.walkForward(ctx, reader, rootStep.StepID, restoredRows); err != nil {
			return nil, err
		}
	}

	if opts.Direction == DirectionUpstream || opts.Direction == DirectionBoth {
		if err := b.walkUpstream(ctx, reader, rootStep.StepID); err != nil {
			return nil, err
		}
	}

	return b.finalize(ctx, reader, rootStep.StepID)
}

func (b *lineageBuilder) walkForward(
	ctx context.Context,
	reader lineageReader,
	rootID string,
	restoredRows map[rowRef]time.Time,
) error {
	frontier := []string{rootID}
	forwardWritesByRow := make(map[rowRef][]rowWriteRecord)
	forwardWriteSeen := make(map[writeKey]bool)
	queriedRowMinTs := make(map[rowRef]time.Time)

	for depth := 0; len(frontier) > 0 && depth <= b.opts.MaxDepth; depth++ {
		if err := ctx.Err(); err != nil {
			return err
		}

		// Query direct outgoing StepInputs and RowWrites for this frontier concurrently.
		var (
			wg        sync.WaitGroup
			mu        sync.Mutex
			firstErr  error
			outInputs []stepInputRecord
			rowWrites []rowWriteRecord
		)
		setErr := func(e error) {
			if e == nil {
				return
			}
			mu.Lock()
			if firstErr == nil {
				firstErr = e
			}
			mu.Unlock()
		}

		wg.Add(2)
		go func() {
			defer wg.Done()
			res, e := reader.QueryOutgoingInputs(ctx, frontier)
			if e != nil {
				setErr(fmt.Errorf("dashboard lineage: query outgoing inputs: %w", e))
				return
			}
			mu.Lock()
			outInputs = res
			mu.Unlock()
		}()
		go func() {
			defer wg.Done()
			res, e := reader.QueryRowWritesBySteps(ctx, frontier)
			if e != nil {
				setErr(fmt.Errorf("dashboard lineage: query row writes: %w", e))
				return
			}
			mu.Lock()
			rowWrites = res
			mu.Unlock()
		}()
		wg.Wait()
		if firstErr != nil {
			return firstErr
		}

		for _, id := range frontier {
			b.writesRead[id] = true
		}

		waveMinTs := make(map[rowRef]time.Time)
		for _, w := range rowWrites {
			wk := writeKey{StepID: w.StepID, Table: w.Table, RowKey: w.RowKey}
			b.writes[wk] = w
			ref := rowRef{Table: w.Table, RowKey: w.RowKey}
			if !forwardWriteSeen[wk] {
				forwardWriteSeen[wk] = true
				forwardWritesByRow[ref] = append(forwardWritesByRow[ref], w)
			}
			if cur, ok := waveMinTs[ref]; !ok || w.CommitTs.Before(cur) {
				waveMinTs[ref] = w.CommitTs
			}
		}

		// Build batched row-carry queries for any newly discovered row or earlier CommitTs.
		var rcQueries []forwardRowCarryQuery
		for ref, minTs := range waveMinTs {
			prevMin, already := queriedRowMinTs[ref]
			if already && !minTs.Before(prevMin) {
				continue
			}
			q := forwardRowCarryQuery{Ref: ref, MinTs: minTs}
			if restoredTs, hasRestored := restoredRows[ref]; hasRestored {
				if !minTs.Before(restoredTs) {
					queriedRowMinTs[ref] = minTs
					continue
				}
				q.HasUpper = true
				q.UpperBound = restoredTs
			}
			if already && (!q.HasUpper || prevMin.Before(q.UpperBound)) {
				q.HasUpper = true
				q.UpperBound = prevMin
			}
			queriedRowMinTs[ref] = minTs
			rcQueries = append(rcQueries, q)
		}
		sort.Slice(rcQueries, func(i, j int) bool {
			if rcQueries[i].Ref.Table != rcQueries[j].Ref.Table {
				return rcQueries[i].Ref.Table < rcQueries[j].Ref.Table
			}
			return rcQueries[i].Ref.RowKey < rcQueries[j].Ref.RowKey
		})

		var rcInputs []stepInputRecord
		if len(rcQueries) > 0 {
			for _, chunk := range chunkForwardRowCarry(rcQueries, lineageRowChunkSize) {
				got, err := reader.QueryForwardRowCarry(ctx, chunk)
				if err != nil {
					return fmt.Errorf("dashboard lineage: query forward row carry: %w", err)
				}
				rcInputs = append(rcInputs, got...)
			}
		}

		// Collect candidate edges and unseen downstream step IDs (direct before ROW_CARRY).
		directSet := make(map[string]bool)
		carrySet := make(map[string]bool)
		var candidateEdges []LineageEdge

		for _, in := range outInputs {
			if in.StepID == "" || in.StepID == store.UntrackedSourceStepID {
				continue
			}
			candidateEdges = append(candidateEdges, edgeFromInput(in))
			if _, seen := b.nodes[in.StepID]; !seen {
				directSet[in.StepID] = true
			}
		}

		for _, in := range rcInputs {
			if in.StepID == "" || in.StepID == store.UntrackedSourceStepID {
				continue
			}
			ref := rowRef{Table: in.Table, RowKey: in.RowKey}
			restoredTs, hasRestored := restoredRows[ref]
			if hasRestored && !in.SnapshotTs.Before(restoredTs) {
				continue
			}
			writer, ok := latestWriteAtOrBefore(forwardWritesByRow[ref], in.SnapshotTs, hasRestored, restoredTs, in.StepID)
			if !ok {
				continue
			}
			// If the reader's direct SourceStepId is already this writer, a direct READ edge covers it.
			if in.SourceStepID == writer.StepID {
				continue
			}
			candidateEdges = append(candidateEdges, makeEdge(
				writer.StepID, in.StepID, EdgeKindRowCarry, in.Table, in.RowKey, "", in.SnapshotTs,
			))
			if _, seen := b.nodes[in.StepID]; !seen && !directSet[in.StepID] {
				carrySet[in.StepID] = true
			}
		}

		nextFrontier, err := b.admitCandidates(ctx, reader, depth, depth+1, RelationDownstream, directSet, carrySet)
		if err != nil {
			return err
		}

		for _, e := range candidateEdges {
			if _, okS := b.nodes[e.Source]; okS {
				if _, okT := b.nodes[e.Target]; okT {
					b.edges[e.ID] = e
				}
			}
		}

		frontier = nextFrontier
	}

	return nil
}

func (b *lineageBuilder) walkUpstream(
	ctx context.Context,
	reader lineageReader,
	rootID string,
) error {
	frontier := []string{rootID}
	cachedWritesByRow := make(map[rowRef][]rowWriteRecord)
	cachedWriteSeen := make(map[writeKey]bool)
	queriedRowMaxTs := make(map[rowRef]time.Time)

	for depth := 0; len(frontier) > 0 && depth <= b.opts.MaxDepth; depth++ {
		if err := ctx.Err(); err != nil {
			return err
		}

		inInputs, err := reader.QueryIncomingInputs(ctx, frontier)
		if err != nil {
			return fmt.Errorf("dashboard lineage: query incoming inputs: %w", err)
		}

		waveMaxTs := make(map[rowRef]time.Time)
		var readInputs []stepInputRecord
		for _, in := range inInputs {
			if in.Kind == store.InputKindRead && in.Table != "" && in.RowKey != "" {
				readInputs = append(readInputs, in)
				ref := rowRef{Table: in.Table, RowKey: in.RowKey}
				if cur, ok := waveMaxTs[ref]; !ok || in.SnapshotTs.After(cur) {
					waveMaxTs[ref] = in.SnapshotTs
				}
			}
		}

		var urcQueries []upstreamRowCarryQuery
		for ref, maxTs := range waveMaxTs {
			prevMax, already := queriedRowMaxTs[ref]
			if already && !maxTs.After(prevMax) {
				continue
			}
			q := upstreamRowCarryQuery{Ref: ref, MaxTs: maxTs}
			if already {
				q.HasLower = true
				q.LowerBound = prevMax
			}
			queriedRowMaxTs[ref] = maxTs
			urcQueries = append(urcQueries, q)
		}
		sort.Slice(urcQueries, func(i, j int) bool {
			if urcQueries[i].Ref.Table != urcQueries[j].Ref.Table {
				return urcQueries[i].Ref.Table < urcQueries[j].Ref.Table
			}
			return urcQueries[i].Ref.RowKey < urcQueries[j].Ref.RowKey
		})

		if len(urcQueries) > 0 {
			for _, chunk := range chunkUpstreamRowCarry(urcQueries, lineageRowChunkSize) {
				got, err := reader.QueryUpstreamRowCarry(ctx, chunk)
				if err != nil {
					return fmt.Errorf("dashboard lineage: query upstream row carry: %w", err)
				}
				for _, w := range got {
					wk := writeKey{StepID: w.StepID, Table: w.Table, RowKey: w.RowKey}
					if !cachedWriteSeen[wk] {
						cachedWriteSeen[wk] = true
						ref := rowRef{Table: w.Table, RowKey: w.RowKey}
						cachedWritesByRow[ref] = append(cachedWritesByRow[ref], w)
					}
				}
			}
		}

		directSet := make(map[string]bool)
		carrySet := make(map[string]bool)
		var candidateEdges []LineageEdge

		for _, in := range inInputs {
			if in.SourceStepID == "" || in.SourceStepID == store.UntrackedSourceStepID {
				continue
			}
			candidateEdges = append(candidateEdges, edgeFromInput(in))
			if _, seen := b.nodes[in.SourceStepID]; !seen {
				directSet[in.SourceStepID] = true
			}
		}

		for _, in := range readInputs {
			ref := rowRef{Table: in.Table, RowKey: in.RowKey}
			for _, w := range cachedWritesByRow[ref] {
				if w.StepID == "" || w.StepID == store.UntrackedSourceStepID || w.StepID == in.StepID {
					continue
				}
				if w.CommitTs.After(in.SnapshotTs) {
					continue
				}
				if w.StepID == in.SourceStepID {
					continue
				}
				candidateEdges = append(candidateEdges, makeEdge(
					w.StepID, in.StepID, EdgeKindRowCarry, in.Table, in.RowKey, "", in.SnapshotTs,
				))
				if _, seen := b.nodes[w.StepID]; !seen && !directSet[w.StepID] {
					carrySet[w.StepID] = true
				}
			}
		}

		nextFrontier, err := b.admitCandidates(ctx, reader, depth, -(depth + 1), RelationUpstream, directSet, carrySet)
		if err != nil {
			return err
		}

		for _, e := range candidateEdges {
			if _, okS := b.nodes[e.Source]; okS {
				if _, okT := b.nodes[e.Target]; okT {
					b.edges[e.ID] = e
				}
			}
		}

		frontier = nextFrontier
	}

	return nil
}

func (b *lineageBuilder) admitCandidates(
	ctx context.Context,
	reader lineageReader,
	currentDepth int,
	nodeDepth int,
	relation string,
	directSet map[string]bool,
	carrySet map[string]bool,
) ([]string, error) {
	if len(directSet) == 0 && len(carrySet) == 0 {
		return nil, nil
	}
	if currentDepth >= b.opts.MaxDepth {
		b.truncated = true
		return nil, nil
	}

	ordered := make([]string, 0, len(directSet)+len(carrySet))
	direct := sortedKeys(directSet)
	carry := sortedKeys(carrySet)
	ordered = append(ordered, direct...)
	ordered = append(ordered, carry...)

	remaining := b.opts.MaxNodes - len(b.nodes)
	if remaining <= 0 {
		b.truncated = true
		return nil, nil
	}
	if len(ordered) > remaining {
		b.truncated = true
		ordered = ordered[:remaining]
	}

	fetched, err := reader.GetSteps(ctx, ordered)
	if err != nil {
		return nil, fmt.Errorf("dashboard lineage: fetch steps: %w", err)
	}

	nextFrontier := make([]string, 0, len(fetched))
	for _, id := range ordered {
		st, ok := fetched[id]
		if !ok {
			continue
		}
		b.nodes[id] = nodeFromStep(st, nodeDepth, relation)
		nextFrontier = append(nextFrontier, id)
	}
	return nextFrontier, nil
}

func (b *lineageBuilder) finalize(ctx context.Context, reader lineageReader, rootStepID string) (*LineageGraph, error) {
	allStepIDs := make([]string, 0, len(b.nodes))
	missingWriteSteps := make([]string, 0)
	for id := range b.nodes {
		allStepIDs = append(allStepIDs, id)
		if !b.writesRead[id] {
			missingWriteSteps = append(missingWriteSteps, id)
		}
	}
	sort.Strings(allStepIDs)
	sort.Strings(missingWriteSteps)

	var (
		wg          sync.WaitGroup
		mu          sync.Mutex
		firstErr    error
		extraWrites []rowWriteRecord
		handoffs    []HandoffSummary
		actions     []ActionSummary
	)
	setErr := func(e error) {
		if e == nil {
			return
		}
		mu.Lock()
		if firstErr == nil {
			firstErr = e
		}
		mu.Unlock()
	}

	if len(missingWriteSteps) > 0 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for _, chunk := range chunkStrings(missingWriteSteps, lineageStepChunkSize) {
				got, e := reader.QueryRowWritesBySteps(ctx, chunk)
				if e != nil {
					setErr(fmt.Errorf("dashboard lineage: query remaining row writes: %w", e))
					return
				}
				mu.Lock()
				extraWrites = append(extraWrites, got...)
				mu.Unlock()
			}
		}()
	}

	wg.Add(2)
	go func() {
		defer wg.Done()
		for _, chunk := range chunkStrings(allStepIDs, lineageStepChunkSize) {
			got, e := reader.QueryHandoffsBySteps(ctx, chunk)
			if e != nil {
				setErr(fmt.Errorf("dashboard lineage: query handoffs: %w", e))
				return
			}
			mu.Lock()
			handoffs = append(handoffs, got...)
			mu.Unlock()
		}
	}()
	go func() {
		defer wg.Done()
		for _, chunk := range chunkStrings(allStepIDs, lineageStepChunkSize) {
			got, e := reader.QueryActionsBySteps(ctx, chunk)
			if e != nil {
				setErr(fmt.Errorf("dashboard lineage: query actions: %w", e))
				return
			}
			mu.Lock()
			actions = append(actions, got...)
			mu.Unlock()
		}
	}()
	wg.Wait()
	if firstErr != nil {
		return nil, firstErr
	}

	for _, w := range extraWrites {
		b.writes[writeKey{StepID: w.StepID, Table: w.Table, RowKey: w.RowKey}] = w
	}

	refSet := make(map[rowRef]bool, len(b.writes))
	for _, w := range b.writes {
		refSet[rowRef{Table: w.Table, RowKey: w.RowKey}] = true
	}
	refs := make([]rowRef, 0, len(refSet))
	for ref := range refSet {
		refs = append(refs, ref)
	}
	sort.Slice(refs, func(i, j int) bool {
		if refs[i].Table != refs[j].Table {
			return refs[i].Table < refs[j].Table
		}
		return refs[i].RowKey < refs[j].RowKey
	})

	quarantinedByRef := make(map[rowRef]string)
	for _, chunk := range chunkRowRefs(refs, lineageRowChunkSize) {
		got, err := reader.QueryActiveQuarantinedRows(ctx, chunk)
		if err != nil {
			return nil, fmt.Errorf("dashboard lineage: query quarantined rows: %w", err)
		}
		for ref, incID := range got {
			if cur, ok := quarantinedByRef[ref]; !ok || incID < cur {
				quarantinedByRef[ref] = incID
			}
		}
	}

	nodes := make([]LineageNode, 0, len(b.nodes))
	for _, n := range b.nodes {
		nodes = append(nodes, n)
	}
	sort.Slice(nodes, func(i, j int) bool {
		if nodes[i].Depth != nodes[j].Depth {
			return nodes[i].Depth < nodes[j].Depth
		}
		if !nodes[i].CommitTs.Equal(nodes[j].CommitTs) {
			return nodes[i].CommitTs.Before(nodes[j].CommitTs)
		}
		return nodes[i].StepID < nodes[j].StepID
	})

	edges := make([]LineageEdge, 0, len(b.edges))
	for _, e := range b.edges {
		edges = append(edges, e)
	}
	sort.Slice(edges, func(i, j int) bool {
		return edges[i].ID < edges[j].ID
	})

	rows := make([]LineageRow, 0, len(b.writes))
	for _, w := range b.writes {
		incID, q := quarantinedByRef[rowRef{Table: w.Table, RowKey: w.RowKey}]
		rows = append(rows, LineageRow{
			Table:        w.Table,
			RowKey:       w.RowKey,
			WriterStepID: w.StepID,
			Op:           w.Op,
			CommitTs:     w.CommitTs.UTC(),
			Quarantined:  q,
			IncidentID:   incID,
		})
	}
	sort.Slice(rows, func(i, j int) bool {
		if !rows[i].CommitTs.Equal(rows[j].CommitTs) {
			return rows[i].CommitTs.Before(rows[j].CommitTs)
		}
		if rows[i].Table != rows[j].Table {
			return rows[i].Table < rows[j].Table
		}
		if rows[i].RowKey != rows[j].RowKey {
			return rows[i].RowKey < rows[j].RowKey
		}
		return rows[i].WriterStepID < rows[j].WriterStepID
	})

	if handoffs == nil {
		handoffs = []HandoffSummary{}
	}
	sort.Slice(handoffs, func(i, j int) bool {
		if !handoffs[i].CreatedAt.Equal(handoffs[j].CreatedAt) {
			return handoffs[i].CreatedAt.Before(handoffs[j].CreatedAt)
		}
		return handoffs[i].HandoffID < handoffs[j].HandoffID
	})

	if actions == nil {
		actions = []ActionSummary{}
	}
	sort.Slice(actions, func(i, j int) bool {
		if !actions[i].CreatedAt.Equal(actions[j].CreatedAt) {
			return actions[i].CreatedAt.Before(actions[j].CreatedAt)
		}
		return actions[i].ActionID < actions[j].ActionID
	})

	return &LineageGraph{
		RootStepID: rootStepID,
		Direction:  b.opts.Direction,
		Truncated:  b.truncated,
		Nodes:      nodes,
		Edges:      edges,
		Rows:       rows,
		Handoffs:   handoffs,
		Actions:    actions,
	}, nil
}

func nodeFromStep(s StepSummary, depth int, relation string) LineageNode {
	return LineageNode{
		StepID:     s.StepID,
		AgentID:    s.AgentID,
		RunID:      s.RunID,
		TurnSeq:    s.TurnSeq,
		Kind:       s.Kind,
		Status:     s.Status,
		IncidentID: s.IncidentID,
		CommitTs:   s.CommitTs.UTC(),
		Depth:      depth,
		Relation:   relation,
	}
}

func edgeFromInput(in stepInputRecord) LineageEdge {
	var table, rowKey, handoffID string
	switch in.Kind {
	case store.InputKindRead:
		table = in.Table
		rowKey = in.RowKey
	case store.InputKindHandoff:
		handoffID = in.RowKey
	}
	return makeEdge(in.SourceStepID, in.StepID, in.Kind, table, rowKey, handoffID, in.SnapshotTs)
}

func makeEdge(source, target, kind, table, rowKey, handoffID string, snapshotTs time.Time) LineageEdge {
	return LineageEdge{
		ID:         fmt.Sprintf("%s|%s|%s|%s|%s|%s", source, target, kind, table, rowKey, handoffID),
		Source:     source,
		Target:     target,
		Kind:       kind,
		Table:      table,
		RowKey:     rowKey,
		HandoffID:  handoffID,
		SnapshotTs: snapshotTs.UTC(),
	}
}

func latestWriteAtOrBefore(
	writes []rowWriteRecord,
	snapshotTs time.Time,
	hasRestored bool,
	restoredTs time.Time,
	excludeStepID string,
) (rowWriteRecord, bool) {
	var (
		best rowWriteRecord
		ok   bool
	)
	for _, w := range writes {
		if w.StepID == excludeStepID {
			continue
		}
		if w.CommitTs.After(snapshotTs) {
			continue
		}
		if hasRestored && !w.CommitTs.Before(restoredTs) {
			continue
		}
		if !ok || w.CommitTs.After(best.CommitTs) || (w.CommitTs.Equal(best.CommitTs) && w.StepID < best.StepID) {
			best = w
			ok = true
		}
	}
	return best, ok
}

func sortedKeys(m map[string]bool) []string {
	out := make([]string, 0, len(m))
	for k := range m {
		out = append(out, k)
	}
	sort.Strings(out)
	return out
}

func chunkForwardRowCarry(in []forwardRowCarryQuery, size int) [][]forwardRowCarryQuery {
	if len(in) == 0 {
		return nil
	}
	if size <= 0 || len(in) <= size {
		return [][]forwardRowCarryQuery{in}
	}
	out := make([][]forwardRowCarryQuery, 0, (len(in)+size-1)/size)
	for start := 0; start < len(in); start += size {
		end := start + size
		if end > len(in) {
			end = len(in)
		}
		out = append(out, in[start:end])
	}
	return out
}

func chunkUpstreamRowCarry(in []upstreamRowCarryQuery, size int) [][]upstreamRowCarryQuery {
	if len(in) == 0 {
		return nil
	}
	if size <= 0 || len(in) <= size {
		return [][]upstreamRowCarryQuery{in}
	}
	out := make([][]upstreamRowCarryQuery, 0, (len(in)+size-1)/size)
	for start := 0; start < len(in); start += size {
		end := start + size
		if end > len(in) {
			end = len(in)
		}
		out = append(out, in[start:end])
	}
	return out
}

func chunkRowRefs(in []rowRef, size int) [][]rowRef {
	if len(in) == 0 {
		return nil
	}
	if size <= 0 || len(in) <= size {
		return [][]rowRef{in}
	}
	out := make([][]rowRef, 0, (len(in)+size-1)/size)
	for start := 0; start < len(in); start += size {
		end := start + size
		if end > len(in) {
			end = len(in)
		}
		out = append(out, in[start:end])
	}
	return out
}
