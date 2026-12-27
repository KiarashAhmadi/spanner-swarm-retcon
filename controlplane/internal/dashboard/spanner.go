package dashboard

import (
	"context"
	"errors"
	"fmt"
	"sort"
	"strings"
	"sync"
	"time"

	"cloud.google.com/go/spanner"
	"google.golang.org/api/iterator"
	"google.golang.org/grpc/codes"

	"github.com/KiarashAhmadi/spanner-swarm-retcon/controlplane/internal/contain"
	"github.com/KiarashAhmadi/spanner-swarm-retcon/controlplane/internal/resolve"
	"github.com/KiarashAhmadi/spanner-swarm-retcon/controlplane/internal/store"
)

// Service executes read-only dashboard queries against Cloud Spanner.
type Service struct {
	client *spanner.Client
}

// NewService creates a Spanner-backed read-only dashboard Service.
func NewService(client *spanner.Client) *Service {
	return &Service{client: client}
}

func (s *Service) newStrongRO() (*spanner.ReadOnlyTransaction, error) {
	if s == nil || s.client == nil {
		return nil, errors.New("dashboard: nil spanner client")
	}
	return s.client.ReadOnlyTransaction().WithTimestampBound(spanner.StrongRead()), nil
}

func (s *Service) newStrongSingle() (*spanner.ReadOnlyTransaction, error) {
	if s == nil || s.client == nil {
		return nil, errors.New("dashboard: nil spanner client")
	}
	return s.client.Single().WithTimestampBound(spanner.StrongRead()), nil
}

// GetOverview returns a consistent strong-read snapshot of system-wide KPIs,
// newest compensation-required actions, newest drift events, and stream partitions.
func (s *Service) GetOverview(ctx context.Context) (*Overview, error) {
	ro, err := s.newStrongRO()
	if err != nil {
		return nil, err
	}
	defer ro.Close()

	incidentsByPhase := map[string]int64{
		store.IncidentPhaseFlagged:    0,
		store.IncidentPhaseContaining: 0,
		store.IncidentPhaseContained:  0,
		store.IncidentPhaseResolving:  0,
		store.IncidentPhaseReview:     0,
		store.IncidentPhaseResolved:   0,
	}
	actionsByStatus := map[string]int64{
		store.ActionStatusPending:              0,
		store.ActionStatusSending:              0,
		store.ActionStatusSent:                 0,
		store.ActionStatusCancelled:            0,
		store.ActionStatusCompensationRequired: 0,
	}

	var (
		wg                    sync.WaitGroup
		mu                    sync.Mutex
		firstErr              error
		openReviews           int64
		activeQuarantinedRows int64
		totalDriftEvents      int64
		openAlerts            int64
		totalSteps            int64
		quarantinedSteps      int64
		compActions           = []ActionSummary{}
		recentDrift           = []DriftEvent{}
		partitions            = []PartitionStatus{}
	)
	recordErr := func(e error) {
		if e == nil {
			return
		}
		mu.Lock()
		if firstErr == nil {
			firstErr = e
		}
		mu.Unlock()
	}

	run := func(fn func() error) {
		wg.Add(1)
		go func() {
			defer wg.Done()
			recordErr(fn())
		}()
	}

	run(func() error {
		counts, e := queryGroupCounts(ctx, ro, spanner.Statement{
			SQL: "SELECT Phase, COUNT(*) FROM retcon.Incidents GROUP BY Phase",
		})
		if e != nil {
			return fmt.Errorf("overview incidents_by_phase: %w", e)
		}
		mu.Lock()
		for k, v := range counts {
			incidentsByPhase[k] = v
		}
		mu.Unlock()
		return nil
	})

	run(func() error {
		n, e := querySingleCount(ctx, ro, spanner.Statement{
			SQL:    "SELECT COUNT(*) FROM retcon.ReviewItems WHERE Status = @status",
			Params: map[string]any{"status": store.ReviewStatusOpen},
		})
		if e != nil {
			return fmt.Errorf("overview open_reviews: %w", e)
		}
		mu.Lock()
		openReviews = n
		mu.Unlock()
		return nil
	})

	run(func() error {
		counts, e := queryGroupCounts(ctx, ro, spanner.Statement{
			SQL: "SELECT Status, COUNT(*) FROM retcon.Actions GROUP BY Status",
		})
		if e != nil {
			return fmt.Errorf("overview actions_by_status: %w", e)
		}
		mu.Lock()
		for k, v := range counts {
			actionsByStatus[k] = v
		}
		mu.Unlock()
		return nil
	})

	run(func() error {
		n, e := querySingleCount(ctx, ro, spanner.Statement{
			SQL: "SELECT COUNT(*) FROM retcon.QuarantinedRows WHERE RestoredTs IS NULL",
		})
		if e != nil {
			return fmt.Errorf("overview active_quarantined_rows: %w", e)
		}
		mu.Lock()
		activeQuarantinedRows = n
		mu.Unlock()
		return nil
	})

	run(func() error {
		n, e := querySingleCount(ctx, ro, spanner.Statement{
			SQL: "SELECT COUNT(*) FROM retcon.DriftEvents",
		})
		if e != nil {
			return fmt.Errorf("overview total_drift_events: %w", e)
		}
		mu.Lock()
		totalDriftEvents = n
		mu.Unlock()
		return nil
	})

	run(func() error {
		n, e := querySingleCount(ctx, ro, spanner.Statement{
			SQL: "SELECT COUNT(*) FROM retcon.Alerts",
		})
		if e != nil {
			return fmt.Errorf("overview open_alerts: %w", e)
		}
		mu.Lock()
		openAlerts = n
		mu.Unlock()
		return nil
	})

	run(func() error {
		counts, e := queryGroupCounts(ctx, ro, spanner.Statement{
			SQL: "SELECT Status, COUNT(*) FROM retcon.AgentSteps GROUP BY Status",
		})
		if e != nil {
			return fmt.Errorf("overview step counts: %w", e)
		}
		var total, q int64
		for status, v := range counts {
			total += v
			if status == store.StepStatusQuarantined {
				q = v
			}
		}
		mu.Lock()
		totalSteps = total
		quarantinedSteps = q
		mu.Unlock()
		return nil
	})

	run(func() error {
		stmt := spanner.Statement{
			SQL: `SELECT ActionId, StepId, ActionType, Payload, Status, HoldUntil, SendingAt, SentAt, IncidentId, CreatedAt
			      FROM retcon.Actions@{FORCE_INDEX=` + "`retcon.ActionsByStatus`" + `}
			      WHERE Status = @status
			      ORDER BY CreatedAt DESC, ActionId DESC
			      LIMIT @limit`,
			Params: map[string]any{
				"status": store.ActionStatusCompensationRequired,
				"limit":  int64(OverviewRecentLimit),
			},
		}
		got, e := queryActions(ctx, ro, stmt)
		if e != nil {
			return fmt.Errorf("overview compensation_actions: %w", e)
		}
		mu.Lock()
		compActions = got
		mu.Unlock()
		return nil
	})

	run(func() error {
		stmt := spanner.Statement{
			SQL: `SELECT TableName, RowKey, CommitTs, ModType, ServerTransactionId, TransactionTag, DetectedAt
			      FROM retcon.DriftEvents
			      ORDER BY DetectedAt DESC, CommitTs DESC, TableName ASC, RowKey ASC
			      LIMIT @limit`,
			Params: map[string]any{
				"limit": int64(OverviewRecentLimit),
			},
		}
		iter := ro.Query(ctx, stmt)
		defer iter.Stop()
		got := []DriftEvent{}
		for {
			row, e := iter.Next()
			if e == iterator.Done {
				break
			}
			if e != nil {
				return fmt.Errorf("overview recent_drift: %w", e)
			}
			var (
				d     DriftEvent
				txnID spanner.NullString
				txTag spanner.NullString
			)
			if e := row.Columns(&d.Table, &d.RowKey, &d.CommitTs, &d.ModType, &txnID, &txTag, &d.DetectedAt); e != nil {
				return fmt.Errorf("overview scan drift event: %w", e)
			}
			d.CommitTs = d.CommitTs.UTC()
			d.DetectedAt = d.DetectedAt.UTC()
			if txnID.Valid {
				d.ServerTransactionID = txnID.StringVal
			}
			if txTag.Valid {
				d.TransactionTag = txTag.StringVal
			}
			got = append(got, d)
		}
		mu.Lock()
		recentDrift = got
		mu.Unlock()
		return nil
	})

	run(func() error {
		stmt := spanner.Statement{
			SQL: `SELECT StreamName, PartitionToken, StartTs, Watermark, State
			      FROM retcon.StreamPartitions
			      ORDER BY StreamName ASC, StartTs DESC, PartitionToken ASC`,
		}
		iter := ro.Query(ctx, stmt)
		defer iter.Stop()
		got := []PartitionStatus{}
		for {
			row, e := iter.Next()
			if e == iterator.Done {
				break
			}
			if e != nil {
				return fmt.Errorf("overview partitions: %w", e)
			}
			var p PartitionStatus
			if e := row.Columns(&p.StreamName, &p.PartitionToken, &p.StartTs, &p.Watermark, &p.State); e != nil {
				return fmt.Errorf("overview scan partition: %w", e)
			}
			p.StartTs = p.StartTs.UTC()
			p.Watermark = p.Watermark.UTC()
			got = append(got, p)
		}
		mu.Lock()
		partitions = got
		mu.Unlock()
		return nil
	})

	wg.Wait()
	if firstErr != nil {
		return nil, firstErr
	}

	asOf, err := ro.Timestamp()
	if err != nil || asOf.IsZero() {
		asOf = time.Now().UTC()
	} else {
		asOf = asOf.UTC()
	}
	for i := range partitions {
		partitions[i].LagSeconds = ComputeLagSeconds(asOf, partitions[i].Watermark, partitions[i].State)
	}

	return &Overview{
		AsOf:                  asOf,
		IncidentsByPhase:      incidentsByPhase,
		OpenReviews:           openReviews,
		ActionsByStatus:       actionsByStatus,
		ActiveQuarantinedRows: activeQuarantinedRows,
		TotalDriftEvents:      totalDriftEvents,
		OpenAlerts:            openAlerts,
		TotalSteps:            totalSteps,
		QuarantinedSteps:      quarantinedSteps,
		CompensationActions:   compActions,
		RecentDrift:           recentDrift,
		Partitions:            partitions,
	}, nil
}

// ListIncidents returns a paginated list of incidents ordered by CreatedAt DESC, IncidentId DESC,
// enriched with quarantined step counts (from AgentStepsByIncident) and open review counts.
func (s *Service) ListIncidents(ctx context.Context, filter IncidentFilter) (*IncidentList, error) {
	if err := ValidateIncidentPhase(filter.Phase); err != nil {
		return nil, err
	}
	page, err := NormalizePage(filter.Page)
	if err != nil {
		return nil, err
	}

	ro, err := s.newStrongRO()
	if err != nil {
		return nil, err
	}
	defer ro.Close()

	var (
		sqlBuf strings.Builder
		params = map[string]any{
			"fetchLimit": int64(page.Limit + 1),
			"offset":     int64(page.Offset),
		}
	)
	sqlBuf.WriteString(`SELECT IncidentId, FlaggedStepId, Reason, FlaggedBy, Phase, Sweeps, CreatedAt, ContainedAt, ResolvedAt FROM retcon.Incidents`)
	if filter.Phase != "" {
		sqlBuf.WriteString(" WHERE Phase = @phase")
		params["phase"] = filter.Phase
	}
	sqlBuf.WriteString(" ORDER BY CreatedAt DESC, IncidentId DESC LIMIT @fetchLimit OFFSET @offset")

	iter := ro.Query(ctx, spanner.Statement{SQL: sqlBuf.String(), Params: params})
	defer iter.Stop()

	items := []IncidentSummary{}
	for {
		row, err := iter.Next()
		if err == iterator.Done {
			break
		}
		if err != nil {
			return nil, fmt.Errorf("list incidents: %w", err)
		}
		var (
			inc         contain.Incident
			reason      spanner.NullString
			containedAt spanner.NullTime
			resolvedAt  spanner.NullTime
		)
		if err := row.Columns(
			&inc.IncidentID, &inc.FlaggedStepID, &reason, &inc.FlaggedBy,
			&inc.Phase, &inc.Sweeps, &inc.CreatedAt, &containedAt, &resolvedAt,
		); err != nil {
			return nil, fmt.Errorf("scan incident: %w", err)
		}
		if reason.Valid {
			inc.Reason = reason.StringVal
		}
		inc.CreatedAt = inc.CreatedAt.UTC()
		if containedAt.Valid {
			t := containedAt.Time.UTC()
			inc.ContainedAt = &t
		}
		if resolvedAt.Valid {
			t := resolvedAt.Time.UTC()
			inc.ResolvedAt = &t
		}
		items = append(items, IncidentSummary{Incident: inc})
	}

	items, hasMore, nextOffset := paginate(items, page)
	if len(items) == 0 {
		return &IncidentList{
			Incidents:  []IncidentSummary{},
			HasMore:    false,
			NextOffset: nextOffset,
		}, nil
	}

	ids := make([]string, len(items))
	for i, it := range items {
		ids[i] = it.IncidentID
	}

	var (
		wg          sync.WaitGroup
		stepCounts  map[string]int64
		stepErr     error
		reviewCount map[string]int64
		reviewErr   error
	)
	wg.Add(2)
	go func() {
		defer wg.Done()
		stepCounts, stepErr = queryGroupCounts(ctx, ro, spanner.Statement{
			SQL: `SELECT IncidentId, COUNT(*)
			      FROM retcon.AgentSteps@{FORCE_INDEX=` + "`retcon.AgentStepsByIncident`" + `}
			      WHERE IncidentId IS NOT NULL AND IncidentId IN UNNEST(@ids)
			      GROUP BY IncidentId`,
			Params: map[string]any{"ids": ids},
		})
	}()
	go func() {
		defer wg.Done()
		reviewCount, reviewErr = queryGroupCounts(ctx, ro, spanner.Statement{
			SQL: `SELECT IncidentId, COUNT(*)
			      FROM retcon.ReviewItems
			      WHERE IncidentId IN UNNEST(@ids) AND Status = @status
			      GROUP BY IncidentId`,
			Params: map[string]any{"ids": ids, "status": store.ReviewStatusOpen},
		})
	}()
	wg.Wait()
	if stepErr != nil {
		return nil, fmt.Errorf("list incidents step counts: %w", stepErr)
	}
	if reviewErr != nil {
		return nil, fmt.Errorf("list incidents open reviews: %w", reviewErr)
	}

	for i := range items {
		items[i].Steps = int(stepCounts[items[i].IncidentID])
		items[i].OpenReviews = reviewCount[items[i].IncidentID]
	}

	return &IncidentList{
		Incidents:  items,
		HasMore:    hasMore,
		NextOffset: nextOffset,
	}, nil
}

// ListSteps returns a paginated, filtered list of AgentSteps ordered by CommitTs DESC, StepId DESC.
func (s *Service) ListSteps(ctx context.Context, filter StepFilter) (*StepList, error) {
	if err := ValidateStepFilter(filter); err != nil {
		return nil, err
	}
	page, err := NormalizePage(filter.Page)
	if err != nil {
		return nil, err
	}

	ro, err := s.newStrongSingle()
	if err != nil {
		return nil, err
	}

	fromClause := "FROM retcon.AgentSteps"
	switch {
	case filter.IncidentID != "":
		fromClause = "FROM retcon.AgentSteps@{FORCE_INDEX=`retcon.AgentStepsByIncident`}"
	case filter.AgentID != "":
		fromClause = "FROM retcon.AgentSteps@{FORCE_INDEX=`retcon.AgentStepsByConversation`}"
	}

	var (
		whereParts []string
		params     = map[string]any{
			"fetchLimit": int64(page.Limit + 1),
			"offset":     int64(page.Offset),
		}
	)
	if filter.IncidentID != "" {
		whereParts = append(whereParts, "IncidentId IS NOT NULL AND IncidentId = @incidentID")
		params["incidentID"] = filter.IncidentID
	}
	if filter.AgentID != "" {
		whereParts = append(whereParts, "AgentId = @agentID")
		params["agentID"] = filter.AgentID
	}
	if filter.RunID != "" {
		whereParts = append(whereParts, "RunId = @runID")
		params["runID"] = filter.RunID
	}
	if filter.Kind != "" {
		whereParts = append(whereParts, "Kind = @kind")
		params["kind"] = filter.Kind
	}
	if filter.Status != "" {
		whereParts = append(whereParts, "Status = @status")
		params["status"] = filter.Status
	}

	var sqlBuf strings.Builder
	sqlBuf.WriteString("SELECT StepId, AgentId, RunId, TurnSeq, Kind, PrevStepId, SnapshotTs, CommitTs, Status, IncidentId, QuarantinedAt ")
	sqlBuf.WriteString(fromClause)
	if len(whereParts) > 0 {
		sqlBuf.WriteString(" WHERE ")
		sqlBuf.WriteString(strings.Join(whereParts, " AND "))
	}
	sqlBuf.WriteString(" ORDER BY CommitTs DESC, StepId DESC LIMIT @fetchLimit OFFSET @offset")

	iter := ro.Query(ctx, spanner.Statement{SQL: sqlBuf.String(), Params: params})
	defer iter.Stop()

	steps := []StepSummary{}
	for {
		row, err := iter.Next()
		if err == iterator.Done {
			break
		}
		if err != nil {
			return nil, fmt.Errorf("list steps: %w", err)
		}
		st, err := scanStepSummary(row)
		if err != nil {
			return nil, fmt.Errorf("scan step: %w", err)
		}
		steps = append(steps, st)
	}

	steps, hasMore, nextOffset := paginate(steps, page)
	return &StepList{
		Steps:      steps,
		HasMore:    hasMore,
		NextOffset: nextOffset,
	}, nil
}

// GetStep returns full metadata, conversation links, inputs, scopes, writes,
// outgoing handoffs, and queued actions for a single step (ErrStepNotFound if missing).
func (s *Service) GetStep(ctx context.Context, stepID string) (*StepDetail, error) {
	if stepID == "" {
		return nil, fmt.Errorf("%w: step_id is required", ErrInvalidInput)
	}

	ro, err := s.newStrongRO()
	if err != nil {
		return nil, err
	}
	defer ro.Close()

	row, err := ro.ReadRow(ctx, store.TableAgentSteps, spanner.Key{stepID}, stepSummaryColumns)
	if err != nil {
		if spanner.ErrCode(err) == codes.NotFound {
			return nil, fmt.Errorf("%w: %s", ErrStepNotFound, stepID)
		}
		return nil, fmt.Errorf("get step %q: %w", stepID, err)
	}
	step, err := scanStepSummary(row)
	if err != nil {
		return nil, fmt.Errorf("scan step %q: %w", stepID, err)
	}

	detail := &StepDetail{
		Step:        step,
		NextStepIDs: []string{},
		Inputs:      []StepInput{},
		Scopes:      []StepScope{},
		Writes:      []StepWrite{},
		Handoffs:    []HandoffSummary{},
		Actions:     []ActionSummary{},
	}

	var (
		wg       sync.WaitGroup
		mu       sync.Mutex
		firstErr error
	)
	run := func(fn func() error) {
		wg.Add(1)
		go func() {
			defer wg.Done()
			if e := fn(); e != nil {
				mu.Lock()
				if firstErr == nil {
					firstErr = e
				}
				mu.Unlock()
			}
		}()
	}

	run(func() error {
		iter := ro.Query(ctx, spanner.Statement{
			SQL: `SELECT StepId
			      FROM retcon.StepInputs
			      WHERE SourceStepId = @stepID AND Kind = @kind
			      ORDER BY StepId ASC`,
			Params: map[string]any{"stepID": stepID, "kind": store.InputKindTurn},
		})
		defer iter.Stop()
		got := []string{}
		for {
			r, e := iter.Next()
			if e == iterator.Done {
				break
			}
			if e != nil {
				return fmt.Errorf("get step next_step_ids: %w", e)
			}
			var id string
			if e := r.Columns(&id); e != nil {
				return e
			}
			got = append(got, id)
		}
		mu.Lock()
		detail.NextStepIDs = got
		mu.Unlock()
		return nil
	})

	run(func() error {
		iter := ro.Query(ctx, spanner.Statement{
			SQL: `SELECT SourceStepId, Kind, TableName, RowKey, SnapshotTs
			      FROM retcon.StepInputs@{FORCE_INDEX=` + "`retcon.StepInputsByStep`" + `}
			      WHERE StepId = @stepID
			      ORDER BY SnapshotTs ASC, Kind ASC, SourceStepId ASC, TableName ASC, RowKey ASC`,
			Params: map[string]any{"stepID": stepID},
		})
		defer iter.Stop()
		got := []StepInput{}
		for {
			r, e := iter.Next()
			if e == iterator.Done {
				break
			}
			if e != nil {
				return fmt.Errorf("get step inputs: %w", e)
			}
			var in StepInput
			if e := r.Columns(&in.SourceStepID, &in.Kind, &in.Table, &in.RowKey, &in.SnapshotTs); e != nil {
				return e
			}
			in.SnapshotTs = in.SnapshotTs.UTC()
			got = append(got, in)
		}
		mu.Lock()
		detail.Inputs = got
		mu.Unlock()
		return nil
	})

	run(func() error {
		iter := ro.Query(ctx, spanner.Statement{
			SQL: `SELECT ScopeSeq, TableName, Kind, Filters, RowLimit, SnapshotTs
			      FROM retcon.StepScopes
			      WHERE StepId = @stepID
			      ORDER BY ScopeSeq ASC`,
			Params: map[string]any{"stepID": stepID},
		})
		defer iter.Stop()
		got := []StepScope{}
		for {
			r, e := iter.Next()
			if e == iterator.Done {
				break
			}
			if e != nil {
				return fmt.Errorf("get step scopes: %w", e)
			}
			var (
				sc       StepScope
				filters  spanner.NullJSON
				rowLimit spanner.NullInt64
			)
			if e := r.Columns(&sc.ScopeSeq, &sc.Table, &sc.Kind, &filters, &rowLimit, &sc.SnapshotTs); e != nil {
				return e
			}
			sc.Filters = unwrapJSON(filters)
			if rowLimit.Valid {
				v := rowLimit.Int64
				sc.RowLimit = &v
			}
			sc.SnapshotTs = sc.SnapshotTs.UTC()
			got = append(got, sc)
		}
		mu.Lock()
		detail.Scopes = got
		mu.Unlock()
		return nil
	})

	run(func() error {
		iter := ro.Query(ctx, spanner.Statement{
			SQL: `SELECT TableName, RowKey, Op, CommitTs
			      FROM retcon.RowWrites
			      WHERE StepId = @stepID
			      ORDER BY CommitTs ASC, TableName ASC, RowKey ASC`,
			Params: map[string]any{"stepID": stepID},
		})
		defer iter.Stop()
		got := []StepWrite{}
		for {
			r, e := iter.Next()
			if e == iterator.Done {
				break
			}
			if e != nil {
				return fmt.Errorf("get step writes: %w", e)
			}
			var w StepWrite
			if e := r.Columns(&w.Table, &w.RowKey, &w.Op, &w.CommitTs); e != nil {
				return e
			}
			w.CommitTs = w.CommitTs.UTC()
			got = append(got, w)
		}
		mu.Lock()
		detail.Writes = got
		mu.Unlock()
		return nil
	})

	run(func() error {
		got, e := queryHandoffs(ctx, ro, spanner.Statement{
			SQL: `SELECT HandoffId, StepId, ToAgent, Payload, Status, ConsumedByStepId, ReplayOf, IncidentId, CreatedAt
			      FROM retcon.Handoffs@{FORCE_INDEX=` + "`retcon.HandoffsByStep`" + `}
			      WHERE StepId = @stepID
			      ORDER BY CreatedAt ASC, HandoffId ASC`,
			Params: map[string]any{"stepID": stepID},
		})
		if e != nil {
			return fmt.Errorf("get step handoffs: %w", e)
		}
		mu.Lock()
		detail.Handoffs = got
		mu.Unlock()
		return nil
	})

	run(func() error {
		got, e := queryActions(ctx, ro, spanner.Statement{
			SQL: `SELECT ActionId, StepId, ActionType, Payload, Status, HoldUntil, SendingAt, SentAt, IncidentId, CreatedAt
			      FROM retcon.Actions@{FORCE_INDEX=` + "`retcon.ActionsByStep`" + `}
			      WHERE StepId = @stepID
			      ORDER BY CreatedAt ASC, ActionId ASC`,
			Params: map[string]any{"stepID": stepID},
		})
		if e != nil {
			return fmt.Errorf("get step actions: %w", e)
		}
		mu.Lock()
		detail.Actions = got
		mu.Unlock()
		return nil
	})

	wg.Wait()
	if firstErr != nil {
		return nil, firstErr
	}
	return detail, nil
}

// GetLineage returns the bounded forward, upstream, or bidirectional causal
// lineage graph rooted at stepID over a single strong read-only snapshot.
func (s *Service) GetLineage(ctx context.Context, stepID string, opts LineageOptions) (*LineageGraph, error) {
	ro, err := s.newStrongRO()
	if err != nil {
		return nil, err
	}
	defer ro.Close()
	return traverseLineage(ctx, &spannerLineageReader{txn: ro}, stepID, opts)
}

// ListTables returns all dynamically discovered business tables sorted by name.
func (s *Service) ListTables(ctx context.Context) (*TableList, error) {
	ro, err := s.newStrongRO()
	if err != nil {
		return nil, err
	}
	defer ro.Close()

	catalog, err := store.LoadCatalogWithTx(ctx, ro)
	if err != nil {
		return nil, fmt.Errorf("list tables: %w", err)
	}

	tables := make([]TableInfo, 0, len(catalog))
	for _, tbl := range catalog {
		tables = append(tables, tableInfoFromStore(tbl))
	}
	sort.Slice(tables, func(i, j int) bool {
		return tables[i].Name < tables[j].Name
	})
	return &TableList{Tables: tables}, nil
}

// ListTableRows returns a paginated, filtered page of rows for a catalog-validated
// business table, summarizing large vector columns and annotating active quarantine state.
func (s *Service) ListTableRows(ctx context.Context, tableName string, filter TableRowFilter) (*TableRowList, error) {
	page, err := NormalizePage(filter.Page)
	if err != nil {
		return nil, err
	}
	filter.Page = page

	ro, err := s.newStrongRO()
	if err != nil {
		return nil, err
	}
	defer ro.Close()

	tbl, err := lookupCatalogTable(ctx, ro, tableName)
	if err != nil {
		return nil, err
	}
	info := tableInfoFromStore(tbl)

	var (
		activeQByRowKey   map[string][]string
		activeQTuples     [][]any
		sidecarStepTuples [][]any
	)
	emptyPage := func() *TableRowList {
		return &TableRowList{
			Table:       info.Name,
			PrimaryKeys: info.PrimaryKeys,
			Columns:     info.Columns,
			Rows:        []TableRow{},
			HasMore:     false,
			NextOffset:  page.Offset,
		}
	}
	if tbl.IsSidecar() && filter.StepID != "" {
		stepRowKeys, err := loadSidecarRowKeysForStep(ctx, ro, tbl.Name, filter.StepID)
		if err != nil {
			return nil, fmt.Errorf("list table rows load sidecar step keys: %w", err)
		}
		if len(stepRowKeys) == 0 {
			return emptyPage(), nil
		}
		sidecarStepTuples = decodeUniqueRowKeys(tbl, stepRowKeys)
		if len(sidecarStepTuples) == 0 {
			return emptyPage(), nil
		}
	}
	if filter.Quarantined != nil {
		activeQByRowKey, err = loadAllActiveQuarantinedForTable(ctx, ro, tbl.Name)
		if err != nil {
			return nil, fmt.Errorf("list table rows load quarantined: %w", err)
		}
		if *filter.Quarantined && len(activeQByRowKey) == 0 {
			return emptyPage(), nil
		}
		keys := make([]string, 0, len(activeQByRowKey))
		for rk := range activeQByRowKey {
			keys = append(keys, rk)
		}
		activeQTuples = decodeUniqueRowKeys(tbl, keys)
		if *filter.Quarantined && len(activeQTuples) == 0 {
			return emptyPage(), nil
		}
	}

	stmt, err := buildTableRowsQuery(tbl, filter, activeQTuples, sidecarStepTuples)
	if err != nil {
		return nil, err
	}

	sidecar := tbl.IsSidecar()
	dataCols := tbl.DataColumns()
	iter := ro.Query(ctx, stmt)
	defer iter.Stop()

	rows := []TableRow{}
	for {
		row, err := iter.Next()
		if err == iterator.Done {
			break
		}
		if err != nil {
			return nil, fmt.Errorf("list table rows %q: %w", tbl.Name, err)
		}

		vals := make(map[string]any, len(dataCols))
		pkGCVs := make(map[string]spanner.GenericColumnValue, len(tbl.PrimaryKey))
		for i, c := range dataCols {
			var gcv spanner.GenericColumnValue
			if err := row.Column(i, &gcv); err != nil {
				return nil, fmt.Errorf("scan %s.%s: %w", tbl.Name, c.Name, err)
			}
			if c.IsPrimaryKey {
				pkGCVs[c.Name] = gcv
			}
			vals[c.Name] = SummarizeGenericValue(gcv)
		}

		var (
			stepID   spanner.NullString
			commitTs spanner.NullTime
		)
		if !sidecar {
			if err := row.Column(len(dataCols), &stepID); err != nil {
				return nil, fmt.Errorf("scan %s.%s: %w", tbl.Name, store.ColRetconStepID, err)
			}
			if err := row.Column(len(dataCols)+1, &commitTs); err != nil {
				return nil, fmt.Errorf("scan %s.%s: %w", tbl.Name, store.ColRetconCommitTs, err)
			}
		}

		rk, err := tbl.RowKeyFromGenericValues(pkGCVs)
		if err != nil {
			return nil, fmt.Errorf("encode row_key for %s: %w", tbl.Name, err)
		}

		tr := TableRow{
			RowKey:      rk,
			Values:      vals,
			IncidentIDs: []string{},
		}
		if stepID.Valid {
			tr.RetconStepID = stepID.StringVal
		}
		if commitTs.Valid {
			t := commitTs.Time.UTC()
			tr.RetconCommitTs = &t
		}
		rows = append(rows, tr)
	}

	rows, hasMore, nextOffset := paginate(rows, page)
	if len(rows) > 0 {
		pageKeys := make([]string, len(rows))
		for i, r := range rows {
			pageKeys[i] = r.RowKey
		}
		if sidecar {
			heads, err := loadSidecarRowHeadsForKeys(ctx, ro, tbl.Name, pageKeys)
			if err != nil {
				return nil, fmt.Errorf("list table rows row heads lookup: %w", err)
			}
			for i := range rows {
				if h, ok := heads[rows[i].RowKey]; ok {
					rows[i].RetconStepID = h.stepID
					t := h.commitTs.UTC()
					rows[i].RetconCommitTs = &t
				}
			}
		}
		if activeQByRowKey == nil {
			activeQByRowKey, err = loadActiveQuarantinedForKeys(ctx, ro, tbl.Name, pageKeys)
			if err != nil {
				return nil, fmt.Errorf("list table rows quarantine lookup: %w", err)
			}
		}
		for i := range rows {
			if incIDs := activeQByRowKey[rows[i].RowKey]; len(incIDs) > 0 {
				rows[i].Quarantined = true
				rows[i].IncidentIDs = incIDs
			}
		}
	}

	return &TableRowList{
		Table:       info.Name,
		PrimaryKeys: info.PrimaryKeys,
		Columns:     info.Columns,
		Rows:        rows,
		HasMore:     hasMore,
		NextOffset:  nextOffset,
	}, nil
}

// GetTableRowHistory returns quarantine intervals and RowWrites history (ordered
// by CommitTs DESC) for a single business-table row.
func (s *Service) GetTableRowHistory(ctx context.Context, tableName, rowKey string) (*RowHistory, error) {
	if rowKey == "" {
		return nil, fmt.Errorf("%w: row_key is required", ErrInvalidInput)
	}

	ro, err := s.newStrongRO()
	if err != nil {
		return nil, err
	}
	defer ro.Close()

	tbl, err := lookupCatalogTable(ctx, ro, tableName)
	if err != nil {
		return nil, err
	}
	if _, err := tbl.SpannerKey(rowKey); err != nil {
		return nil, fmt.Errorf("%w: %v", ErrInvalidInput, err)
	}

	hist := &RowHistory{
		Table:               tbl.Name,
		RowKey:              rowKey,
		QuarantineIntervals: []QuarantineInterval{},
		Writes:              []RowWriteHistoryEntry{},
	}

	var (
		wg        sync.WaitGroup
		qErr      error
		writesErr error
	)
	wg.Add(2)
	go func() {
		defer wg.Done()
		iter := ro.Query(ctx, spanner.Statement{
			SQL: `SELECT IncidentId, PoisonTs, RestoredTs
			      FROM retcon.QuarantinedRows
			      WHERE TableName = @tableName AND RowKey = @rowKey
			      ORDER BY PoisonTs DESC, IncidentId ASC`,
			Params: map[string]any{"tableName": tbl.Name, "rowKey": rowKey},
		})
		defer iter.Stop()
		got := []QuarantineInterval{}
		for {
			r, e := iter.Next()
			if e == iterator.Done {
				break
			}
			if e != nil {
				qErr = fmt.Errorf("row history quarantine_intervals: %w", e)
				return
			}
			var (
				qi         QuarantineInterval
				restoredTs spanner.NullTime
			)
			if e := r.Columns(&qi.IncidentID, &qi.PoisonTs, &restoredTs); e != nil {
				qErr = e
				return
			}
			qi.PoisonTs = qi.PoisonTs.UTC()
			if restoredTs.Valid {
				t := restoredTs.Time.UTC()
				qi.RestoredTs = &t
			}
			got = append(got, qi)
		}
		hist.QuarantineIntervals = got
	}()
	go func() {
		defer wg.Done()
		iter := ro.Query(ctx, spanner.Statement{
			SQL: `SELECT rw.StepId, s.AgentId, s.Kind, s.Status, s.IncidentId, rw.Op, rw.CommitTs
			      FROM retcon.RowWrites@{FORCE_INDEX=` + "`retcon.RowWritesByRow`" + `} AS rw
			      JOIN@{JOIN_METHOD=APPLY_JOIN} retcon.AgentSteps AS s
			        ON s.StepId = rw.StepId
			      WHERE rw.TableName = @tableName AND rw.RowKey = @rowKey
			      ORDER BY rw.CommitTs DESC, rw.StepId DESC`,
			Params: map[string]any{"tableName": tbl.Name, "rowKey": rowKey},
		})
		defer iter.Stop()
		got := []RowWriteHistoryEntry{}
		for {
			r, e := iter.Next()
			if e == iterator.Done {
				break
			}
			if e != nil {
				writesErr = fmt.Errorf("row history writes: %w", e)
				return
			}
			var (
				w          RowWriteHistoryEntry
				incidentID spanner.NullString
			)
			if e := r.Columns(&w.StepID, &w.AgentID, &w.Kind, &w.Status, &incidentID, &w.Op, &w.CommitTs); e != nil {
				writesErr = e
				return
			}
			if incidentID.Valid {
				w.IncidentID = incidentID.StringVal
			}
			w.CommitTs = w.CommitTs.UTC()
			got = append(got, w)
		}
		hist.Writes = got
	}()
	wg.Wait()
	if qErr != nil {
		return nil, qErr
	}
	if writesErr != nil {
		return nil, writesErr
	}
	return hist, nil
}

// GetTableRowDiff performs single-use MVCC reads at commitTs - 1µs and commitTs
// for a catalog-validated business table and returns summarized before/after images
// plus changed non-tracking column names. If either timestamp falls outside
// version retention, it returns retention_expired=true with nil error.
func (s *Service) GetTableRowDiff(ctx context.Context, tableName, rowKey string, commitTs time.Time) (*RowDiff, error) {
	if rowKey == "" {
		return nil, fmt.Errorf("%w: row_key is required", ErrInvalidInput)
	}
	if commitTs.IsZero() {
		return nil, fmt.Errorf("%w: commit_ts is required", ErrInvalidInput)
	}
	commitTs = commitTs.UTC()

	ro, err := s.newStrongRO()
	if err != nil {
		return nil, err
	}
	tbl, err := lookupCatalogTable(ctx, ro, tableName)
	if err != nil {
		ro.Close()
		return nil, err
	}
	roTs, tsErr := ro.Timestamp()
	ro.Close()
	if tsErr != nil || roTs.IsZero() {
		roTs = time.Now().UTC().Add(time.Minute)
	}
	if err := ValidateDiffTimestamp(commitTs, roTs); err != nil {
		return nil, err
	}
	key, err := tbl.SpannerKey(rowKey)
	if err != nil {
		return nil, fmt.Errorf("%w: %v", ErrInvalidInput, err)
	}

	return computeTableRowDiff(ctx, tbl.Name, rowKey, commitTs, func(ctx context.Context, ts time.Time) (*resolve.RowSnapshot, bool, error) {
		return resolve.ReadRowAtTimestamp(ctx, s.client, tbl, key, ts)
	})
}

type rowAtTimestampFunc func(ctx context.Context, ts time.Time) (*resolve.RowSnapshot, bool, error)

func computeTableRowDiff(
	ctx context.Context,
	tableName, rowKey string,
	commitTs time.Time,
	readAt rowAtTimestampFunc,
) (*RowDiff, error) {
	var (
		wg            sync.WaitGroup
		beforeSnap    *resolve.RowSnapshot
		afterSnap     *resolve.RowSnapshot
		beforeExpired bool
		afterExpired  bool
		beforeErr     error
		afterErr      error
	)
	wg.Add(2)
	go func() {
		defer wg.Done()
		beforeSnap, beforeExpired, beforeErr = readAt(ctx, commitTs.Add(-time.Microsecond))
	}()
	go func() {
		defer wg.Done()
		afterSnap, afterExpired, afterErr = readAt(ctx, commitTs)
	}()
	wg.Wait()

	if beforeErr != nil {
		return nil, fmt.Errorf("row diff read before (%s, %s): %w", tableName, rowKey, beforeErr)
	}
	if afterErr != nil {
		return nil, fmt.Errorf("row diff read after (%s, %s): %w", tableName, rowKey, afterErr)
	}
	if beforeExpired || afterExpired {
		return &RowDiff{
			Table:            tableName,
			RowKey:           rowKey,
			CommitTs:         commitTs,
			RetentionExpired: true,
			Before:           nil,
			After:            nil,
			ChangedColumns:   []string{},
		}, nil
	}

	return &RowDiff{
		Table:            tableName,
		RowKey:           rowKey,
		CommitTs:         commitTs,
		RetentionExpired: false,
		Before:           SnapshotToDisplay(beforeSnap),
		After:            SnapshotToDisplay(afterSnap),
		ChangedColumns:   DiffSnapshots(beforeSnap, afterSnap),
	}, nil
}

// --- Shared Spanner query and scan helpers ---

var stepSummaryColumns = []string{
	"StepId", "AgentId", "RunId", "TurnSeq", "Kind",
	"PrevStepId", "SnapshotTs", "CommitTs", "Status", "IncidentId", "QuarantinedAt",
}

func scanStepSummary(row *spanner.Row) (StepSummary, error) {
	var (
		st            StepSummary
		prevStepID    spanner.NullString
		snapshotTs    spanner.NullTime
		incidentID    spanner.NullString
		quarantinedAt spanner.NullTime
	)
	if err := row.Columns(
		&st.StepID, &st.AgentID, &st.RunID, &st.TurnSeq, &st.Kind,
		&prevStepID, &snapshotTs, &st.CommitTs, &st.Status, &incidentID, &quarantinedAt,
	); err != nil {
		return StepSummary{}, err
	}
	if prevStepID.Valid {
		st.PrevStepID = prevStepID.StringVal
	}
	if snapshotTs.Valid {
		t := snapshotTs.Time.UTC()
		st.SnapshotTs = &t
	}
	st.CommitTs = st.CommitTs.UTC()
	if incidentID.Valid {
		st.IncidentID = incidentID.StringVal
	}
	if quarantinedAt.Valid {
		t := quarantinedAt.Time.UTC()
		st.QuarantinedAt = &t
	}
	return st, nil
}

func queryActions(ctx context.Context, ro *spanner.ReadOnlyTransaction, stmt spanner.Statement) ([]ActionSummary, error) {
	iter := ro.Query(ctx, stmt)
	defer iter.Stop()

	out := []ActionSummary{}
	for {
		row, err := iter.Next()
		if err == iterator.Done {
			return out, nil
		}
		if err != nil {
			return nil, err
		}
		var (
			a          ActionSummary
			payload    spanner.NullJSON
			sendingAt  spanner.NullTime
			sentAt     spanner.NullTime
			incidentID spanner.NullString
		)
		if err := row.Columns(
			&a.ActionID, &a.StepID, &a.ActionType, &payload, &a.Status,
			&a.HoldUntil, &sendingAt, &sentAt, &incidentID, &a.CreatedAt,
		); err != nil {
			return nil, err
		}
		a.Payload = unwrapJSON(payload)
		a.HoldUntil = a.HoldUntil.UTC()
		if sendingAt.Valid {
			t := sendingAt.Time.UTC()
			a.SendingAt = &t
		}
		if sentAt.Valid {
			t := sentAt.Time.UTC()
			a.SentAt = &t
		}
		if incidentID.Valid {
			a.IncidentID = incidentID.StringVal
		}
		a.CreatedAt = a.CreatedAt.UTC()
		out = append(out, a)
	}
}

func queryHandoffs(ctx context.Context, ro *spanner.ReadOnlyTransaction, stmt spanner.Statement) ([]HandoffSummary, error) {
	iter := ro.Query(ctx, stmt)
	defer iter.Stop()

	out := []HandoffSummary{}
	for {
		row, err := iter.Next()
		if err == iterator.Done {
			return out, nil
		}
		if err != nil {
			return nil, err
		}
		var (
			h          HandoffSummary
			payload    spanner.NullJSON
			consumedBy spanner.NullString
			replayOf   spanner.NullString
			incidentID spanner.NullString
		)
		if err := row.Columns(
			&h.HandoffID, &h.StepID, &h.ToAgent, &payload, &h.Status,
			&consumedBy, &replayOf, &incidentID, &h.CreatedAt,
		); err != nil {
			return nil, err
		}
		h.Payload = unwrapJSON(payload)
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

func queryGroupCounts(ctx context.Context, ro *spanner.ReadOnlyTransaction, stmt spanner.Statement) (map[string]int64, error) {
	iter := ro.Query(ctx, stmt)
	defer iter.Stop()

	out := make(map[string]int64)
	for {
		row, err := iter.Next()
		if err == iterator.Done {
			return out, nil
		}
		if err != nil {
			return nil, err
		}
		var (
			key   spanner.NullString
			count int64
		)
		if err := row.Columns(&key, &count); err != nil {
			return nil, err
		}
		if key.Valid {
			out[key.StringVal] = count
		}
	}
}

func querySingleCount(ctx context.Context, ro *spanner.ReadOnlyTransaction, stmt spanner.Statement) (int64, error) {
	iter := ro.Query(ctx, stmt)
	defer iter.Stop()

	row, err := iter.Next()
	if err == iterator.Done {
		return 0, nil
	}
	if err != nil {
		return 0, err
	}
	var count int64
	if err := row.Columns(&count); err != nil {
		return 0, err
	}
	return count, nil
}

func unwrapJSON(nj spanner.NullJSON) any {
	if !nj.Valid {
		return map[string]any{}
	}
	return nj.Value
}

func lookupCatalogTable(ctx context.Context, ro *spanner.ReadOnlyTransaction, tableName string) (store.Table, error) {
	if !IsValidTableName(tableName) {
		return store.Table{}, fmt.Errorf("%w: %s", ErrTableNotFound, tableName)
	}
	catalog, err := store.LoadCatalogWithTx(ctx, ro)
	if err != nil {
		return store.Table{}, fmt.Errorf("load catalog: %w", err)
	}
	tbl, ok := catalog[tableName]
	if !ok {
		return store.Table{}, fmt.Errorf("%w: %s", ErrTableNotFound, tableName)
	}
	return tbl, nil
}

type sidecarRowHead struct {
	stepID   string
	commitTs time.Time
}

func loadSidecarRowKeysForStep(ctx context.Context, ro *spanner.ReadOnlyTransaction, tableName, stepID string) ([]string, error) {
	iter := ro.Query(ctx, spanner.Statement{
		SQL: `SELECT RowKey
		      FROM retcon.RowHeads
		      WHERE TableName = @tableName AND LastStepId = @stepID
		      ORDER BY RowKey ASC`,
		Params: map[string]any{"tableName": tableName, "stepID": stepID},
	})
	defer iter.Stop()

	var out []string
	for {
		row, err := iter.Next()
		if err == iterator.Done {
			return out, nil
		}
		if err != nil {
			return nil, err
		}
		var rk string
		if err := row.Columns(&rk); err != nil {
			return nil, err
		}
		out = append(out, rk)
	}
}

func loadSidecarRowHeadsForKeys(ctx context.Context, ro *spanner.ReadOnlyTransaction, tableName string, rowKeys []string) (map[string]sidecarRowHead, error) {
	out := make(map[string]sidecarRowHead, len(rowKeys))
	if len(rowKeys) == 0 {
		return out, nil
	}
	iter := ro.Query(ctx, spanner.Statement{
		SQL: `SELECT RowKey, LastStepId, LastCommitTs
		      FROM retcon.RowHeads
		      WHERE TableName = @tableName AND RowKey IN UNNEST(@rowKeys)`,
		Params: map[string]any{"tableName": tableName, "rowKeys": rowKeys},
	})
	defer iter.Stop()

	for {
		row, err := iter.Next()
		if err == iterator.Done {
			return out, nil
		}
		if err != nil {
			return nil, err
		}
		var rk string
		var h sidecarRowHead
		if err := row.Columns(&rk, &h.stepID, &h.commitTs); err != nil {
			return nil, err
		}
		h.commitTs = h.commitTs.UTC()
		out[rk] = h
	}
}

func loadAllActiveQuarantinedForTable(ctx context.Context, ro *spanner.ReadOnlyTransaction, tableName string) (map[string][]string, error) {
	return scanActiveQuarantinedByRowKey(ctx, ro, spanner.Statement{
		SQL: `SELECT RowKey, IncidentId
		      FROM retcon.QuarantinedRows
		      WHERE TableName = @tableName AND RestoredTs IS NULL
		      ORDER BY RowKey ASC, IncidentId ASC`,
		Params: map[string]any{"tableName": tableName},
	})
}

func loadActiveQuarantinedForKeys(ctx context.Context, ro *spanner.ReadOnlyTransaction, tableName string, rowKeys []string) (map[string][]string, error) {
	if len(rowKeys) == 0 {
		return map[string][]string{}, nil
	}
	return scanActiveQuarantinedByRowKey(ctx, ro, spanner.Statement{
		SQL: `SELECT RowKey, IncidentId
		      FROM retcon.QuarantinedRows
		      WHERE TableName = @tableName
		        AND RowKey IN UNNEST(@rowKeys)
		        AND RestoredTs IS NULL
		      ORDER BY RowKey ASC, IncidentId ASC`,
		Params: map[string]any{"tableName": tableName, "rowKeys": rowKeys},
	})
}

func scanActiveQuarantinedByRowKey(ctx context.Context, ro *spanner.ReadOnlyTransaction, stmt spanner.Statement) (map[string][]string, error) {
	iter := ro.Query(ctx, stmt)
	defer iter.Stop()

	out := make(map[string][]string)
	for {
		row, err := iter.Next()
		if err == iterator.Done {
			return out, nil
		}
		if err != nil {
			return nil, err
		}
		var rk, incID string
		if err := row.Columns(&rk, &incID); err != nil {
			return nil, err
		}
		out[rk] = append(out[rk], incID)
	}
}

// --- Spanner-backed lineageReader ---

type spannerLineageReader struct {
	txn *spanner.ReadOnlyTransaction
}

func (r *spannerLineageReader) GetSteps(ctx context.Context, stepIDs []string) (map[string]StepSummary, error) {
	out := make(map[string]StepSummary, len(stepIDs))
	for _, chunk := range chunkStrings(stepIDs, lineageStepChunkSize) {
		iter := r.txn.Query(ctx, spanner.Statement{
			SQL: `SELECT StepId, AgentId, RunId, TurnSeq, Kind, PrevStepId, SnapshotTs, CommitTs, Status, IncidentId, QuarantinedAt
			      FROM retcon.AgentSteps
			      WHERE StepId IN UNNEST(@stepIDs)`,
			Params: map[string]any{"stepIDs": chunk},
		})
		for {
			row, err := iter.Next()
			if err == iterator.Done {
				break
			}
			if err != nil {
				iter.Stop()
				return nil, err
			}
			st, err := scanStepSummary(row)
			if err != nil {
				iter.Stop()
				return nil, err
			}
			out[st.StepID] = st
		}
		iter.Stop()
	}
	return out, nil
}

func (r *spannerLineageReader) GetRestoredRows(ctx context.Context, incidentID string) (map[rowRef]time.Time, error) {
	iter := r.txn.Query(ctx, spanner.Statement{
		SQL: `SELECT TableName, RowKey, RestoredTs
		      FROM retcon.QuarantinedRows@{FORCE_INDEX=` + "`retcon.QuarantinedRowsByIncident`" + `}
		      WHERE IncidentId = @incidentID AND RestoredTs IS NOT NULL`,
		Params: map[string]any{"incidentID": incidentID},
	})
	defer iter.Stop()

	out := make(map[rowRef]time.Time)
	for {
		row, err := iter.Next()
		if err == iterator.Done {
			return out, nil
		}
		if err != nil {
			return nil, err
		}
		var (
			tableName  string
			rowKey     string
			restoredTs time.Time
		)
		if err := row.Columns(&tableName, &rowKey, &restoredTs); err != nil {
			return nil, err
		}
		out[rowRef{Table: tableName, RowKey: rowKey}] = restoredTs.UTC()
	}
}

func (r *spannerLineageReader) QueryOutgoingInputs(ctx context.Context, sourceStepIDs []string) ([]stepInputRecord, error) {
	var out []stepInputRecord
	for _, chunk := range chunkStrings(sourceStepIDs, lineageStepChunkSize) {
		got, err := scanStepInputRecords(ctx, r.txn, spanner.Statement{
			SQL: `SELECT SourceStepId, StepId, Kind, TableName, RowKey, SnapshotTs
			      FROM retcon.StepInputs
			      WHERE SourceStepId IN UNNEST(@stepIDs)`,
			Params: map[string]any{"stepIDs": chunk},
		})
		if err != nil {
			return nil, err
		}
		out = append(out, got...)
	}
	return out, nil
}

func (r *spannerLineageReader) QueryIncomingInputs(ctx context.Context, stepIDs []string) ([]stepInputRecord, error) {
	var out []stepInputRecord
	for _, chunk := range chunkStrings(stepIDs, lineageStepChunkSize) {
		got, err := scanStepInputRecords(ctx, r.txn, spanner.Statement{
			SQL: `SELECT SourceStepId, StepId, Kind, TableName, RowKey, SnapshotTs
			      FROM retcon.StepInputs@{FORCE_INDEX=` + "`retcon.StepInputsByStep`" + `}
			      WHERE StepId IN UNNEST(@stepIDs)`,
			Params: map[string]any{"stepIDs": chunk},
		})
		if err != nil {
			return nil, err
		}
		out = append(out, got...)
	}
	return out, nil
}

func (r *spannerLineageReader) QueryRowWritesBySteps(ctx context.Context, stepIDs []string) ([]rowWriteRecord, error) {
	var out []rowWriteRecord
	for _, chunk := range chunkStrings(stepIDs, lineageStepChunkSize) {
		got, err := scanRowWriteRecords(ctx, r.txn, spanner.Statement{
			SQL: `SELECT StepId, TableName, RowKey, Op, CommitTs
			      FROM retcon.RowWrites
			      WHERE StepId IN UNNEST(@stepIDs)`,
			Params: map[string]any{"stepIDs": chunk},
		})
		if err != nil {
			return nil, err
		}
		out = append(out, got...)
	}
	return out, nil
}

func (r *spannerLineageReader) QueryForwardRowCarry(ctx context.Context, queries []forwardRowCarryQuery) ([]stepInputRecord, error) {
	if len(queries) == 0 {
		return nil, nil
	}
	tables := make([]string, len(queries))
	keys := make([]string, len(queries))
	minTs := make([]time.Time, len(queries))
	hasUpper := make([]bool, len(queries))
	upperBounds := make([]time.Time, len(queries))
	for i, q := range queries {
		tables[i] = q.Ref.Table
		keys[i] = q.Ref.RowKey
		minTs[i] = q.MinTs
		hasUpper[i] = q.HasUpper
		if q.HasUpper {
			upperBounds[i] = q.UpperBound
		} else {
			upperBounds[i] = q.MinTs
		}
	}
	return scanStepInputRecords(ctx, r.txn, spanner.Statement{
		SQL: `WITH targets AS (
		        SELECT t AS TableName, k AS RowKey, m AS MinTs, hu AS HasUpper, u AS UpperBound
		        FROM UNNEST(@tables) AS t WITH OFFSET pos
		        JOIN UNNEST(@keys) AS k WITH OFFSET pos2 ON pos = pos2
		        JOIN UNNEST(@minTs) AS m WITH OFFSET pos3 ON pos = pos3
		        JOIN UNNEST(@hasUpper) AS hu WITH OFFSET pos4 ON pos = pos4
		        JOIN UNNEST(@upperBounds) AS u WITH OFFSET pos5 ON pos = pos5
		      )
		      SELECT si.SourceStepId, si.StepId, si.Kind, si.TableName, si.RowKey, si.SnapshotTs
		      FROM targets AS r
		      JOIN@{JOIN_METHOD=APPLY_JOIN} retcon.StepInputs@{FORCE_INDEX=` + "`retcon.StepInputsByRow`" + `} AS si
		        ON si.TableName = r.TableName
		       AND si.RowKey = r.RowKey
		       AND si.SnapshotTs >= r.MinTs
		       AND (NOT r.HasUpper OR si.SnapshotTs < r.UpperBound)
		      WHERE si.Kind = @kind`,
		Params: map[string]any{
			"tables":      tables,
			"keys":        keys,
			"minTs":       minTs,
			"hasUpper":    hasUpper,
			"upperBounds": upperBounds,
			"kind":        store.InputKindRead,
		},
	})
}

func (r *spannerLineageReader) QueryUpstreamRowCarry(ctx context.Context, queries []upstreamRowCarryQuery) ([]rowWriteRecord, error) {
	if len(queries) == 0 {
		return nil, nil
	}
	tables := make([]string, len(queries))
	keys := make([]string, len(queries))
	maxTs := make([]time.Time, len(queries))
	hasLower := make([]bool, len(queries))
	lowerBounds := make([]time.Time, len(queries))
	for i, q := range queries {
		tables[i] = q.Ref.Table
		keys[i] = q.Ref.RowKey
		maxTs[i] = q.MaxTs
		hasLower[i] = q.HasLower
		if q.HasLower {
			lowerBounds[i] = q.LowerBound
		} else {
			lowerBounds[i] = q.MaxTs
		}
	}
	return scanRowWriteRecords(ctx, r.txn, spanner.Statement{
		SQL: `WITH targets AS (
		        SELECT t AS TableName, k AS RowKey, m AS MaxTs, hl AS HasLower, l AS LowerBound
		        FROM UNNEST(@tables) AS t WITH OFFSET pos
		        JOIN UNNEST(@keys) AS k WITH OFFSET pos2 ON pos = pos2
		        JOIN UNNEST(@maxTs) AS m WITH OFFSET pos3 ON pos = pos3
		        JOIN UNNEST(@hasLower) AS hl WITH OFFSET pos4 ON pos = pos4
		        JOIN UNNEST(@lowerBounds) AS l WITH OFFSET pos5 ON pos = pos5
		      )
		      SELECT rw.StepId, rw.TableName, rw.RowKey, rw.Op, rw.CommitTs
		      FROM targets AS r
		      JOIN@{JOIN_METHOD=APPLY_JOIN} retcon.RowWrites@{FORCE_INDEX=` + "`retcon.RowWritesByRow`" + `} AS rw
		        ON rw.TableName = r.TableName
		       AND rw.RowKey = r.RowKey
		       AND rw.CommitTs <= r.MaxTs
		       AND (NOT r.HasLower OR rw.CommitTs > r.LowerBound)`,
		Params: map[string]any{
			"tables":      tables,
			"keys":        keys,
			"maxTs":       maxTs,
			"hasLower":    hasLower,
			"lowerBounds": lowerBounds,
		},
	})
}

func (r *spannerLineageReader) QueryActiveQuarantinedRows(ctx context.Context, refs []rowRef) (map[rowRef]string, error) {
	out := make(map[rowRef]string)
	if len(refs) == 0 {
		return out, nil
	}
	tables := make([]string, len(refs))
	keys := make([]string, len(refs))
	for i, ref := range refs {
		tables[i] = ref.Table
		keys[i] = ref.RowKey
	}
	iter := r.txn.Query(ctx, spanner.Statement{
		SQL: `WITH targets AS (
		        SELECT t AS TableName, k AS RowKey
		        FROM UNNEST(@tables) AS t WITH OFFSET pos
		        JOIN UNNEST(@keys) AS k WITH OFFSET pos2 ON pos = pos2
		      )
		      SELECT q.TableName, q.RowKey, q.IncidentId
		      FROM targets AS r
		      JOIN@{JOIN_METHOD=APPLY_JOIN} retcon.QuarantinedRows AS q
		        ON q.TableName = r.TableName
		       AND q.RowKey = r.RowKey
		      WHERE q.RestoredTs IS NULL`,
		Params: map[string]any{"tables": tables, "keys": keys},
	})
	defer iter.Stop()

	for {
		row, err := iter.Next()
		if err == iterator.Done {
			return out, nil
		}
		if err != nil {
			return nil, err
		}
		var tableName, rowKey, incID string
		if err := row.Columns(&tableName, &rowKey, &incID); err != nil {
			return nil, err
		}
		ref := rowRef{Table: tableName, RowKey: rowKey}
		if cur, ok := out[ref]; !ok || incID < cur {
			out[ref] = incID
		}
	}
}

func (r *spannerLineageReader) QueryHandoffsBySteps(ctx context.Context, stepIDs []string) ([]HandoffSummary, error) {
	return queryHandoffs(ctx, r.txn, spanner.Statement{
		SQL: `SELECT HandoffId, StepId, ToAgent, Payload, Status, ConsumedByStepId, ReplayOf, IncidentId, CreatedAt
		      FROM retcon.Handoffs@{FORCE_INDEX=` + "`retcon.HandoffsByStep`" + `}
		      WHERE StepId IN UNNEST(@stepIDs)`,
		Params: map[string]any{"stepIDs": stepIDs},
	})
}

func (r *spannerLineageReader) QueryActionsBySteps(ctx context.Context, stepIDs []string) ([]ActionSummary, error) {
	return queryActions(ctx, r.txn, spanner.Statement{
		SQL: `SELECT ActionId, StepId, ActionType, Payload, Status, HoldUntil, SendingAt, SentAt, IncidentId, CreatedAt
		      FROM retcon.Actions@{FORCE_INDEX=` + "`retcon.ActionsByStep`" + `}
		      WHERE StepId IN UNNEST(@stepIDs)`,
		Params: map[string]any{"stepIDs": stepIDs},
	})
}

func scanStepInputRecords(ctx context.Context, ro *spanner.ReadOnlyTransaction, stmt spanner.Statement) ([]stepInputRecord, error) {
	iter := ro.Query(ctx, stmt)
	defer iter.Stop()

	var out []stepInputRecord
	for {
		row, err := iter.Next()
		if err == iterator.Done {
			return out, nil
		}
		if err != nil {
			return nil, err
		}
		var rec stepInputRecord
		if err := row.Columns(&rec.SourceStepID, &rec.StepID, &rec.Kind, &rec.Table, &rec.RowKey, &rec.SnapshotTs); err != nil {
			return nil, err
		}
		rec.SnapshotTs = rec.SnapshotTs.UTC()
		out = append(out, rec)
	}
}

func scanRowWriteRecords(ctx context.Context, ro *spanner.ReadOnlyTransaction, stmt spanner.Statement) ([]rowWriteRecord, error) {
	iter := ro.Query(ctx, stmt)
	defer iter.Stop()

	var out []rowWriteRecord
	for {
		row, err := iter.Next()
		if err == iterator.Done {
			return out, nil
		}
		if err != nil {
			return nil, err
		}
		var rec rowWriteRecord
		if err := row.Columns(&rec.StepID, &rec.Table, &rec.RowKey, &rec.Op, &rec.CommitTs); err != nil {
			return nil, err
		}
		rec.CommitTs = rec.CommitTs.UTC()
		out = append(out, rec)
	}
}
