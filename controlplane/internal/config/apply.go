package config

import (
	"context"
	"fmt"
	"slices"
	"sort"
	"strings"

	"cloud.google.com/go/spanner"
	"google.golang.org/api/iterator"

	"github.com/KiarashAhmadi/spanner-swarm-retcon/controlplane/internal/attach"
	"github.com/KiarashAhmadi/spanner-swarm-retcon/controlplane/internal/migrate"
	"github.com/KiarashAhmadi/spanner-swarm-retcon/controlplane/internal/store"
)

var coreRecoveryTables = []string{
	store.TableActions,
	store.TableIncidents,
	store.TableQuarantinedRows,
	store.TableReviewItems,
}

// ApplyPlan captures the complete DDL and metadata changes required to
// reconcile one Spanner database against its DatabaseConfig entry.
type ApplyPlan struct {
	DatabaseID         string
	Project            string
	Instance           string
	Database           string
	DDL                []string
	DDLBatches         [][]string
	Metadata           *MetadataDiff
	CompensableActions map[string]int64
	Warnings           []string
}

// IsNoop reports whether applying this plan performs zero DDL and zero metadata changes.
func (p *ApplyPlan) IsNoop() bool {
	return p == nil || (len(p.DDL) == 0 && p.Metadata.IsEmpty())
}

// DatabaseSnapshot holds live Spanner state read in one strong ReadOnlyTransaction
// before planning `retcon apply`.
type DatabaseSnapshot struct {
	Metadata     *MetadataState
	Views        map[string]string
	TableColumns map[string][]string // canonical table -> non-tracking column names in ordinal order
}

// BuildApplyPlan computes the deterministic, idempotent DDL and metadata plan
// for one database offline from an InspectReport, current database snapshot,
// and DatabaseConfig.
func BuildApplyPlan(
	report *attach.InspectReport,
	snap *DatabaseSnapshot,
	db *DatabaseConfig,
	prune bool,
) (*ApplyPlan, error) {
	if report == nil {
		return nil, fmt.Errorf("config apply: inspect report is required")
	}
	if db == nil {
		return nil, fmt.Errorf("config apply: database config is required")
	}
	if snap == nil {
		snap = &DatabaseSnapshot{
			Metadata:     NewMetadataState(),
			Views:        map[string]string{},
			TableColumns: map[string][]string{},
		}
	}

	desiredMeta, err := DesiredMetadata(db)
	if err != nil {
		return nil, fmt.Errorf("config apply: %w", err)
	}
	metaDiff := DiffMetadata(snap.Metadata, desiredMeta, prune)

	plan := &ApplyPlan{
		DatabaseID:         db.ID,
		Project:            db.Project,
		Instance:           db.Instance,
		Database:           db.Database,
		DDL:                []string{},
		Metadata:           metaDiff,
		CompensableActions: map[string]int64{},
		Warnings:           append([]string(nil), report.Warnings...),
	}

	var (
		inlineTables  []string
		sidecarTables []string
		cleanViewTbls []string
	)
	for _, t := range db.Tables {
		if t.Tracking == store.TrackingModeSidecar {
			sidecarTables = append(sidecarTables, t.Name)
		} else {
			inlineTables = append(inlineTables, t.Name)
		}
		if t.CleanView {
			cleanViewTbls = append(cleanViewTbls, t.Name)
		}
	}

	// 1. Build core / column / retention DDL via attach planner.
	// Handle pure-inline, pure-sidecar, mixed inline+sidecar, and empty table lists.
	var baseDDL []string
	seenDDL := make(map[string]bool)
	appendUniqueDDL := func(stmts []string) {
		for _, s := range stmts {
			if isChangeStreamStmt(s) {
				continue
			}
			if !seenDDL[s] {
				seenDDL[s] = true
				baseDDL = append(baseDDL, s)
			}
		}
	}
	appendUniqueWarnings := func(ws []string) {
		existing := make(map[string]bool, len(plan.Warnings))
		for _, w := range plan.Warnings {
			existing[w] = true
		}
		for _, w := range ws {
			if !existing[w] {
				existing[w] = true
				plan.Warnings = append(plan.Warnings, w)
			}
		}
	}

	if len(inlineTables) == 0 && len(sidecarTables) == 0 && report.Retcon.SchemaExists {
		up, err := attach.BuildUpgradePlan(report, attach.UpgradeOptions{DatabaseID: db.Database})
		if err != nil {
			return nil, fmt.Errorf("config apply (%s): %w", db.ID, err)
		}
		appendUniqueDDL(up.DDL)
		appendUniqueWarnings(up.Warnings)
	}
	if len(inlineTables) > 0 {
		ap, err := attach.BuildAttachPlan(report, attach.AttachOptions{
			DatabaseID:    db.Database,
			Tables:        inlineTables,
			Mode:          "inline",
			HiddenColumns: db.HiddenColumns,
			Retention:     db.Retention,
			StreamName:    db.Stream,
		})
		if err != nil {
			return nil, fmt.Errorf("config apply (%s): %w", db.ID, err)
		}
		appendUniqueDDL(ap.DDL)
		appendUniqueWarnings(ap.Warnings)
	}
	if len(sidecarTables) > 0 {
		ap, err := attach.BuildAttachPlan(report, attach.AttachOptions{
			DatabaseID:    db.Database,
			Tables:        sidecarTables,
			Mode:          "sidecar",
			HiddenColumns: db.HiddenColumns,
			Retention:     db.Retention,
			StreamName:    db.Stream,
		})
		if err != nil {
			return nil, fmt.Errorf("config apply (%s): %w", db.ID, err)
		}
		appendUniqueDDL(ap.DDL)
		appendUniqueWarnings(ap.Warnings)
	}

	// 2. Unified change stream DDL across inline + sidecar + existing tracked tables
	// (respecting --prune removals).
	if len(db.Tables) > 0 || (prune && len(metaDiff.TrackedDeletes) > 0) {
		prunedSet := make(map[string]bool, len(metaDiff.TrackedDeletes))
		for _, name := range metaDiff.TrackedDeletes {
			prunedSet[name] = true
		}
		watchSet := make(map[string]bool)
		for _, ct := range coreRecoveryTables {
			watchSet[ct] = true
		}
		for _, tr := range report.Tables {
			if tr.TrackingMode != attach.TrackingModeNone && tr.TrackingMode != "" && !prunedSet[tr.Name] {
				watchSet[tr.Name] = true
			}
		}
		for _, t := range db.Tables {
			watchSet[t.Name] = true
		}
		wantWatched := sortedBoolKeys(watchSet)

		curWatched := slices.Clone(report.Retcon.WatchedTables)
		sort.Strings(curWatched)

		streamRetention := db.Retention
		if reqRet, err := attach.ParseRetentionDuration(db.Retention); err == nil && reqRet > attach.MaxChangeStreamRetention {
			streamRetention = "7d"
		}

		if !report.Retcon.StreamExists {
			if len(db.Tables) > 0 {
				baseDDL = append(baseDDL, fmt.Sprintf(
					"CREATE CHANGE STREAM %s FOR %s OPTIONS (retention_period = '%s', value_capture_type = 'NEW_ROW_AND_OLD_VALUES')",
					db.Stream, strings.Join(wantWatched, ", "), streamRetention,
				))
			}
		} else if !slices.Equal(curWatched, wantWatched) {
			baseDDL = append(baseDDL, fmt.Sprintf(
				"ALTER CHANGE STREAM %s SET FOR %s",
				db.Stream, strings.Join(wantWatched, ", "),
			))
		}
	}

	if len(baseDDL) > 0 {
		plan.DDLBatches = append(plan.DDLBatches, baseDDL)
		plan.DDL = append(plan.DDL, baseDDL...)
	}

	// 3. Optional <Table>_Clean views (in a separate DDL batch after core tables exist).
	var viewDDL []string
	sort.Strings(cleanViewTbls)
	for _, tblName := range cleanViewTbls {
		tr, ok := report.TableByName(tblName)
		if !ok {
			return nil, fmt.Errorf("config apply (%s): clean_view table %q not found", db.ID, tblName)
		}
		cols := snap.TableColumns[tblName]
		viewName, body, fullDDL, err := buildCleanViewSQL(tr, cols)
		if err != nil {
			return nil, fmt.Errorf("config apply (%s): clean_view %q: %w", db.ID, tblName, err)
		}
		curBody, exists := snap.Views[viewName]
		if !exists || normalizeSQLWhitespace(curBody) != normalizeSQLWhitespace(body) {
			viewDDL = append(viewDDL, fullDDL)
		}
	}
	if len(viewDDL) > 0 {
		plan.DDLBatches = append(plan.DDLBatches, viewDDL)
		plan.DDL = append(plan.DDL, viewDDL...)
	}

	return plan, nil
}

// buildCleanViewSQL constructs the `<Table>_Clean` view SQL hiding rows with an
// open quarantine interval in retcon.QuarantinedRows. Cloud Spanner views run
// in strict name resolution mode and reject `SELECT t.*`, so non-tracking
// columns are selected explicitly (verified on real Spanner).
func buildCleanViewSQL(tr attach.TableReport, columns []string) (viewName, selectBody, fullDDL string, err error) {
	if len(tr.PrimaryKeys) == 0 {
		return "", "", "", fmt.Errorf("table %q has no primary key", tr.Name)
	}
	if len(columns) == 0 {
		return "", "", "", fmt.Errorf("table %q has no selectable non-tracking columns", tr.Name)
	}
	viewName = tr.Name + "_Clean"
	quotedView, err := store.QuoteTableName(viewName)
	if err != nil {
		return "", "", "", err
	}
	quotedTable, err := store.QuoteTableName(tr.Name)
	if err != nil {
		return "", "", "", err
	}

	selectCols := make([]string, 0, len(columns))
	for _, col := range columns {
		if col == store.ColRetconStepID || col == store.ColRetconCommitTs {
			continue
		}
		qc, err := store.QuoteIdent(col)
		if err != nil {
			return "", "", "", err
		}
		selectCols = append(selectCols, "t."+qc)
	}
	if len(selectCols) == 0 {
		return "", "", "", fmt.Errorf("table %q has no selectable non-tracking columns", tr.Name)
	}

	preds := make([]string, 0, len(tr.PrimaryKeys)+2)
	preds = append(preds, fmt.Sprintf("q.TableName = '%s'", tr.Name))
	preds = append(preds, "q.RestoredTs IS NULL")
	for i, pk := range tr.PrimaryKeys {
		quotedCol, err := store.QuoteIdent(pk.Name)
		if err != nil {
			return "", "", "", err
		}
		var lhs string
		switch pk.BaseType {
		case "BYTES":
			lhs = fmt.Sprintf("TO_BASE64(t.%s)", quotedCol)
		case "TIMESTAMP":
			lhs = fmt.Sprintf("FORMAT_TIMESTAMP('%%Y-%%m-%%dT%%H:%%M:%%E*SZ', t.%s, 'UTC')", quotedCol)
		case "BOOL":
			lhs = fmt.Sprintf("CASE WHEN t.%s THEN 'true' ELSE 'false' END", quotedCol)
		case "UUID":
			lhs = fmt.Sprintf("LOWER(CAST(t.%s AS STRING))", quotedCol)
		case "STRING":
			lhs = fmt.Sprintf("t.%s", quotedCol)
		default:
			lhs = fmt.Sprintf("CAST(t.%s AS STRING)", quotedCol)
		}
		preds = append(preds, fmt.Sprintf("%s = JSON_VALUE(PARSE_JSON(q.RowKey), '$[%d]')", lhs, i))
	}

	selectBody = fmt.Sprintf(
		"SELECT %s FROM %s AS t WHERE NOT EXISTS (SELECT 1 FROM %s AS q WHERE %s)",
		strings.Join(selectCols, ", "), quotedTable, store.TableQuarantinedRows, strings.Join(preds, " AND "),
	)
	fullDDL = fmt.Sprintf("CREATE OR REPLACE VIEW %s SQL SECURITY INVOKER AS %s", quotedView, selectBody)
	return viewName, selectBody, fullDDL, nil
}

func normalizeSQLWhitespace(s string) string {
	return strings.Join(strings.Fields(strings.TrimSuffix(strings.TrimSpace(s), ";")), " ")
}

func isChangeStreamStmt(stmt string) bool {
	u := strings.ToUpper(strings.TrimSpace(stmt))
	return strings.HasPrefix(u, "CREATE CHANGE STREAM ") || strings.HasPrefix(u, "ALTER CHANGE STREAM ")
}

func sortedBoolKeys(m map[string]bool) []string {
	out := make([]string, 0, len(m))
	for k := range m {
		out = append(out, k)
	}
	sort.Strings(out)
	return out
}

// ReadDatabaseState reads current metadata table rows, existing view
// definitions, and customer table non-tracking column lists from Spanner using
// a single strong ReadOnlyTransaction. Missing retcon.* tables or pre-upgrade
// columns are handled gracefully.
func ReadDatabaseState(
	ctx context.Context,
	client *spanner.Client,
	report *attach.InspectReport,
) (*DatabaseSnapshot, error) {
	snap := &DatabaseSnapshot{
		Metadata:     NewMetadataState(),
		Views:        make(map[string]string),
		TableColumns: make(map[string][]string),
	}
	state := snap.Metadata
	views := snap.Views

	if client == nil || report == nil {
		return snap, nil
	}

	ro := client.ReadOnlyTransaction().WithTimestampBound(spanner.StrongRead())
	defer ro.Close()

	// Discover existing retcon.* columns so pre-upgrade DBs do not fail querying new columns.
	retconCols, err := readRetconColumns(ctx, ro)
	if err != nil {
		return nil, err
	}

	// Read customer base-table non-tracking columns in ordinal order (for clean views).
	cIter := ro.Query(ctx, spanner.Statement{
		SQL: `SELECT c.TABLE_SCHEMA, c.TABLE_NAME, c.COLUMN_NAME
		      FROM INFORMATION_SCHEMA.COLUMNS AS c
		      JOIN INFORMATION_SCHEMA.TABLES AS t
		        ON c.TABLE_SCHEMA = t.TABLE_SCHEMA AND c.TABLE_NAME = t.TABLE_NAME
		      WHERE t.TABLE_TYPE = 'BASE TABLE'
		        AND c.TABLE_SCHEMA NOT IN ('INFORMATION_SCHEMA', 'SPANNER_SYS', 'retcon')
		      ORDER BY c.TABLE_SCHEMA, c.TABLE_NAME, c.ORDINAL_POSITION`,
	})
	defer cIter.Stop()
	for {
		row, err := cIter.Next()
		if err == iterator.Done {
			break
		}
		if err != nil {
			return nil, fmt.Errorf("read customer columns: %w", err)
		}
		var schema, tbl, col string
		if err := row.Columns(&schema, &tbl, &col); err != nil {
			return nil, fmt.Errorf("scan customer column: %w", err)
		}
		if col == store.ColRetconStepID || col == store.ColRetconCommitTs {
			continue
		}
		canon := store.CanonicalTableName(schema, tbl)
		snap.TableColumns[canon] = append(snap.TableColumns[canon], col)
	}

	// Read existing views from INFORMATION_SCHEMA.VIEWS.
	vIter := ro.Query(ctx, spanner.Statement{
		SQL: `SELECT TABLE_SCHEMA, TABLE_NAME, VIEW_DEFINITION
		      FROM INFORMATION_SCHEMA.VIEWS
		      WHERE TABLE_SCHEMA NOT IN ('INFORMATION_SCHEMA', 'SPANNER_SYS', 'retcon')`,
	})
	defer vIter.Stop()
	for {
		row, err := vIter.Next()
		if err == iterator.Done {
			break
		}
		if err != nil {
			return nil, fmt.Errorf("read views: %w", err)
		}
		var schema, name, def string
		if err := row.Columns(&schema, &name, &def); err != nil {
			return nil, fmt.Errorf("scan view: %w", err)
		}
		views[store.CanonicalTableName(schema, name)] = def
	}

	// 1. retcon.TrackedTables
	if cols := retconCols[store.TableTrackedTables]; len(cols) > 0 {
		iter := ro.Query(ctx, spanner.Statement{
			SQL: `SELECT TableName, TrackingMode FROM ` + store.TableTrackedTables,
		})
		defer iter.Stop()
		for {
			row, err := iter.Next()
			if err == iterator.Done {
				break
			}
			if err != nil {
				return nil, fmt.Errorf("read %s: %w", store.TableTrackedTables, err)
			}
			var tbl, mode string
			if err := row.Columns(&tbl, &mode); err != nil {
				return nil, fmt.Errorf("scan %s: %w", store.TableTrackedTables, err)
			}
			state.TrackedTables[tbl] = TrackedTableRow{TableName: tbl, TrackingMode: mode}
		}
	}

	// 2. retcon.TablePolicies
	if cols := retconCols[store.TableTablePolicies]; len(cols) > 0 {
		iter := ro.Query(ctx, spanner.Statement{
			SQL: `SELECT TableName, Policy, DeltaColumns, ReversalConfig FROM ` + store.TableTablePolicies,
		})
		defer iter.Stop()
		for {
			row, err := iter.Next()
			if err == iterator.Done {
				break
			}
			if err != nil {
				return nil, fmt.Errorf("read %s: %w", store.TableTablePolicies, err)
			}
			var (
				tbl      string
				policy   string
				deltas   []string
				reversal spanner.NullJSON
			)
			if err := row.Columns(&tbl, &policy, &deltas, &reversal); err != nil {
				return nil, fmt.Errorf("scan %s: %w", store.TableTablePolicies, err)
			}
			revStr, err := nullJSONToCanonical(reversal)
			if err != nil {
				return nil, fmt.Errorf("normalize %s.ReversalConfig (%s): %w", store.TableTablePolicies, tbl, err)
			}
			state.TablePolicies[tbl] = TablePolicyRow{
				TableName:      tbl,
				Policy:         policy,
				DeltaColumns:   deltas,
				ReversalConfig: revStr,
			}
		}
	}

	// 3. retcon.EscrowPolicies (supports both M6 3-col and M7 8-col schema)
	if cols := retconCols[store.TableEscrowPolicies]; len(cols) > 0 {
		hasM7Cols := cols["SinkType"] && cols["SinkConfig"] && cols["CompensationSinkType"] && cols["CompensationSinkConfig"] && cols["HoldRules"]
		if hasM7Cols {
			iter := ro.Query(ctx, spanner.Statement{
				SQL: `SELECT ActionType, RiskTier, HoldSeconds, SinkType, SinkConfig,
				             CompensationSinkType, CompensationSinkConfig, HoldRules
				      FROM ` + store.TableEscrowPolicies,
			})
			defer iter.Stop()
			for {
				row, err := iter.Next()
				if err == iterator.Done {
					break
				}
				if err != nil {
					return nil, fmt.Errorf("read %s: %w", store.TableEscrowPolicies, err)
				}
				var (
					actionType, riskTier string
					holdSeconds          int64
					sinkType, compType   spanner.NullString
					sinkCfg, compCfg     spanner.NullJSON
					holdRules            spanner.NullJSON
				)
				if err := row.Columns(&actionType, &riskTier, &holdSeconds, &sinkType, &sinkCfg, &compType, &compCfg, &holdRules); err != nil {
					return nil, fmt.Errorf("scan %s: %w", store.TableEscrowPolicies, err)
				}
				sc, err := nullJSONToCanonical(sinkCfg)
				if err != nil {
					return nil, fmt.Errorf("normalize %s.SinkConfig (%s): %w", store.TableEscrowPolicies, actionType, err)
				}
				cc, err := nullJSONToCanonical(compCfg)
				if err != nil {
					return nil, fmt.Errorf("normalize %s.CompensationSinkConfig (%s): %w", store.TableEscrowPolicies, actionType, err)
				}
				hr, err := nullJSONToCanonical(holdRules)
				if err != nil {
					return nil, fmt.Errorf("normalize %s.HoldRules (%s): %w", store.TableEscrowPolicies, actionType, err)
				}
				state.EscrowPolicies[actionType] = EscrowPolicyRow{
					ActionType:             actionType,
					RiskTier:               riskTier,
					HoldSeconds:            holdSeconds,
					SinkType:               nullStringVal(sinkType),
					SinkConfig:             sc,
					CompensationSinkType:   nullStringVal(compType),
					CompensationSinkConfig: cc,
					HoldRules:              hr,
				}
			}
		} else {
			iter := ro.Query(ctx, spanner.Statement{
				SQL: `SELECT ActionType, RiskTier, HoldSeconds FROM ` + store.TableEscrowPolicies,
			})
			defer iter.Stop()
			for {
				row, err := iter.Next()
				if err == iterator.Done {
					break
				}
				if err != nil {
					return nil, fmt.Errorf("read %s: %w", store.TableEscrowPolicies, err)
				}
				var actionType, riskTier string
				var holdSeconds int64
				if err := row.Columns(&actionType, &riskTier, &holdSeconds); err != nil {
					return nil, fmt.Errorf("scan %s: %w", store.TableEscrowPolicies, err)
				}
				state.EscrowPolicies[actionType] = EscrowPolicyRow{
					ActionType:  actionType,
					RiskTier:    riskTier,
					HoldSeconds: holdSeconds,
				}
			}
		}
	}

	// 4. retcon.DriftRules
	if cols := retconCols[store.TableDriftRules]; len(cols) > 0 {
		iter := ro.Query(ctx, spanner.Statement{
			SQL: `SELECT TableName, TransactionTag, Disposition FROM ` + store.TableDriftRules,
		})
		defer iter.Stop()
		for {
			row, err := iter.Next()
			if err == iterator.Done {
				break
			}
			if err != nil {
				return nil, fmt.Errorf("read %s: %w", store.TableDriftRules, err)
			}
			var tbl, tag, disp string
			if err := row.Columns(&tbl, &tag, &disp); err != nil {
				return nil, fmt.Errorf("scan %s: %w", store.TableDriftRules, err)
			}
			k := DriftRuleKey{TableName: tbl, TransactionTag: tag}
			state.DriftRules[k] = DriftRuleRow{
				TableName:      tbl,
				TransactionTag: tag,
				Disposition:    disp,
			}
		}
	}

	// 5. retcon.GuardRules
	if cols := retconCols[store.TableGuardRules]; len(cols) > 0 {
		iter := ro.Query(ctx, spanner.Statement{
			SQL: `SELECT RuleName, Query, IntervalSeconds, Mode, AlertChannels, Enabled FROM ` + store.TableGuardRules,
		})
		defer iter.Stop()
		for {
			row, err := iter.Next()
			if err == iterator.Done {
				break
			}
			if err != nil {
				return nil, fmt.Errorf("read %s: %w", store.TableGuardRules, err)
			}
			var (
				name, query, mode string
				intervalSec       int64
				channels          []string
				enabled           bool
			)
			if err := row.Columns(&name, &query, &intervalSec, &mode, &channels, &enabled); err != nil {
				return nil, fmt.Errorf("scan %s: %w", store.TableGuardRules, err)
			}
			state.GuardRules[name] = GuardRuleRow{
				RuleName:        name,
				Query:           query,
				IntervalSeconds: intervalSec,
				Mode:            mode,
				AlertChannels:   channels,
				Enabled:         enabled,
			}
		}
	}

	// 6. retcon.NamedQueries
	if cols := retconCols[store.TableNamedQueries]; len(cols) > 0 {
		iter := ro.Query(ctx, spanner.Statement{
			SQL: `SELECT QueryName, Description, Statement, Params, Sources, MaxRows, Enabled FROM ` + store.TableNamedQueries,
		})
		defer iter.Stop()
		for {
			row, err := iter.Next()
			if err == iterator.Done {
				break
			}
			if err != nil {
				return nil, fmt.Errorf("read %s: %w", store.TableNamedQueries, err)
			}
			var (
				name, stmt      string
				desc            spanner.NullString
				params, sources spanner.NullJSON
				maxRows         int64
				enabled         bool
			)
			if err := row.Columns(&name, &desc, &stmt, &params, &sources, &maxRows, &enabled); err != nil {
				return nil, fmt.Errorf("scan %s: %w", store.TableNamedQueries, err)
			}
			paramsStr, err := nullJSONToCanonical(params)
			if err != nil {
				return nil, fmt.Errorf("normalize %s.Params (%s): %w", store.TableNamedQueries, name, err)
			}
			sourcesStr, err := nullJSONToCanonical(sources)
			if err != nil {
				return nil, fmt.Errorf("normalize %s.Sources (%s): %w", store.TableNamedQueries, name, err)
			}
			state.NamedQueries[name] = NamedQueryRow{
				QueryName:   name,
				Description: nullStringVal(desc),
				Statement:   stmt,
				ParamsJSON:  paramsStr,
				SourcesJSON: sourcesStr,
				MaxRows:     maxRows,
				Enabled:     enabled,
			}
		}
	}

	return snap, nil
}

// CountCompensableActions counts existing COMPENSATION_REQUIRED actions with
// SentAt IS NOT NULL (and CompensationSentAt IS NULL when the column exists)
// for action types newly receiving a compensation sink.
func CountCompensableActions(
	ctx context.Context,
	client *spanner.Client,
	actionTypes []string,
) (map[string]int64, error) {
	counts := make(map[string]int64)
	if client == nil || len(actionTypes) == 0 {
		return counts, nil
	}

	ro := client.ReadOnlyTransaction().WithTimestampBound(spanner.StrongRead())
	defer ro.Close()

	retconCols, err := readRetconColumns(ctx, ro)
	if err != nil {
		return nil, err
	}
	actionCols := retconCols[store.TableActions]
	if len(actionCols) == 0 {
		return counts, nil
	}

	sql := `SELECT ActionType, COUNT(*)
	        FROM ` + store.TableActions + `
	        WHERE Status = @status
	          AND SentAt IS NOT NULL
	          AND ActionType IN UNNEST(@types)`
	if actionCols["CompensationSentAt"] {
		sql += ` AND CompensationSentAt IS NULL`
	}
	sql += ` GROUP BY ActionType`

	iter := ro.Query(ctx, spanner.Statement{
		SQL: sql,
		Params: map[string]any{
			"status": store.ActionStatusCompensationRequired,
			"types":  actionTypes,
		},
	})
	defer iter.Stop()
	for {
		row, err := iter.Next()
		if err == iterator.Done {
			break
		}
		if err != nil {
			return nil, fmt.Errorf("count compensable actions: %w", err)
		}
		var actionType string
		var n int64
		if err := row.Columns(&actionType, &n); err != nil {
			return nil, fmt.Errorf("scan compensable action count: %w", err)
		}
		if n > 0 {
			counts[actionType] = n
		}
	}
	return counts, nil
}

func readRetconColumns(ctx context.Context, ro *spanner.ReadOnlyTransaction) (map[string]map[string]bool, error) {
	out := make(map[string]map[string]bool)
	iter := ro.Query(ctx, spanner.Statement{
		SQL: `SELECT TABLE_SCHEMA, TABLE_NAME, COLUMN_NAME
		      FROM INFORMATION_SCHEMA.COLUMNS
		      WHERE TABLE_SCHEMA = 'retcon'`,
	})
	defer iter.Stop()
	for {
		row, err := iter.Next()
		if err == iterator.Done {
			return out, nil
		}
		if err != nil {
			return nil, fmt.Errorf("read retcon columns: %w", err)
		}
		var schema, tbl, col string
		if err := row.Columns(&schema, &tbl, &col); err != nil {
			return nil, fmt.Errorf("scan retcon column: %w", err)
		}
		canon := store.CanonicalTableName(schema, tbl)
		if out[canon] == nil {
			out[canon] = make(map[string]bool)
		}
		out[canon][col] = true
	}
}

// ApplyDatabasePlan executes all DDL batches followed by one atomic metadata
// transaction against Spanner.
func ApplyDatabasePlan(ctx context.Context, plan *ApplyPlan) error {
	if plan == nil || plan.IsNoop() {
		return nil
	}

	batches := plan.DDLBatches
	if len(batches) == 0 && len(plan.DDL) > 0 {
		batches = [][]string{plan.DDL}
	}
	for _, batch := range batches {
		if len(batch) == 0 {
			continue
		}
		if err := migrate.UpdateDatabaseDDL(ctx, plan.Project, plan.Instance, plan.Database, batch); err != nil {
			return fmt.Errorf("apply ddl (%s): %w", plan.DatabaseID, err)
		}
	}

	if plan.Metadata == nil || plan.Metadata.IsEmpty() {
		return nil
	}

	dbName := fmt.Sprintf("projects/%s/instances/%s/databases/%s", plan.Project, plan.Instance, plan.Database)
	client, err := spanner.NewClient(ctx, dbName)
	if err != nil {
		return fmt.Errorf("apply metadata open client (%s): %w", plan.DatabaseID, err)
	}
	defer client.Close()

	return ApplyMetadataDiff(ctx, client, plan.Metadata)
}

// ApplyMetadataDiff writes all metadata row upserts, inserts, updates, and
// deletes in a single Cloud Spanner ReadWriteTransaction.
func ApplyMetadataDiff(ctx context.Context, client *spanner.Client, diff *MetadataDiff) error {
	if diff == nil || diff.IsEmpty() {
		return nil
	}
	muts, err := buildMetadataMutations(diff)
	if err != nil {
		return err
	}
	if len(muts) == 0 {
		return nil
	}
	_, err = client.ReadWriteTransaction(ctx, func(_ context.Context, txn *spanner.ReadWriteTransaction) error {
		return txn.BufferWrite(muts)
	})
	if err != nil {
		return fmt.Errorf("apply metadata transaction: %w", err)
	}
	return nil
}

func buildMetadataMutations(diff *MetadataDiff) ([]*spanner.Mutation, error) {
	var muts []*spanner.Mutation

	// 1. retcon.TrackedTables
	for _, u := range diff.TrackedUpserts {
		muts = append(muts, spanner.InsertOrUpdateMap(store.TableTrackedTables, map[string]any{
			"TableName":    u.TableName,
			"TrackingMode": u.TrackingMode,
			"AttachedAt":   spanner.CommitTimestamp,
		}))
	}
	if len(diff.TrackedDeletes) > 0 {
		keys := make([]spanner.KeySet, len(diff.TrackedDeletes))
		for i, k := range diff.TrackedDeletes {
			keys[i] = spanner.Key{k}
		}
		muts = append(muts, spanner.Delete(store.TableTrackedTables, spanner.KeySets(keys...)))
	}

	// 2. retcon.TablePolicies
	for _, u := range diff.PolicyUpserts {
		revJSON, err := canonicalToNullJSON(u.ReversalConfig)
		if err != nil {
			return nil, fmt.Errorf("encode TablePolicies.ReversalConfig (%s): %w", u.TableName, err)
		}
		muts = append(muts, spanner.InsertOrUpdateMap(store.TableTablePolicies, map[string]any{
			"TableName":      u.TableName,
			"Policy":         u.Policy,
			"DeltaColumns":   u.DeltaColumns,
			"ReversalConfig": revJSON,
			"UpdatedAt":      spanner.CommitTimestamp,
		}))
	}
	if len(diff.PolicyDeletes) > 0 {
		keys := make([]spanner.KeySet, len(diff.PolicyDeletes))
		for i, k := range diff.PolicyDeletes {
			keys[i] = spanner.Key{k}
		}
		muts = append(muts, spanner.Delete(store.TableTablePolicies, spanner.KeySets(keys...)))
	}

	// 3. retcon.EscrowPolicies
	for _, u := range diff.EscrowUpserts {
		sinkCfg, err := canonicalToNullJSON(u.SinkConfig)
		if err != nil {
			return nil, fmt.Errorf("encode EscrowPolicies.SinkConfig (%s): %w", u.ActionType, err)
		}
		compCfg, err := canonicalToNullJSON(u.CompensationSinkConfig)
		if err != nil {
			return nil, fmt.Errorf("encode EscrowPolicies.CompensationSinkConfig (%s): %w", u.ActionType, err)
		}
		holdRules, err := canonicalToNullJSON(u.HoldRules)
		if err != nil {
			return nil, fmt.Errorf("encode EscrowPolicies.HoldRules (%s): %w", u.ActionType, err)
		}
		muts = append(muts, spanner.InsertOrUpdateMap(store.TableEscrowPolicies, map[string]any{
			"ActionType":             u.ActionType,
			"RiskTier":               u.RiskTier,
			"HoldSeconds":            u.HoldSeconds,
			"SinkType":               stringToNullString(u.SinkType),
			"SinkConfig":             sinkCfg,
			"CompensationSinkType":   stringToNullString(u.CompensationSinkType),
			"CompensationSinkConfig": compCfg,
			"HoldRules":              holdRules,
		}))
	}
	if len(diff.EscrowDeletes) > 0 {
		keys := make([]spanner.KeySet, len(diff.EscrowDeletes))
		for i, k := range diff.EscrowDeletes {
			keys[i] = spanner.Key{k}
		}
		muts = append(muts, spanner.Delete(store.TableEscrowPolicies, spanner.KeySets(keys...)))
	}

	// 4. retcon.DriftRules
	for _, u := range diff.DriftUpserts {
		muts = append(muts, spanner.InsertOrUpdateMap(store.TableDriftRules, map[string]any{
			"TableName":      u.TableName,
			"TransactionTag": u.TransactionTag,
			"Disposition":    u.Disposition,
			"UpdatedAt":      spanner.CommitTimestamp,
		}))
	}
	if len(diff.DriftDeletes) > 0 {
		keys := make([]spanner.KeySet, len(diff.DriftDeletes))
		for i, k := range diff.DriftDeletes {
			keys[i] = spanner.Key{k.TableName, k.TransactionTag}
		}
		muts = append(muts, spanner.Delete(store.TableDriftRules, spanner.KeySets(keys...)))
	}

	// 5. retcon.GuardRules (InsertMap leaves LastRunAt NULL; UpdateMap preserves LastRunAt)
	for _, ins := range diff.GuardInserts {
		muts = append(muts, spanner.InsertMap(store.TableGuardRules, map[string]any{
			"RuleName":        ins.RuleName,
			"Query":           ins.Query,
			"IntervalSeconds": ins.IntervalSeconds,
			"Mode":            ins.Mode,
			"AlertChannels":   ins.AlertChannels,
			"Enabled":         ins.Enabled,
		}))
	}
	for _, upd := range diff.GuardUpdates {
		muts = append(muts, spanner.UpdateMap(store.TableGuardRules, map[string]any{
			"RuleName":        upd.RuleName,
			"Query":           upd.Query,
			"IntervalSeconds": upd.IntervalSeconds,
			"Mode":            upd.Mode,
			"AlertChannels":   upd.AlertChannels,
			"Enabled":         upd.Enabled,
		}))
	}
	if len(diff.GuardDeletes) > 0 {
		keys := make([]spanner.KeySet, len(diff.GuardDeletes))
		for i, k := range diff.GuardDeletes {
			keys[i] = spanner.Key{k}
		}
		muts = append(muts, spanner.Delete(store.TableGuardRules, spanner.KeySets(keys...)))
	}

	// 6. retcon.NamedQueries
	for _, ins := range diff.QueryInserts {
		vals, err := namedQueryMutationMap(ins)
		if err != nil {
			return nil, err
		}
		muts = append(muts, spanner.InsertMap(store.TableNamedQueries, vals))
	}
	for _, upd := range diff.QueryUpdates {
		vals, err := namedQueryMutationMap(upd)
		if err != nil {
			return nil, err
		}
		muts = append(muts, spanner.UpdateMap(store.TableNamedQueries, vals))
	}
	if len(diff.QueryDeletes) > 0 {
		keys := make([]spanner.KeySet, len(diff.QueryDeletes))
		for i, k := range diff.QueryDeletes {
			keys[i] = spanner.Key{k}
		}
		muts = append(muts, spanner.Delete(store.TableNamedQueries, spanner.KeySets(keys...)))
	}

	return muts, nil
}

func namedQueryMutationMap(q NamedQueryRow) (map[string]any, error) {
	paramsRaw := strings.TrimSpace(q.ParamsJSON)
	if paramsRaw == "" {
		paramsRaw = "[]"
	}
	paramsNJ, err := canonicalToNullJSON(paramsRaw)
	if err != nil {
		return nil, fmt.Errorf("encode NamedQueries.Params (%s): %w", q.QueryName, err)
	}
	sourcesRaw := strings.TrimSpace(q.SourcesJSON)
	if sourcesRaw == "" {
		sourcesRaw = "[]"
	}
	sourcesNJ, err := canonicalToNullJSON(sourcesRaw)
	if err != nil {
		return nil, fmt.Errorf("encode NamedQueries.Sources (%s): %w", q.QueryName, err)
	}
	return map[string]any{
		"QueryName":   q.QueryName,
		"Description": stringToNullString(q.Description),
		"Statement":   q.Statement,
		"Params":      paramsNJ,
		"Sources":     sourcesNJ,
		"MaxRows":     q.MaxRows,
		"Enabled":     q.Enabled,
	}, nil
}

// FormatApplyPlan renders a human-readable dry-run / pre-apply summary for one database.
func FormatApplyPlan(plan *ApplyPlan) string {
	if plan == nil {
		return "No changes required.\n"
	}
	var b strings.Builder
	if plan.IsNoop() {
		fmt.Fprintf(&b, "Database %s: no changes required.\n", plan.DatabaseID)
		return b.String()
	}

	fmt.Fprintf(&b, "Database %s (%s):\n", plan.DatabaseID, plan.Database)
	for _, w := range plan.Warnings {
		fmt.Fprintf(&b, "  WARNING: %s\n", w)
	}
	if len(plan.DDL) > 0 {
		b.WriteString("  DDL:\n")
		for _, stmt := range plan.DDL {
			fmt.Fprintf(&b, "    %s;\n", strings.TrimSpace(stmt))
		}
	}
	if plan.Metadata != nil && !plan.Metadata.IsEmpty() {
		b.WriteString("  Metadata:\n")
		b.WriteString(FormatMetadataDiff(plan.Metadata))
	}
	if notices := FormatCompensableNotices(plan.CompensableActions); notices != "" {
		b.WriteString(notices)
	}
	return b.String()
}

// FormatCompensableNotices formats notices about existing COMPENSATION_REQUIRED
// actions that become eligible for dispatch when a compensation sink is added.
func FormatCompensableNotices(counts map[string]int64) string {
	if len(counts) == 0 {
		return ""
	}
	types := make([]string, 0, len(counts))
	for t, n := range counts {
		if n > 0 {
			types = append(types, t)
		}
	}
	if len(types) == 0 {
		return ""
	}
	sort.Strings(types)
	var b strings.Builder
	for _, t := range types {
		fmt.Fprintf(&b, "  Notice: adding compensation sink for %s makes %d existing COMPENSATION_REQUIRED action(s) eligible for compensation.\n", t, counts[t])
	}
	return b.String()
}

func stringToNullString(s string) spanner.NullString {
	if s == "" {
		return spanner.NullString{}
	}
	return spanner.NullString{StringVal: s, Valid: true}
}

func nullStringVal(ns spanner.NullString) string {
	if !ns.Valid {
		return ""
	}
	return ns.StringVal
}

func canonicalToNullJSON(s string) (spanner.NullJSON, error) {
	trimmed := strings.TrimSpace(s)
	if trimmed == "" {
		return spanner.NullJSON{}, nil
	}
	var nj spanner.NullJSON
	if err := nj.UnmarshalJSON([]byte(trimmed)); err != nil {
		return spanner.NullJSON{}, err
	}
	return nj, nil
}

func nullJSONToCanonical(nj spanner.NullJSON) (string, error) {
	if !nj.Valid {
		return "", nil
	}
	raw, err := nj.MarshalJSON()
	if err != nil {
		return "", err
	}
	return normalizeJSONString(string(raw))
}
