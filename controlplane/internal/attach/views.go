package attach

import (
	"context"
	"fmt"
	"sort"
	"strings"

	"cloud.google.com/go/spanner"
	"google.golang.org/api/iterator"

	"github.com/KiarashAhmadi/spanner-swarm-retcon/controlplane/internal/migrate"
	"github.com/KiarashAhmadi/spanner-swarm-retcon/controlplane/internal/store"
)

// ViewTable captures the table metadata needed to generate a `<Table>_Clean`
// SQL SECURITY INVOKER view that hides actively quarantined rows.
type ViewTable struct {
	Name         string         `json:"name"`
	Schema       string         `json:"schema"`
	RawName      string         `json:"raw_name"`
	Columns      []string       `json:"columns"` // non-hidden, non-tracking columns in ordinal order
	PrimaryKeys  []PKColumnInfo `json:"primary_keys"`
	TrackingMode string         `json:"tracking_mode"` // NONE | INLINE | SIDECAR
}

// ViewsOptions configures BuildCleanViewsPlan.
type ViewsOptions struct {
	Tables     []string
	AllTracked bool
}

// ViewsPlan holds the deterministic DDL statements for generating `<Table>_Clean` views.
type ViewsPlan struct {
	DDL      []string `json:"ddl"`
	Views    []string `json:"views"`
	Warnings []string `json:"warnings,omitempty"`
}

// IsNoop reports whether the plan contains no DDL statements.
func (p *ViewsPlan) IsNoop() bool {
	return p == nil || len(p.DDL) == 0
}

// CleanViewName returns the canonical `<Table>_Clean` (or `<schema>.<Table>_Clean`)
// view name for a canonical customer table name.
func CleanViewName(canonicalTable string) (string, error) {
	schema, rawName, err := store.SplitTableName(canonicalTable)
	if err != nil {
		return "", err
	}
	return store.CanonicalTableName(schema, rawName+"_Clean"), nil
}

// BuildCleanViewDDL constructs the `CREATE OR REPLACE VIEW ... SQL SECURITY INVOKER`
// statement for tbl. Cloud Spanner views execute in strict name-resolution mode
// (disallowing `SELECT t.*`), so all non-hidden business columns are listed explicitly.
func BuildCleanViewDDL(tbl ViewTable) (viewName, ddl string, err error) {
	if tbl.Name == "" {
		return "", "", fmt.Errorf("views: table name is required")
	}
	if store.IsRetconTable(tbl.Name) {
		return "", "", fmt.Errorf("views: cannot create clean view for internal table %q", tbl.Name)
	}
	quotedTable, err := store.QuoteTableName(tbl.Name)
	if err != nil {
		return "", "", fmt.Errorf("views: invalid table name %q: %w", tbl.Name, err)
	}
	viewName, err = CleanViewName(tbl.Name)
	if err != nil {
		return "", "", fmt.Errorf("views: compute clean view name for %q: %w", tbl.Name, err)
	}
	quotedView, err := store.QuoteTableName(viewName)
	if err != nil {
		return "", "", fmt.Errorf("views: invalid view name %q: %w", viewName, err)
	}
	if len(tbl.PrimaryKeys) == 0 {
		return "", "", fmt.Errorf("views: table %q has no primary key columns", tbl.Name)
	}
	if len(tbl.Columns) == 0 {
		return "", "", fmt.Errorf("views: table %q has no selectable non-tracking columns", tbl.Name)
	}

	selectCols := make([]string, len(tbl.Columns))
	for i, col := range tbl.Columns {
		qCol, err := store.QuoteIdent(col)
		if err != nil {
			return "", "", fmt.Errorf("views: invalid column %q on table %q: %w", col, tbl.Name, err)
		}
		selectCols[i] = "t." + qCol
	}

	pkPreds := make([]string, len(tbl.PrimaryKeys))
	for i, pk := range tbl.PrimaryKeys {
		expr, err := cleanViewPKExpr(pk)
		if err != nil {
			return "", "", fmt.Errorf("views: table %q PK column %q: %w", tbl.Name, pk.Name, err)
		}
		pkPreds[i] = fmt.Sprintf("    AND %s = JSON_VALUE(PARSE_JSON(q.RowKey), '$[%d]')", expr, i)
	}

	var b strings.Builder
	fmt.Fprintf(&b, "CREATE OR REPLACE VIEW %s SQL SECURITY INVOKER AS\n", quotedView)
	fmt.Fprintf(&b, "SELECT %s\n", strings.Join(selectCols, ", "))
	fmt.Fprintf(&b, "FROM %s AS t\n", quotedTable)
	b.WriteString("WHERE NOT EXISTS (\n")
	b.WriteString("  SELECT 1\n")
	fmt.Fprintf(&b, "  FROM %s AS q\n", store.TableQuarantinedRows)
	fmt.Fprintf(&b, "  WHERE q.TableName = '%s'\n", tbl.Name)
	b.WriteString("    AND q.RestoredTs IS NULL\n")
	b.WriteString(strings.Join(pkPreds, "\n"))
	b.WriteString("\n)")

	return viewName, b.String(), nil
}

func cleanViewPKExpr(pk PKColumnInfo) (string, error) {
	qCol, err := store.QuoteIdent(pk.Name)
	if err != nil {
		return "", err
	}
	baseType := strings.ToUpper(strings.TrimSpace(pk.BaseType))
	if baseType == "" && pk.SpannerType != "" {
		baseType = strings.ToUpper(strings.TrimSpace(pk.SpannerType))
		if idx := strings.IndexByte(baseType, '('); idx > 0 {
			baseType = strings.TrimSpace(baseType[:idx])
		}
	}
	switch baseType {
	case "STRING":
		return "t." + qCol, nil
	case "INT64", "DATE":
		return fmt.Sprintf("CAST(t.%s AS STRING)", qCol), nil
	case "UUID":
		return fmt.Sprintf("LOWER(CAST(t.%s AS STRING))", qCol), nil
	case "BOOL":
		return fmt.Sprintf("CASE WHEN t.%s THEN 'true' ELSE 'false' END", qCol), nil
	case "TIMESTAMP":
		return fmt.Sprintf("FORMAT_TIMESTAMP('%%Y-%%m-%%dT%%H:%%M:%%E*SZ', t.%s, 'UTC')", qCol), nil
	case "BYTES":
		return fmt.Sprintf("TO_BASE64(t.%s)", qCol), nil
	default:
		return "", fmt.Errorf("unsupported primary key base type %q", pk.BaseType)
	}
}

// BuildCleanViewsPlan builds a deterministic ViewsPlan for the requested tables
// (or all tracked tables when opts.AllTracked is true).
func BuildCleanViewsPlan(tables map[string]ViewTable, opts ViewsOptions) (*ViewsPlan, error) {
	if opts.AllTracked && len(opts.Tables) > 0 {
		return nil, fmt.Errorf("views: --tables and --all-tracked are mutually exclusive")
	}
	if !opts.AllTracked && len(opts.Tables) == 0 {
		return nil, fmt.Errorf("views: specify --tables or --all-tracked")
	}

	var targetNames []string
	if opts.AllTracked {
		for name, tbl := range tables {
			if tbl.TrackingMode != "" && tbl.TrackingMode != TrackingModeNone {
				targetNames = append(targetNames, name)
			}
		}
		sort.Strings(targetNames)
	} else {
		seen := make(map[string]bool, len(opts.Tables))
		for _, raw := range opts.Tables {
			name := strings.TrimSpace(raw)
			if name == "" || seen[name] {
				continue
			}
			if _, ok := tables[name]; !ok {
				return nil, fmt.Errorf("views: table %q not found in database", name)
			}
			seen[name] = true
			targetNames = append(targetNames, name)
		}
		sort.Strings(targetNames)
	}

	plan := &ViewsPlan{
		DDL:   []string{},
		Views: []string{},
	}
	for _, name := range targetNames {
		tbl := tables[name]
		viewName, ddl, err := BuildCleanViewDDL(tbl)
		if err != nil {
			return nil, err
		}
		plan.Views = append(plan.Views, viewName)
		plan.DDL = append(plan.DDL, ddl)
	}
	return plan, nil
}

// LoadViewTables reads customer base table columns, primary keys, and tracking
// status from INFORMATION_SCHEMA in a single strong read-only transaction.
func LoadViewTables(ctx context.Context, client *spanner.Client) (map[string]ViewTable, error) {
	if client == nil {
		return nil, fmt.Errorf("views: spanner client is required")
	}
	ro := client.ReadOnlyTransaction().WithTimestampBound(spanner.StrongRead())
	defer ro.Close()

	tables := make(map[string]*ViewTable)
	hasTrackedTables := false

	tblIter := ro.Query(ctx, spanner.Statement{
		SQL: `SELECT TABLE_SCHEMA, TABLE_NAME, TABLE_TYPE
		      FROM INFORMATION_SCHEMA.TABLES
		      WHERE TABLE_SCHEMA NOT IN ('INFORMATION_SCHEMA', 'SPANNER_SYS')
		        AND TABLE_TYPE = 'BASE TABLE'
		      ORDER BY TABLE_SCHEMA, TABLE_NAME`,
	})
	defer tblIter.Stop()
	for {
		row, err := tblIter.Next()
		if err == iterator.Done {
			break
		}
		if err != nil {
			return nil, fmt.Errorf("views: query INFORMATION_SCHEMA.TABLES: %w", err)
		}
		var schema, name, tableType string
		if err := row.Columns(&schema, &name, &tableType); err != nil {
			return nil, fmt.Errorf("views: scan table: %w", err)
		}
		canonical := store.CanonicalTableName(schema, name)
		if schema == store.SchemaRetcon {
			if canonical == store.TableTrackedTables {
				hasTrackedTables = true
			}
			continue
		}
		tables[canonical] = &ViewTable{
			Name:         canonical,
			Schema:       schema,
			RawName:      name,
			Columns:      []string{},
			PrimaryKeys:  []PKColumnInfo{},
			TrackingMode: TrackingModeNone,
		}
	}

	trackedModes := make(map[string]string)
	if hasTrackedTables {
		tIter := ro.Query(ctx, spanner.Statement{
			SQL: "SELECT TableName, TrackingMode FROM " + store.TableTrackedTables,
		})
		defer tIter.Stop()
		for {
			row, err := tIter.Next()
			if err == iterator.Done {
				break
			}
			if err != nil {
				return nil, fmt.Errorf("views: query %s: %w", store.TableTrackedTables, err)
			}
			var tblName, mode string
			if err := row.Columns(&tblName, &mode); err != nil {
				return nil, fmt.Errorf("views: scan %s: %w", store.TableTrackedTables, err)
			}
			trackedModes[tblName] = mode
		}
	}

	colTypes := make(map[string]map[string]string)
	hasStepCol := make(map[string]bool)

	colIter := ro.Query(ctx, spanner.Statement{
		SQL: `SELECT TABLE_SCHEMA, TABLE_NAME, COLUMN_NAME, SPANNER_TYPE, IS_HIDDEN
		      FROM INFORMATION_SCHEMA.COLUMNS
		      WHERE TABLE_SCHEMA NOT IN ('INFORMATION_SCHEMA', 'SPANNER_SYS', 'retcon')
		      ORDER BY TABLE_SCHEMA, TABLE_NAME, ORDINAL_POSITION`,
	})
	defer colIter.Stop()
	for {
		row, err := colIter.Next()
		if err == iterator.Done {
			break
		}
		if err != nil {
			return nil, fmt.Errorf("views: query INFORMATION_SCHEMA.COLUMNS: %w", err)
		}
		var schema, tblName, colName, spannerType string
		var isHidden spanner.NullBool
		if err := row.Columns(&schema, &tblName, &colName, &spannerType, &isHidden); err != nil {
			return nil, fmt.Errorf("views: scan column: %w", err)
		}
		canonical := store.CanonicalTableName(schema, tblName)
		vt, ok := tables[canonical]
		if !ok {
			continue
		}
		if colTypes[canonical] == nil {
			colTypes[canonical] = make(map[string]string)
		}
		colTypes[canonical][colName] = spannerType
		if colName == store.ColRetconStepID {
			hasStepCol[canonical] = true
		}
		if colName == store.ColRetconStepID || colName == store.ColRetconCommitTs {
			continue
		}
		if isHidden.Valid && isHidden.Bool {
			continue
		}
		vt.Columns = append(vt.Columns, colName)
	}

	pkIter := ro.Query(ctx, spanner.Statement{
		SQL: `SELECT TABLE_SCHEMA, TABLE_NAME, COLUMN_NAME, ORDINAL_POSITION
		      FROM INFORMATION_SCHEMA.INDEX_COLUMNS
		      WHERE TABLE_SCHEMA NOT IN ('INFORMATION_SCHEMA', 'SPANNER_SYS', 'retcon')
		        AND INDEX_TYPE = 'PRIMARY_KEY'
		        AND ORDINAL_POSITION IS NOT NULL
		      ORDER BY TABLE_SCHEMA, TABLE_NAME, ORDINAL_POSITION`,
	})
	defer pkIter.Stop()
	for {
		row, err := pkIter.Next()
		if err == iterator.Done {
			break
		}
		if err != nil {
			return nil, fmt.Errorf("views: query INFORMATION_SCHEMA.INDEX_COLUMNS: %w", err)
		}
		var schema, tblName, colName string
		var ordinal int64
		if err := row.Columns(&schema, &tblName, &colName, &ordinal); err != nil {
			return nil, fmt.Errorf("views: scan primary key: %w", err)
		}
		canonical := store.CanonicalTableName(schema, tblName)
		vt, ok := tables[canonical]
		if !ok {
			continue
		}
		spType := colTypes[canonical][colName]
		baseType := strings.ToUpper(strings.TrimSpace(spType))
		if idx := strings.IndexByte(baseType, '('); idx > 0 {
			baseType = strings.TrimSpace(baseType[:idx])
		}
		vt.PrimaryKeys = append(vt.PrimaryKeys, PKColumnInfo{
			Name:        colName,
			SpannerType: spType,
			BaseType:    baseType,
			Supported:   isSupportedCleanViewPKType(baseType),
		})
	}

	out := make(map[string]ViewTable, len(tables))
	for canonical, vt := range tables {
		if mode, ok := trackedModes[canonical]; ok {
			vt.TrackingMode = mode
		} else if hasStepCol[canonical] {
			vt.TrackingMode = store.TrackingModeInline
		}
		out[canonical] = *vt
	}
	return out, nil
}

func isSupportedCleanViewPKType(baseType string) bool {
	switch baseType {
	case "STRING", "INT64", "BOOL", "UUID", "DATE", "TIMESTAMP", "BYTES":
		return true
	default:
		return false
	}
}

// ApplyCleanViews applies plan.DDL to the target Spanner database via UpdateDatabaseDdl.
func ApplyCleanViews(ctx context.Context, project, instanceID, databaseID string, plan *ViewsPlan) error {
	if plan.IsNoop() {
		return nil
	}
	return migrate.UpdateDatabaseDDL(ctx, project, instanceID, databaseID, plan.DDL)
}

// FormatViewsPlan renders plan.DDL as semicolon-terminated GoogleSQL statements.
func FormatViewsPlan(plan *ViewsPlan) string {
	if plan.IsNoop() {
		return "-- No clean views planned.\n"
	}
	var b strings.Builder
	for _, w := range plan.Warnings {
		fmt.Fprintf(&b, "-- WARNING: %s\n", w)
	}
	for i, stmt := range plan.DDL {
		if i > 0 {
			b.WriteByte('\n')
		}
		b.WriteString(strings.TrimSpace(stmt))
		b.WriteString(";\n")
	}
	return b.String()
}
