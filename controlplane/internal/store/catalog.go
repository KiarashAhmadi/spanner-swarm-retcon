package store

import (
	"context"
	"fmt"
	"sort"

	"cloud.google.com/go/spanner"
	"google.golang.org/api/iterator"
)

// Column describes a non-generated column of a Spanner business table.
type Column struct {
	Name            string
	SpannerType     string
	BaseType        string
	OrdinalPosition int64
	IsNullable      bool
	IsPrimaryKey    bool
	KeyOrdinal      int64
}

// Table describes a dynamically discovered business table (either registered in
// retcon.TrackedTables or a non-system base table carrying RetconStepId).
type Table struct {
	Name         string // canonical name: "Table" (default schema) or "schema.Table"
	Schema       string // empty for default schema
	RawName      string // unqualified table name
	TrackingMode string // TrackingModeInline or TrackingModeSidecar
	Columns      []Column
	PrimaryKey   []Column
	ByName       map[string]Column
}

// DataColumns returns all non-generated columns excluding Retcon tracking columns.
func (t Table) DataColumns() []Column {
	out := make([]Column, 0, len(t.Columns))
	for _, c := range t.Columns {
		if IsTrackingColumn(c.Name) {
			continue
		}
		out = append(out, c)
	}
	return out
}

// PrimaryKeyNames returns the primary-key column names in key ordinal order.
func (t Table) PrimaryKeyNames() []string {
	names := make([]string, len(t.PrimaryKey))
	for i, c := range t.PrimaryKey {
		names[i] = c.Name
	}
	return names
}

// PrimaryKeyTypes returns the normalized base types (e.g. STRING, INT64, BOOL,
// UUID, DATE, TIMESTAMP, BYTES) of the primary-key columns in key ordinal order.
func (t Table) PrimaryKeyTypes() []string {
	types := make([]string, len(t.PrimaryKey))
	for i, c := range t.PrimaryKey {
		types[i] = c.BaseType
	}
	return types
}

// SpannerKey decodes a Retcon RowKey string into a typed spanner.Key for this table.
func (t Table) SpannerKey(rowKey string) (spanner.Key, error) {
	return SpannerKey(rowKey, t.PrimaryKeyTypes())
}

// RowKeyFromValues encodes the primary-key columns from a column->value map using RowKeyTyped.
func (t Table) RowKeyFromValues(vals map[string]any) (string, error) {
	parts := make([]any, len(t.PrimaryKey))
	for i, pk := range t.PrimaryKey {
		v, ok := vals[pk.Name]
		if !ok {
			return "", fmt.Errorf("table %s: missing primary-key column %s", t.Name, pk.Name)
		}
		parts[i] = v
	}
	return RowKeyTyped(parts, t.PrimaryKeyTypes())
}

// RowKeyFromGenericValues encodes the primary-key columns from raw Spanner
// GenericColumnValue values using RowKeyTyped (without double-encoding BYTES).
func (t Table) RowKeyFromGenericValues(vals map[string]spanner.GenericColumnValue) (string, error) {
	parts := make([]any, len(t.PrimaryKey))
	for i, pk := range t.PrimaryKey {
		v, ok := vals[pk.Name]
		if !ok {
			return "", fmt.Errorf("table %s: missing primary-key column %s", t.Name, pk.Name)
		}
		parts[i] = v
	}
	return RowKeyTyped(parts, t.PrimaryKeyTypes())
}

// IsTrackingColumn reports whether col is one of the Retcon tracking columns.
func IsTrackingColumn(col string) bool {
	return col == ColRetconStepID || col == ColRetconCommitTs
}

// LoadCatalog discovers all business tables (rows registered in
// retcon.TrackedTables plus non-system base tables with a RetconStepId column),
// their non-generated columns, and primary keys from Spanner INFORMATION_SCHEMA.
func LoadCatalog(ctx context.Context, client *spanner.Client) (map[string]Table, error) {
	ro := client.ReadOnlyTransaction()
	defer ro.Close()
	return LoadCatalogWithTx(ctx, ro)
}

// LoadCatalogWithTx discovers all business tables using an existing ReadOnlyTransaction.
func LoadCatalogWithTx(ctx context.Context, ro *spanner.ReadOnlyTransaction) (map[string]Table, error) {
	trackedMode := make(map[string]string)
	trackedIter := ro.Query(ctx, spanner.Statement{
		SQL: `SELECT TableName, TrackingMode FROM ` + TableTrackedTables,
	})
	defer trackedIter.Stop()
	for {
		row, err := trackedIter.Next()
		if err == iterator.Done {
			break
		}
		if err != nil {
			return nil, fmt.Errorf("load tracked tables: %w", err)
		}
		var tableName, mode string
		if err := row.Columns(&tableName, &mode); err != nil {
			return nil, fmt.Errorf("scan tracked table: %w", err)
		}
		trackedMode[tableName] = mode
	}

	colStmt := spanner.Statement{
		SQL: `SELECT c.TABLE_SCHEMA, c.TABLE_NAME, c.COLUMN_NAME, c.ORDINAL_POSITION, c.IS_NULLABLE, c.SPANNER_TYPE
              FROM INFORMATION_SCHEMA.COLUMNS c
              JOIN INFORMATION_SCHEMA.TABLES t
                ON c.TABLE_SCHEMA = t.TABLE_SCHEMA
               AND c.TABLE_NAME = t.TABLE_NAME
              WHERE c.TABLE_SCHEMA NOT IN ('INFORMATION_SCHEMA', 'SPANNER_SYS', 'retcon')
                AND t.TABLE_TYPE = 'BASE TABLE'
                AND c.IS_GENERATED = 'NEVER'
              ORDER BY c.TABLE_SCHEMA, c.TABLE_NAME, c.ORDINAL_POSITION`,
	}

	colsByTable := make(map[string][]Column)
	schemaByTable := make(map[string]string)
	rawByTable := make(map[string]string)
	hasStepID := make(map[string]bool)

	colIter := ro.Query(ctx, colStmt)
	defer colIter.Stop()
	for {
		row, err := colIter.Next()
		if err == iterator.Done {
			break
		}
		if err != nil {
			return nil, fmt.Errorf("load catalog columns: %w", err)
		}
		var tableSchema, tableName, colName, isNullable, spannerType string
		var ordinal int64
		if err := row.Columns(&tableSchema, &tableName, &colName, &ordinal, &isNullable, &spannerType); err != nil {
			return nil, fmt.Errorf("scan catalog column: %w", err)
		}
		canonical := CanonicalTableName(tableSchema, tableName)
		schemaByTable[canonical] = tableSchema
		rawByTable[canonical] = tableName
		if colName == ColRetconStepID {
			hasStepID[canonical] = true
		}
		colsByTable[canonical] = append(colsByTable[canonical], Column{
			Name:            colName,
			SpannerType:     spannerType,
			BaseType:        normalizeBaseType(spannerType),
			OrdinalPosition: ordinal,
			IsNullable:      isNullable == "YES",
		})
	}

	included := make(map[string]string, len(trackedMode)+len(hasStepID))
	for canonical, mode := range trackedMode {
		if _, exists := colsByTable[canonical]; exists {
			included[canonical] = mode
		}
	}
	for canonical := range hasStepID {
		if _, exists := included[canonical]; !exists {
			included[canonical] = TrackingModeInline
		}
	}
	if len(included) == 0 {
		return map[string]Table{}, nil
	}

	pkStmt := spanner.Statement{
		SQL: `SELECT TABLE_SCHEMA, TABLE_NAME, COLUMN_NAME, ORDINAL_POSITION
              FROM INFORMATION_SCHEMA.INDEX_COLUMNS
              WHERE TABLE_SCHEMA NOT IN ('INFORMATION_SCHEMA', 'SPANNER_SYS', 'retcon')
                AND INDEX_TYPE = 'PRIMARY_KEY'
                AND ORDINAL_POSITION IS NOT NULL
              ORDER BY TABLE_SCHEMA, TABLE_NAME, ORDINAL_POSITION`,
	}

	pkOrdinals := make(map[string]map[string]int64)
	pkIter := ro.Query(ctx, pkStmt)
	defer pkIter.Stop()
	for {
		row, err := pkIter.Next()
		if err == iterator.Done {
			break
		}
		if err != nil {
			return nil, fmt.Errorf("load catalog primary keys: %w", err)
		}
		var tableSchema, tableName, colName string
		var keyOrdinal int64
		if err := row.Columns(&tableSchema, &tableName, &colName, &keyOrdinal); err != nil {
			return nil, fmt.Errorf("scan catalog primary key: %w", err)
		}
		canonical := CanonicalTableName(tableSchema, tableName)
		if _, ok := included[canonical]; !ok {
			continue
		}
		if pkOrdinals[canonical] == nil {
			pkOrdinals[canonical] = make(map[string]int64)
		}
		pkOrdinals[canonical][colName] = keyOrdinal
	}

	catalog := make(map[string]Table, len(included))
	for canonical, mode := range included {
		cols := colsByTable[canonical]
		pks := pkOrdinals[canonical]
		byName := make(map[string]Column, len(cols))
		pkCols := make([]Column, 0, len(pks))

		for i := range cols {
			if ord, ok := pks[cols[i].Name]; ok {
				cols[i].IsPrimaryKey = true
				cols[i].KeyOrdinal = ord
				pkCols = append(pkCols, cols[i])
			}
			byName[cols[i].Name] = cols[i]
		}
		sort.Slice(pkCols, func(i, j int) bool {
			return pkCols[i].KeyOrdinal < pkCols[j].KeyOrdinal
		})

		catalog[canonical] = Table{
			Name:         canonical,
			Schema:       schemaByTable[canonical],
			RawName:      rawByTable[canonical],
			TrackingMode: mode,
			Columns:      cols,
			PrimaryKey:   pkCols,
			ByName:       byName,
		}
	}

	return catalog, nil
}
