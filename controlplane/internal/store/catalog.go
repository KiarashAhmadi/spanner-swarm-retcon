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

// Table describes a dynamically discovered business table (any base table
// carrying the RetconStepId tracking column).
type Table struct {
	Name       string
	Columns    []Column
	PrimaryKey []Column
	ByName     map[string]Column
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

// PrimaryKeyTypes returns the normalized base types (STRING or INT64) of the
// primary-key columns in key ordinal order.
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

// RowKeyFromValues encodes the primary-key columns from a column->value map.
func (t Table) RowKeyFromValues(vals map[string]any) (string, error) {
	parts := make([]any, len(t.PrimaryKey))
	for i, pk := range t.PrimaryKey {
		v, ok := vals[pk.Name]
		if !ok {
			return "", fmt.Errorf("table %s: missing primary-key column %s", t.Name, pk.Name)
		}
		parts[i] = v
	}
	return RowKey(parts...)
}

// IsTrackingColumn reports whether col is one of the Retcon tracking columns.
func IsTrackingColumn(col string) bool {
	return col == ColRetconStepID || col == ColRetconCommitTs
}

// LoadCatalog discovers all business tables (base tables with a RetconStepId column),
// their non-generated columns, and primary keys from Spanner INFORMATION_SCHEMA.
func LoadCatalog(ctx context.Context, client *spanner.Client) (map[string]Table, error) {
	ro := client.ReadOnlyTransaction()
	defer ro.Close()
	return LoadCatalogWithTx(ctx, ro)
}

// LoadCatalogWithTx discovers all business tables using an existing ReadOnlyTransaction.
func LoadCatalogWithTx(ctx context.Context, ro *spanner.ReadOnlyTransaction) (map[string]Table, error) {
	colStmt := spanner.Statement{
		SQL: `SELECT c.TABLE_NAME, c.COLUMN_NAME, c.ORDINAL_POSITION, c.IS_NULLABLE, c.SPANNER_TYPE
              FROM INFORMATION_SCHEMA.COLUMNS c
              JOIN INFORMATION_SCHEMA.TABLES t
                ON c.TABLE_SCHEMA = t.TABLE_SCHEMA
               AND c.TABLE_NAME = t.TABLE_NAME
              WHERE c.TABLE_SCHEMA = ''
                AND t.TABLE_TYPE = 'BASE TABLE'
                AND c.IS_GENERATED = 'NEVER'
              ORDER BY c.TABLE_NAME, c.ORDINAL_POSITION`,
	}

	colsByTable := make(map[string][]Column)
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
		var tableName, colName, isNullable, spannerType string
		var ordinal int64
		if err := row.Columns(&tableName, &colName, &ordinal, &isNullable, &spannerType); err != nil {
			return nil, fmt.Errorf("scan catalog column: %w", err)
		}
		if colName == ColRetconStepID {
			hasStepID[tableName] = true
		}
		colsByTable[tableName] = append(colsByTable[tableName], Column{
			Name:            colName,
			SpannerType:     spannerType,
			BaseType:        normalizeBaseType(spannerType),
			OrdinalPosition: ordinal,
			IsNullable:      isNullable == "YES",
		})
	}

	pkStmt := spanner.Statement{
		SQL: `SELECT TABLE_NAME, COLUMN_NAME, ORDINAL_POSITION
              FROM INFORMATION_SCHEMA.INDEX_COLUMNS
              WHERE TABLE_SCHEMA = ''
                AND INDEX_TYPE = 'PRIMARY_KEY'
                AND ORDINAL_POSITION IS NOT NULL
              ORDER BY TABLE_NAME, ORDINAL_POSITION`,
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
		var tableName, colName string
		var keyOrdinal int64
		if err := row.Columns(&tableName, &colName, &keyOrdinal); err != nil {
			return nil, fmt.Errorf("scan catalog primary key: %w", err)
		}
		if !hasStepID[tableName] {
			continue
		}
		if pkOrdinals[tableName] == nil {
			pkOrdinals[tableName] = make(map[string]int64)
		}
		pkOrdinals[tableName][colName] = keyOrdinal
	}

	catalog := make(map[string]Table, len(hasStepID))
	for tableName := range hasStepID {
		cols := colsByTable[tableName]
		pks := pkOrdinals[tableName]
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

		catalog[tableName] = Table{
			Name:       tableName,
			Columns:    cols,
			PrimaryKey: pkCols,
			ByName:     byName,
		}
	}

	return catalog, nil
}
