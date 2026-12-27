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

// ForeignKey describes an outgoing enforced foreign-key constraint on a table.
type ForeignKey struct {
	ConstraintName    string
	Columns           []string
	ReferencedTable   string
	ReferencedColumns []string
	DeleteRule        string
}

// ChildRef describes an incoming parent-child referential edge (interleaving or
// foreign key) pointing from ChildTable (tracked or untracked) to a parent table.
type ChildRef struct {
	ChildTable     string
	ChildColumns   []string
	ParentColumns  []string
	Kind           string // ChildRefKindInterleave or ChildRefKindForeignKey
	DeleteRule     string
	ConstraintName string
	ChildTracked   bool
}

// Table describes a dynamically discovered business table (either registered in
// retcon.TrackedTables or a non-system base table carrying RetconStepId).
type Table struct {
	Name                string // canonical name: "Table" (default schema) or "schema.Table"
	Schema              string // empty for default schema
	RawName             string // unqualified table name
	TrackingMode        string // TrackingModeInline or TrackingModeSidecar
	Policy              TablePolicy
	Columns             []Column
	PrimaryKey          []Column
	ByName              map[string]Column
	ParentTable         string       // canonical parent table if interleaved, else ""
	OnDeleteAction      string       // "NO ACTION" or "CASCADE" if interleaved, else ""
	ForeignKeys         []ForeignKey // outgoing foreign keys declared on this table
	ReferencingChildren []ChildRef   // incoming interleave/FK references from child tables
}

// EffectivePolicy returns the table's configured recovery policy or MVCC_RESTORE by default.
func (t Table) EffectivePolicy() string {
	return t.Policy.EffectivePolicy()
}

// IsSidecar reports whether this table uses zero-touch sidecar tracking
// (retcon.RowHeads) instead of inline RetconStepId/RetconCommitTs columns.
func (t Table) IsSidecar() bool {
	return t.TrackingMode == TrackingModeSidecar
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
		SQL: `SELECT c.TABLE_SCHEMA, c.TABLE_NAME, c.COLUMN_NAME, c.ORDINAL_POSITION, c.IS_NULLABLE, c.SPANNER_TYPE,
                     t.PARENT_TABLE_NAME, t.ON_DELETE_ACTION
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
	parentByTable := make(map[string]string)
	onDeleteByTable := make(map[string]string)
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
		var parentTableName, onDeleteAction spanner.NullString
		if err := row.Columns(&tableSchema, &tableName, &colName, &ordinal, &isNullable, &spannerType, &parentTableName, &onDeleteAction); err != nil {
			return nil, fmt.Errorf("scan catalog column: %w", err)
		}
		canonical := CanonicalTableName(tableSchema, tableName)
		schemaByTable[canonical] = tableSchema
		rawByTable[canonical] = tableName
		if parentTableName.Valid && parentTableName.StringVal != "" {
			// Spanner reports PARENT_TABLE_NAME unqualified even in named schemas
			// (cross-schema interleaving is disallowed).
			parentByTable[canonical] = CanonicalTableName(tableSchema, parentTableName.StringVal)
			if onDeleteAction.Valid {
				onDeleteByTable[canonical] = onDeleteAction.StringVal
			}
		}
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

	policies, err := LoadPoliciesWithTx(ctx, ro)
	if err != nil {
		return nil, err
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

		tp, ok := policies[canonical]
		if !ok {
			tp = TablePolicy{TableName: canonical, Policy: PolicyMVCCRestore}
		}

		catalog[canonical] = Table{
			Name:           canonical,
			Schema:         schemaByTable[canonical],
			RawName:        rawByTable[canonical],
			TrackingMode:   mode,
			Policy:         tp,
			Columns:        cols,
			PrimaryKey:     pkCols,
			ByName:         byName,
			ParentTable:    parentByTable[canonical],
			OnDeleteAction: onDeleteByTable[canonical],
		}
	}

	// Populate incoming INTERLEAVE references across ALL non-system base tables
	// (including untracked interleaved children).
	for childCanonical, parentCanonical := range parentByTable {
		parentTbl, ok := catalog[parentCanonical]
		if !ok {
			continue
		}
		pkNames := parentTbl.PrimaryKeyNames()
		parentTbl.ReferencingChildren = append(parentTbl.ReferencingChildren, ChildRef{
			ChildTable:    childCanonical,
			ChildColumns:  append([]string(nil), pkNames...),
			ParentColumns: append([]string(nil), pkNames...),
			Kind:          ChildRefKindInterleave,
			DeleteRule:    onDeleteByTable[childCanonical],
			ChildTracked:  included[childCanonical] != "",
		})
		catalog[parentCanonical] = parentTbl
	}

	// Populate outgoing ForeignKeys and incoming FOREIGN_KEY ReferencingChildren
	// across ALL non-system base tables (including untracked referencing children).
	fkStmt := spanner.Statement{
		SQL: `SELECT
                rc.CONSTRAINT_SCHEMA, rc.CONSTRAINT_NAME, rc.DELETE_RULE,
                kcu.TABLE_SCHEMA AS child_schema, kcu.TABLE_NAME AS child_table,
                kcu.COLUMN_NAME AS child_column, kcu.ORDINAL_POSITION,
                pkcu.TABLE_SCHEMA AS parent_schema, pkcu.TABLE_NAME AS parent_table,
                pkcu.COLUMN_NAME AS parent_column
              FROM INFORMATION_SCHEMA.REFERENTIAL_CONSTRAINTS rc
              JOIN INFORMATION_SCHEMA.KEY_COLUMN_USAGE kcu
                ON rc.CONSTRAINT_SCHEMA = kcu.CONSTRAINT_SCHEMA
               AND rc.CONSTRAINT_NAME = kcu.CONSTRAINT_NAME
              JOIN INFORMATION_SCHEMA.KEY_COLUMN_USAGE pkcu
                ON rc.UNIQUE_CONSTRAINT_SCHEMA = pkcu.CONSTRAINT_SCHEMA
               AND rc.UNIQUE_CONSTRAINT_NAME = pkcu.CONSTRAINT_NAME
               AND kcu.POSITION_IN_UNIQUE_CONSTRAINT = pkcu.ORDINAL_POSITION
              WHERE kcu.TABLE_SCHEMA NOT IN ('INFORMATION_SCHEMA', 'SPANNER_SYS', 'retcon')
                AND pkcu.TABLE_SCHEMA NOT IN ('INFORMATION_SCHEMA', 'SPANNER_SYS', 'retcon')
              ORDER BY rc.CONSTRAINT_SCHEMA, rc.CONSTRAINT_NAME, kcu.ORDINAL_POSITION`,
	}

	type fkKey struct {
		schema, name string
	}
	type fkAccum struct {
		name            string
		deleteRule      string
		childCanonical  string
		parentCanonical string
		childCols       []string
		parentCols      []string
	}
	fkByKey := make(map[fkKey]*fkAccum)
	var fkOrder []fkKey

	fkIter := ro.Query(ctx, fkStmt)
	defer fkIter.Stop()
	for {
		row, err := fkIter.Next()
		if err == iterator.Done {
			break
		}
		if err != nil {
			return nil, fmt.Errorf("load catalog foreign keys: %w", err)
		}
		var (
			constraintSchema, constraintName string
			deleteRule                       spanner.NullString
			childSchema, childTable          string
			childCol                         string
			ordinal                          int64
			parentSchema, parentTable        string
			parentCol                        string
		)
		if err := row.Columns(
			&constraintSchema, &constraintName, &deleteRule,
			&childSchema, &childTable, &childCol, &ordinal,
			&parentSchema, &parentTable, &parentCol,
		); err != nil {
			return nil, fmt.Errorf("scan catalog foreign key: %w", err)
		}
		k := fkKey{schema: constraintSchema, name: constraintName}
		acc, exists := fkByKey[k]
		if !exists {
			rule := "NO ACTION"
			if deleteRule.Valid && deleteRule.StringVal != "" {
				rule = deleteRule.StringVal
			}
			acc = &fkAccum{
				name:            constraintName,
				deleteRule:      rule,
				childCanonical:  CanonicalTableName(childSchema, childTable),
				parentCanonical: CanonicalTableName(parentSchema, parentTable),
			}
			fkByKey[k] = acc
			fkOrder = append(fkOrder, k)
		}
		acc.childCols = append(acc.childCols, childCol)
		acc.parentCols = append(acc.parentCols, parentCol)
	}

	for _, k := range fkOrder {
		acc := fkByKey[k]
		if childTbl, ok := catalog[acc.childCanonical]; ok {
			childTbl.ForeignKeys = append(childTbl.ForeignKeys, ForeignKey{
				ConstraintName:    acc.name,
				Columns:           append([]string(nil), acc.childCols...),
				ReferencedTable:   acc.parentCanonical,
				ReferencedColumns: append([]string(nil), acc.parentCols...),
				DeleteRule:        acc.deleteRule,
			})
			catalog[acc.childCanonical] = childTbl
		}
		if parentTbl, ok := catalog[acc.parentCanonical]; ok {
			parentTbl.ReferencingChildren = append(parentTbl.ReferencingChildren, ChildRef{
				ChildTable:     acc.childCanonical,
				ChildColumns:   append([]string(nil), acc.childCols...),
				ParentColumns:  append([]string(nil), acc.parentCols...),
				Kind:           ChildRefKindForeignKey,
				DeleteRule:     acc.deleteRule,
				ConstraintName: acc.name,
				ChildTracked:   included[acc.childCanonical] != "",
			})
			catalog[acc.parentCanonical] = parentTbl
		}
	}

	for canonical, tbl := range catalog {
		if len(tbl.ForeignKeys) > 1 {
			sort.Slice(tbl.ForeignKeys, func(i, j int) bool {
				if tbl.ForeignKeys[i].ConstraintName != tbl.ForeignKeys[j].ConstraintName {
					return tbl.ForeignKeys[i].ConstraintName < tbl.ForeignKeys[j].ConstraintName
				}
				return tbl.ForeignKeys[i].ReferencedTable < tbl.ForeignKeys[j].ReferencedTable
			})
		}
		if len(tbl.ReferencingChildren) > 1 {
			sort.Slice(tbl.ReferencingChildren, func(i, j int) bool {
				if tbl.ReferencingChildren[i].Kind != tbl.ReferencingChildren[j].Kind {
					return tbl.ReferencingChildren[i].Kind < tbl.ReferencingChildren[j].Kind
				}
				if tbl.ReferencingChildren[i].ChildTable != tbl.ReferencingChildren[j].ChildTable {
					return tbl.ReferencingChildren[i].ChildTable < tbl.ReferencingChildren[j].ChildTable
				}
				return tbl.ReferencingChildren[i].ConstraintName < tbl.ReferencingChildren[j].ConstraintName
			})
		}
		catalog[canonical] = tbl
	}

	return catalog, nil
}
