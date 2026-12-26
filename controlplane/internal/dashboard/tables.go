package dashboard

import (
	"fmt"
	"sort"
	"strings"

	"cloud.google.com/go/spanner"

	"github.com/KiarashAhmadi/spanner-swarm-retcon/controlplane/internal/store"
)

// tableInfoFromStore converts a store.Table into its public API metadata,
// exposing non-generated data columns (excluding Retcon tracking columns, which
// are surfaced as dedicated fields on each TableRow).
func tableInfoFromStore(tbl store.Table) TableInfo {
	pks := tbl.PrimaryKeyNames()
	if pks == nil {
		pks = []string{}
	}
	dataCols := tbl.DataColumns()
	cols := make([]TableColumn, len(dataCols))
	for i, c := range dataCols {
		cols[i] = TableColumn{
			Name:     c.Name,
			Type:     c.SpannerType,
			Nullable: c.IsNullable,
			IsVector: IsVectorColumn(c),
		}
	}
	return TableInfo{
		Name:        tbl.Name,
		PrimaryKeys: pks,
		Columns:     cols,
	}
}

// buildTableRowsQuery constructs a strictly parameterized, identifier-quoted
// Spanner SQL statement for GET /v1/tables/{table}/rows.
// tbl must already have been looked up in store.LoadCatalog.
// activeQuarantinedKeys supplies the unique decoded PK tuples of actively
// quarantined rows when filter.Quarantined != nil (and is ignored otherwise).
func buildTableRowsQuery(
	tbl store.Table,
	filter TableRowFilter,
	activeQuarantinedKeys [][]any,
) (spanner.Statement, error) {
	if len(tbl.PrimaryKey) == 0 {
		return spanner.Statement{}, fmt.Errorf("%w: table %q has no primary key columns", ErrInvalidInput, tbl.Name)
	}
	quotedTable, err := QuoteTableName(tbl.Name)
	if err != nil {
		return spanner.Statement{}, err
	}

	dataCols := tbl.DataColumns()
	selectExprs := make([]string, 0, len(dataCols)+2)
	for _, c := range dataCols {
		qc, err := QuoteIdent(c.Name)
		if err != nil {
			return spanner.Statement{}, err
		}
		selectExprs = append(selectExprs, "t."+qc)
	}
	qStepCol, err := QuoteIdent(store.ColRetconStepID)
	if err != nil {
		return spanner.Statement{}, err
	}
	qCommitCol, err := QuoteIdent(store.ColRetconCommitTs)
	if err != nil {
		return spanner.Statement{}, err
	}
	selectExprs = append(selectExprs, "t."+qStepCol, "t."+qCommitCol)

	quotedPKs := make([]string, len(tbl.PrimaryKey))
	for i, pk := range tbl.PrimaryKey {
		qpk, err := QuoteIdent(pk.Name)
		if err != nil {
			return spanner.Statement{}, err
		}
		quotedPKs[i] = qpk
	}

	params := map[string]any{
		"fetchLimit": int64(filter.Page.Limit + 1),
		"offset":     int64(filter.Page.Offset),
	}

	var (
		cte        string
		fromClause = "FROM " + quotedTable + " AS t"
		whereParts []string
	)

	if filter.Quarantined != nil && len(activeQuarantinedKeys) > 0 {
		cteSQL, joinConds, qParams, err := buildQuarantinedCTE(tbl.PrimaryKey, quotedPKs, activeQuarantinedKeys)
		if err != nil {
			return spanner.Statement{}, err
		}
		cte = cteSQL + " "
		for k, v := range qParams {
			params[k] = v
		}
		if *filter.Quarantined {
			fromClause = fmt.Sprintf(
				"FROM q JOIN@{JOIN_METHOD=APPLY_JOIN} %s AS t ON %s",
				quotedTable,
				strings.Join(joinConds, " AND "),
			)
		} else {
			whereParts = append(whereParts, fmt.Sprintf(
				"NOT EXISTS (SELECT 1 FROM q WHERE %s)",
				strings.Join(joinConds, " AND "),
			))
		}
	}

	if filter.PK != "" {
		params["pkSub"] = filter.PK
		subCond := fmt.Sprintf("STRPOS(LOWER(CAST(t.%s AS STRING)), LOWER(@pkSub)) > 0", quotedPKs[0])
		if exactParts, err := store.ParseRowKeyTyped(filter.PK, tbl.PrimaryKeyTypes()); err == nil {
			exactConds := make([]string, len(exactParts))
			for i, val := range exactParts {
				pname := fmt.Sprintf("pkExact%d", i)
				params[pname] = val
				exactConds[i] = fmt.Sprintf("t.%s = @%s", quotedPKs[i], pname)
			}
			whereParts = append(whereParts, fmt.Sprintf("((%s) OR %s)", strings.Join(exactConds, " AND "), subCond))
		} else {
			whereParts = append(whereParts, subCond)
		}
	}

	if filter.StepID != "" {
		params["stepID"] = filter.StepID
		whereParts = append(whereParts, fmt.Sprintf("t.%s = @stepID", qStepCol))
	}

	orderParts := make([]string, len(quotedPKs))
	for i, qpk := range quotedPKs {
		orderParts[i] = fmt.Sprintf("t.%s ASC", qpk)
	}

	var b strings.Builder
	b.WriteString(cte)
	b.WriteString("SELECT ")
	b.WriteString(strings.Join(selectExprs, ", "))
	b.WriteString(" ")
	b.WriteString(fromClause)
	if len(whereParts) > 0 {
		b.WriteString(" WHERE ")
		b.WriteString(strings.Join(whereParts, " AND "))
	}
	b.WriteString(" ORDER BY ")
	b.WriteString(strings.Join(orderParts, ", "))
	b.WriteString(" LIMIT @fetchLimit OFFSET @offset")

	return spanner.Statement{SQL: b.String(), Params: params}, nil
}

func buildQuarantinedCTE(pkCols []store.Column, quotedPKs []string, tuples [][]any) (string, []string, map[string]any, error) {
	numPK := len(pkCols)
	params := make(map[string]any, numPK)
	selectCols := make([]string, numPK)
	fromParts := make([]string, numPK)
	joinConds := make([]string, numPK)

	for i, pk := range pkCols {
		pname := fmt.Sprintf("qPK%d", i)
		switch pk.BaseType {
		case "STRING":
			arr := make([]string, len(tuples))
			for j, tup := range tuples {
				s, ok := tup[i].(string)
				if !ok {
					return "", nil, nil, fmt.Errorf("quarantined key part %d has type %T, want string", i, tup[i])
				}
				arr[j] = s
			}
			params[pname] = arr
		case "INT64":
			arr := make([]int64, len(tuples))
			for j, tup := range tuples {
				n, ok := tup[i].(int64)
				if !ok {
					return "", nil, nil, fmt.Errorf("quarantined key part %d has type %T, want int64", i, tup[i])
				}
				arr[j] = n
			}
			params[pname] = arr
		default:
			return "", nil, nil, fmt.Errorf("%w: unsupported primary-key base type %q", ErrInvalidInput, pk.BaseType)
		}

		selectCols[i] = fmt.Sprintf("p%d AS k%d", i, i)
		if i == 0 {
			fromParts[i] = fmt.Sprintf("UNNEST(@%s) AS p0 WITH OFFSET pos0", pname)
		} else {
			fromParts[i] = fmt.Sprintf("JOIN UNNEST(@%s) AS p%d WITH OFFSET pos%d ON pos0 = pos%d", pname, i, i, i)
		}
		joinConds[i] = fmt.Sprintf("t.%s = q.k%d", quotedPKs[i], i)
	}

	cte := fmt.Sprintf("WITH q AS (SELECT %s FROM %s)", strings.Join(selectCols, ", "), strings.Join(fromParts, " "))
	return cte, joinConds, params, nil
}

func decodeUniqueRowKeys(tbl store.Table, rowKeys []string) [][]any {
	sorted := append([]string(nil), rowKeys...)
	sort.Strings(sorted)
	pkTypes := tbl.PrimaryKeyTypes()
	out := make([][]any, 0, len(sorted))
	var prev string
	for i, rk := range sorted {
		if i > 0 && rk == prev {
			continue
		}
		prev = rk
		vals, err := store.ParseRowKeyTyped(rk, pkTypes)
		if err != nil {
			continue
		}
		out = append(out, vals)
	}
	return out
}
