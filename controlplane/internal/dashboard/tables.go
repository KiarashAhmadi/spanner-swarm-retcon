package dashboard

import (
	"fmt"
	"sort"
	"strings"
	"time"

	"cloud.google.com/go/civil"
	"cloud.google.com/go/spanner"
	"github.com/google/uuid"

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
		Name:         tbl.Name,
		TrackingMode: tbl.TrackingMode,
		Policy:       tbl.EffectivePolicy(),
		PrimaryKeys:  pks,
		Columns:      cols,
	}
}

// buildTableRowsQuery constructs a strictly parameterized, identifier-quoted
// Spanner SQL statement for GET /v1/tables/{table}/rows.
// tbl must already have been looked up in store.LoadCatalog.
// activeQuarantinedKeys supplies the unique decoded PK tuples of actively
// quarantined rows when filter.Quarantined != nil (and is ignored otherwise).
// sidecarStepKeys supplies the unique decoded PK tuples matching filter.StepID
// in retcon.RowHeads when tbl.IsSidecar() && filter.StepID != "".
func buildTableRowsQuery(
	tbl store.Table,
	filter TableRowFilter,
	activeQuarantinedKeys [][]any,
	sidecarStepKeys [][]any,
) (spanner.Statement, error) {
	if len(tbl.PrimaryKey) == 0 {
		return spanner.Statement{}, fmt.Errorf("%w: table %q has no primary key columns", ErrInvalidInput, tbl.Name)
	}
	quotedTable, err := QuoteTableName(tbl.Name)
	if err != nil {
		return spanner.Statement{}, err
	}

	sidecar := tbl.IsSidecar()
	dataCols := tbl.DataColumns()
	selectExprs := make([]string, 0, len(dataCols)+2)
	for _, c := range dataCols {
		qc, err := QuoteIdent(c.Name)
		if err != nil {
			return spanner.Statement{}, err
		}
		selectExprs = append(selectExprs, "t."+qc)
	}
	var qStepCol string
	if !sidecar {
		qStepCol, err = QuoteIdent(store.ColRetconStepID)
		if err != nil {
			return spanner.Statement{}, err
		}
		qCommitCol, err := QuoteIdent(store.ColRetconCommitTs)
		if err != nil {
			return spanner.Statement{}, err
		}
		selectExprs = append(selectExprs, "t."+qStepCol, "t."+qCommitCol)
	}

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
		cteParts         []string
		fromClause       = "FROM " + quotedTable + " AS t"
		fromJoinedViaCTE bool
		whereParts       []string
	)

	if filter.Quarantined != nil && len(activeQuarantinedKeys) > 0 {
		cteBody, joinConds, qParams, err := buildKeyTupleCTE("q", "qPK", tbl.PrimaryKey, quotedPKs, activeQuarantinedKeys)
		if err != nil {
			return spanner.Statement{}, err
		}
		cteParts = append(cteParts, cteBody)
		for k, v := range qParams {
			params[k] = v
		}
		if *filter.Quarantined {
			fromClause = fmt.Sprintf(
				"FROM q JOIN@{JOIN_METHOD=APPLY_JOIN} %s AS t ON %s",
				quotedTable,
				strings.Join(joinConds, " AND "),
			)
			fromJoinedViaCTE = true
		} else {
			whereParts = append(whereParts, fmt.Sprintf(
				"NOT EXISTS (SELECT 1 FROM q WHERE %s)",
				strings.Join(joinConds, " AND "),
			))
		}
	}

	if filter.PK != "" {
		params["pkSub"] = filter.PK
		var subExpr string
		switch strings.ToUpper(strings.TrimSpace(tbl.PrimaryKey[0].BaseType)) {
		case "BYTES":
			subExpr = fmt.Sprintf("TO_BASE64(t.%s)", quotedPKs[0])
		case "TIMESTAMP":
			subExpr = fmt.Sprintf("FORMAT_TIMESTAMP('%%Y-%%m-%%dT%%H:%%M:%%E*SZ', t.%s, 'UTC')", quotedPKs[0])
		default:
			subExpr = fmt.Sprintf("CAST(t.%s AS STRING)", quotedPKs[0])
		}
		subCond := fmt.Sprintf("STRPOS(LOWER(%s), LOWER(@pkSub)) > 0", subExpr)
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
		if sidecar {
			if len(sidecarStepKeys) == 0 {
				whereParts = append(whereParts, "FALSE")
			} else {
				cteBody, joinConds, sParams, err := buildKeyTupleCTE("s", "sPK", tbl.PrimaryKey, quotedPKs, sidecarStepKeys)
				if err != nil {
					return spanner.Statement{}, err
				}
				cteParts = append(cteParts, cteBody)
				for k, v := range sParams {
					params[k] = v
				}
				if !fromJoinedViaCTE {
					fromClause = fmt.Sprintf(
						"FROM s JOIN@{JOIN_METHOD=APPLY_JOIN} %s AS t ON %s",
						quotedTable,
						strings.Join(joinConds, " AND "),
					)
				} else {
					whereParts = append(whereParts, fmt.Sprintf(
						"EXISTS (SELECT 1 FROM s WHERE %s)",
						strings.Join(joinConds, " AND "),
					))
				}
			}
		} else {
			params["stepID"] = filter.StepID
			whereParts = append(whereParts, fmt.Sprintf("t.%s = @stepID", qStepCol))
		}
	}

	var cte string
	if len(cteParts) > 0 {
		cte = "WITH " + strings.Join(cteParts, ", ") + " "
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
	body, joinConds, params, err := buildKeyTupleCTE("q", "qPK", pkCols, quotedPKs, tuples)
	if err != nil {
		return "", nil, nil, err
	}
	return "WITH " + body, joinConds, params, nil
}

func buildKeyTupleCTE(cteName, paramPrefix string, pkCols []store.Column, quotedPKs []string, tuples [][]any) (string, []string, map[string]any, error) {
	numPK := len(pkCols)
	params := make(map[string]any, numPK)
	selectCols := make([]string, numPK)
	fromParts := make([]string, numPK)
	joinConds := make([]string, numPK)

	for i, pk := range pkCols {
		pname := fmt.Sprintf("%s%d", paramPrefix, i)
		switch strings.ToUpper(strings.TrimSpace(pk.BaseType)) {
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
		case "BOOL":
			arr := make([]bool, len(tuples))
			for j, tup := range tuples {
				b, ok := tup[i].(bool)
				if !ok {
					return "", nil, nil, fmt.Errorf("quarantined key part %d has type %T, want bool", i, tup[i])
				}
				arr[j] = b
			}
			params[pname] = arr
		case "UUID":
			arr := make([]uuid.UUID, len(tuples))
			for j, tup := range tuples {
				u, ok := tup[i].(uuid.UUID)
				if !ok {
					return "", nil, nil, fmt.Errorf("quarantined key part %d has type %T, want uuid.UUID", i, tup[i])
				}
				arr[j] = u
			}
			params[pname] = arr
		case "DATE":
			arr := make([]civil.Date, len(tuples))
			for j, tup := range tuples {
				d, ok := tup[i].(civil.Date)
				if !ok {
					return "", nil, nil, fmt.Errorf("quarantined key part %d has type %T, want civil.Date", i, tup[i])
				}
				arr[j] = d
			}
			params[pname] = arr
		case "TIMESTAMP":
			arr := make([]time.Time, len(tuples))
			for j, tup := range tuples {
				ts, ok := tup[i].(time.Time)
				if !ok {
					return "", nil, nil, fmt.Errorf("quarantined key part %d has type %T, want time.Time", i, tup[i])
				}
				arr[j] = ts
			}
			params[pname] = arr
		case "BYTES":
			arr := make([][]byte, len(tuples))
			for j, tup := range tuples {
				b, ok := tup[i].([]byte)
				if !ok {
					return "", nil, nil, fmt.Errorf("quarantined key part %d has type %T, want []byte", i, tup[i])
				}
				arr[j] = b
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
		joinConds[i] = fmt.Sprintf("t.%s = %s.k%d", quotedPKs[i], cteName, i)
	}

	body := fmt.Sprintf("%s AS (SELECT %s FROM %s)", cteName, strings.Join(selectCols, ", "), strings.Join(fromParts, " "))
	return body, joinConds, params, nil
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
