package resolve

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"fmt"
	"math"
	"math/big"
	"strconv"
	"strings"
	"time"

	"cloud.google.com/go/civil"
	"cloud.google.com/go/spanner"
	sppb "cloud.google.com/go/spanner/apiv1/spannerpb"
	"github.com/google/uuid"
	"google.golang.org/grpc/codes"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/structpb"

	"github.com/KiarashAhmadi/spanner-swarm-retcon/controlplane/internal/store"
)

// RowReader abstracts single-row reads over both *spanner.ReadOnlyTransaction and *spanner.ReadWriteTransaction.
type RowReader interface {
	ReadRow(ctx context.Context, table string, key spanner.Key, columns []string) (*spanner.Row, error)
}

var deterministicProto = proto.MarshalOptions{Deterministic: true}

// ColumnValueFromGeneric converts a Spanner GenericColumnValue into a planner ColumnValue,
// preserving the exact GenericColumnValue in Raw for lossless write-back.
func ColumnValueFromGeneric(gcv spanner.GenericColumnValue) (ColumnValue, error) {
	var typeBytes, valBytes []byte
	var err error
	if gcv.Type != nil {
		typeBytes, err = deterministicProto.Marshal(gcv.Type)
		if err != nil {
			return ColumnValue{}, fmt.Errorf("marshal spanner column type: %w", err)
		}
	}
	if gcv.Value != nil {
		valBytes, err = deterministicProto.Marshal(gcv.Value)
		if err != nil {
			return ColumnValue{}, fmt.Errorf("marshal spanner column value: %w", err)
		}
	}
	key := fmt.Sprintf("%d:%s|%s", len(typeBytes), string(typeBytes), string(valBytes))
	return ColumnValue{
		Key:     key,
		Display: spannerValueToDisplay(gcv.Type, gcv.Value),
		Raw:     gcv,
	}, nil
}

func spannerValueToDisplay(typ *sppb.Type, val *structpb.Value) any {
	if val == nil {
		return nil
	}
	if _, isNull := val.Kind.(*structpb.Value_NullValue); isNull {
		return nil
	}
	if typ == nil {
		return val.AsInterface()
	}

	switch typ.GetCode() {
	case sppb.TypeCode_INT64:
		if s, ok := val.Kind.(*structpb.Value_StringValue); ok {
			if n, err := strconv.ParseInt(s.StringValue, 10, 64); err == nil {
				return n
			}
			return s.StringValue
		}
	case sppb.TypeCode_JSON:
		if s, ok := val.Kind.(*structpb.Value_StringValue); ok {
			var parsed any
			if err := json.Unmarshal([]byte(s.StringValue), &parsed); err == nil {
				return parsed
			}
			return s.StringValue
		}
	case sppb.TypeCode_ARRAY:
		if lv, ok := val.Kind.(*structpb.Value_ListValue); ok && lv.ListValue != nil {
			out := make([]any, len(lv.ListValue.Values))
			elemType := typ.GetArrayElementType()
			for i, elem := range lv.ListValue.Values {
				out[i] = spannerValueToDisplay(elemType, elem)
			}
			return out
		}
	}
	return val.AsInterface()
}

// ReadRowSnapshot reads all non-generated data columns plus the row's latest
// writer step ID (from RetconStepId for inline tables, or from retcon.RowHeads
// via the same RowReader for sidecar tables).
// Returns (nil, "", nil) if the row does not exist.
func ReadRowSnapshot(ctx context.Context, reader RowReader, table store.Table, key spanner.Key) (*RowSnapshot, string, error) {
	return readRowSnapshot(ctx, reader, table, key, true)
}

func readRowSnapshot(ctx context.Context, reader RowReader, table store.Table, key spanner.Key, includeStepID bool) (*RowSnapshot, string, error) {
	dataCols := table.DataColumns()
	sidecar := table.IsSidecar()
	colNames := make([]string, 0, len(dataCols)+1)
	for _, c := range dataCols {
		colNames = append(colNames, c.Name)
	}
	if !sidecar {
		colNames = append(colNames, store.ColRetconStepID)
	}

	row, err := reader.ReadRow(ctx, table.Name, key, colNames)
	if err != nil {
		if spanner.ErrCode(err) == codes.NotFound {
			return nil, "", nil
		}
		return nil, "", err
	}

	cols := make(map[string]ColumnValue, len(dataCols))
	var pkGCVs map[string]spanner.GenericColumnValue
	if sidecar && includeStepID {
		pkGCVs = make(map[string]spanner.GenericColumnValue, len(table.PrimaryKey))
	}
	for i, c := range dataCols {
		var gcv spanner.GenericColumnValue
		if err := row.Column(i, &gcv); err != nil {
			return nil, "", fmt.Errorf("read column %s.%s: %w", table.Name, c.Name, err)
		}
		if sidecar && includeStepID && c.IsPrimaryKey {
			pkGCVs[c.Name] = gcv
		}
		cv, err := ColumnValueFromGeneric(gcv)
		if err != nil {
			return nil, "", fmt.Errorf("convert column %s.%s: %w", table.Name, c.Name, err)
		}
		cols[c.Name] = cv
	}

	var retconStepID string
	if !sidecar {
		var stepID spanner.NullString
		if err := row.Column(len(dataCols), &stepID); err != nil {
			return nil, "", fmt.Errorf("read column %s.%s: %w", table.Name, store.ColRetconStepID, err)
		}
		if stepID.Valid {
			retconStepID = stepID.StringVal
		}
	} else if includeStepID {
		rowKey, err := table.RowKeyFromGenericValues(pkGCVs)
		if err != nil {
			return nil, "", fmt.Errorf("encode sidecar row key for %s: %w", table.Name, err)
		}
		headRow, err := reader.ReadRow(ctx, store.TableRowHeads, spanner.Key{table.Name, rowKey}, []string{"LastStepId"})
		if err != nil {
			if spanner.ErrCode(err) != codes.NotFound {
				return nil, "", fmt.Errorf("read %s(%s, %s): %w", store.TableRowHeads, table.Name, rowKey, err)
			}
		} else {
			var stepID spanner.NullString
			if err := headRow.Columns(&stepID); err != nil {
				return nil, "", fmt.Errorf("scan %s(%s, %s): %w", store.TableRowHeads, table.Name, rowKey, err)
			}
			if stepID.Valid {
				retconStepID = stepID.StringVal
			}
		}
	}

	return &RowSnapshot{Columns: cols}, retconStepID, nil
}

// ReadRowAtTimestamp performs an immutable historical MVCC single-use read at ts.
// Returns (snap, expired, err): if ts is older than version retention, expired is true and err is nil.
// For sidecar tables, skips retcon.RowHeads lookup since step IDs are not used for MVCC diffs.
func ReadRowAtTimestamp(ctx context.Context, client *spanner.Client, table store.Table, key spanner.Key, ts time.Time) (*RowSnapshot, bool, error) {
	ro := client.Single().WithTimestampBound(spanner.ReadTimestamp(ts))
	snap, _, err := readRowSnapshot(ctx, ro, table, key, false)
	if err != nil {
		if IsRetentionExpiredError(err) {
			return nil, true, nil
		}
		return nil, false, err
	}
	return snap, false, nil
}

// IsRetentionExpiredError reports whether a Spanner stale-read error indicates the
// requested timestamp is older than the database's version retention period.
func IsRetentionExpiredError(err error) bool {
	if err == nil {
		return false
	}
	code := spanner.ErrCode(err)
	if code != codes.FailedPrecondition && code != codes.OutOfRange {
		return false
	}
	msg := strings.ToLower(err.Error())
	return strings.Contains(msg, "retention") ||
		strings.Contains(msg, "too far in the past") ||
		strings.Contains(msg, "too old") ||
		strings.Contains(msg, "earliest version") ||
		strings.Contains(msg, "garbage collected") ||
		strings.Contains(msg, "expired") ||
		strings.Contains(msg, "before database creation")
}

// IsCheckConstraintViolation reports whether a Spanner commit error indicates a
// CHECK constraint violation. Verified on real Cloud Spanner (docs/spanner-notes.md)
// to return gRPC code OutOfRange with "Check constraint ... is violated".
func IsCheckConstraintViolation(err error) bool {
	if err == nil {
		return false
	}
	code := spanner.ErrCode(err)
	if code != codes.OutOfRange && code != codes.FailedPrecondition && code != codes.InvalidArgument {
		return false
	}
	msg := strings.ToLower(err.Error())
	return strings.Contains(msg, "check constraint")
}

// NewInt64ColumnValue constructs an exact INT64 GenericColumnValue-backed ColumnValue.
func NewInt64ColumnValue(v int64) ColumnValue {
	gcv := spanner.GenericColumnValue{
		Type:  &sppb.Type{Code: sppb.TypeCode_INT64},
		Value: structpb.NewStringValue(strconv.FormatInt(v, 10)),
	}
	cv, _ := ColumnValueFromGeneric(gcv)
	return cv
}

// NewNumericColumnValue constructs an exact NUMERIC GenericColumnValue-backed ColumnValue.
func NewNumericColumnValue(raw string) (ColumnValue, error) {
	r, ok := new(big.Rat).SetString(strings.TrimSpace(raw))
	if !ok {
		return ColumnValue{}, fmt.Errorf("invalid NUMERIC literal %q", raw)
	}
	return columnValueFromRat(r), nil
}

func columnValueFromRat(r *big.Rat) ColumnValue {
	s := formatNumericRat(r)
	gcv := spanner.GenericColumnValue{
		Type:  &sppb.Type{Code: sppb.TypeCode_NUMERIC},
		Value: structpb.NewStringValue(s),
	}
	cv, _ := ColumnValueFromGeneric(gcv)
	return cv
}

// formatNumericRat formats a *big.Rat into a canonical Cloud Spanner NUMERIC decimal string
// (up to 9 fractional digits, trimming trailing fractional zeros and trailing decimal point).
func formatNumericRat(r *big.Rat) string {
	s := spanner.NumericString(r)
	if strings.Contains(s, ".") {
		s = strings.TrimRight(s, "0")
		s = strings.TrimRight(s, ".")
	}
	if s == "" || s == "-0" {
		return "0"
	}
	return s
}

type numericKind int

const (
	numKindUnknown numericKind = iota
	numKindInt64
	numKindNumeric
)

func extractExactNumber(cv ColumnValue) (kind numericKind, i64 int64, rat *big.Rat, err error) {
	if isNullColumnValue(cv) {
		return numKindUnknown, 0, nil, fmt.Errorf("cannot perform arithmetic on NULL value")
	}
	if gcv, ok := cv.Raw.(spanner.GenericColumnValue); ok {
		if gcv.Type == nil || gcv.Value == nil {
			return numKindUnknown, 0, nil, fmt.Errorf("generic column value missing type or value")
		}
		switch gcv.Type.GetCode() {
		case sppb.TypeCode_INT64:
			sv, ok := gcv.Value.Kind.(*structpb.Value_StringValue)
			if !ok {
				return numKindUnknown, 0, nil, fmt.Errorf("INT64 GenericColumnValue has non-string proto value")
			}
			n, parseErr := strconv.ParseInt(sv.StringValue, 10, 64)
			if parseErr != nil {
				return numKindUnknown, 0, nil, fmt.Errorf("parse INT64 %q: %w", sv.StringValue, parseErr)
			}
			return numKindInt64, n, nil, nil
		case sppb.TypeCode_NUMERIC:
			sv, ok := gcv.Value.Kind.(*structpb.Value_StringValue)
			if !ok {
				return numKindUnknown, 0, nil, fmt.Errorf("NUMERIC GenericColumnValue has non-string proto value")
			}
			r, ok := new(big.Rat).SetString(strings.TrimSpace(sv.StringValue))
			if !ok {
				return numKindUnknown, 0, nil, fmt.Errorf("parse NUMERIC %q", sv.StringValue)
			}
			return numKindNumeric, 0, r, nil
		default:
			return numKindUnknown, 0, nil, fmt.Errorf("unsupported Spanner type %s for exact arithmetic (only INT64 and NUMERIC are supported)", gcv.Type.GetCode().String())
		}
	}

	switch v := cv.Raw.(type) {
	case int64:
		return numKindInt64, v, nil, nil
	case int:
		return numKindInt64, int64(v), nil, nil
	case *big.Rat:
		if v == nil {
			return numKindUnknown, 0, nil, fmt.Errorf("nil *big.Rat value")
		}
		return numKindNumeric, 0, new(big.Rat).Set(v), nil
	default:
		return numKindUnknown, 0, nil, fmt.Errorf("unsupported Go value type %T for exact arithmetic", cv.Raw)
	}
}

// NegateColumnValue returns the exact arithmetic negation (-v) of an INT64 or
// NUMERIC ColumnValue. Returns an error on NULL, unsupported types, or INT64 overflow.
func NegateColumnValue(cv ColumnValue) (ColumnValue, error) {
	kind, i64, rat, err := extractExactNumber(cv)
	if err != nil {
		return ColumnValue{}, err
	}
	switch kind {
	case numKindInt64:
		if i64 == math.MinInt64 {
			return ColumnValue{}, fmt.Errorf("INT64 overflow negating %d", i64)
		}
		if _, isGCV := cv.Raw.(spanner.GenericColumnValue); isGCV {
			return NewInt64ColumnValue(-i64), nil
		}
		return NewColumnValue(-i64), nil
	case numKindNumeric:
		neg := new(big.Rat).Neg(rat)
		return columnValueFromRat(neg), nil
	default:
		return ColumnValue{}, fmt.Errorf("unsupported numeric kind")
	}
}

// DeltaPair holds the pre- and post-commit values of one column across one poisoned commit.
type DeltaPair struct {
	Before ColumnValue
	After  ColumnValue
}

// SubtractPoisonDeltas computes exact `current - Σ(after_i - before_i)` for an
// INT64 or NUMERIC column. Returns an error if current or any before_i/after_i
// is NULL, non-numeric, mismatched in type, or overflows INT64.
func SubtractPoisonDeltas(current ColumnValue, pairs []DeltaPair) (ColumnValue, error) {
	if len(pairs) == 0 {
		return current, nil
	}
	kind, curI64, curRat, err := extractExactNumber(current)
	if err != nil {
		return ColumnValue{}, fmt.Errorf("current value: %w", err)
	}
	switch kind {
	case numKindInt64:
		totalDelta := new(big.Int)
		for i, p := range pairs {
			bk, bi, _, err := extractExactNumber(p.Before)
			if err != nil || bk != numKindInt64 {
				return ColumnValue{}, fmt.Errorf("commit %d before value: %v", i, err)
			}
			ak, ai, _, err := extractExactNumber(p.After)
			if err != nil || ak != numKindInt64 {
				return ColumnValue{}, fmt.Errorf("commit %d after value: %v", i, err)
			}
			diff := new(big.Int).Sub(big.NewInt(ai), big.NewInt(bi))
			totalDelta.Add(totalDelta, diff)
		}
		res := new(big.Int).Sub(big.NewInt(curI64), totalDelta)
		if !res.IsInt64() {
			return ColumnValue{}, fmt.Errorf("INT64 overflow computing delta reconciliation result %s", res.String())
		}
		if _, isGCV := current.Raw.(spanner.GenericColumnValue); isGCV {
			return NewInt64ColumnValue(res.Int64()), nil
		}
		return NewColumnValue(res.Int64()), nil

	case numKindNumeric:
		totalDelta := new(big.Rat)
		for i, p := range pairs {
			bk, _, br, err := extractExactNumber(p.Before)
			if err != nil || bk != numKindNumeric {
				return ColumnValue{}, fmt.Errorf("commit %d before value: %v", i, err)
			}
			ak, _, ar, err := extractExactNumber(p.After)
			if err != nil || ak != numKindNumeric {
				return ColumnValue{}, fmt.Errorf("commit %d after value: %v", i, err)
			}
			diff := new(big.Rat).Sub(ar, br)
			totalDelta.Add(totalDelta, diff)
		}
		res := new(big.Rat).Sub(curRat, totalDelta)
		return columnValueFromRat(res), nil

	default:
		return ColumnValue{}, fmt.Errorf("unsupported numeric kind")
	}
}

// convertJSONValueToSpanner converts a JSON-decoded value (e.g. from ReversalConfig.SetColumns)
// into a Go value accepted by Spanner mutations for the target column type.
func convertJSONValueToSpanner(val any, col store.Column) (any, error) {
	if val == nil {
		return nil, nil
	}
	switch strings.ToUpper(strings.TrimSpace(col.BaseType)) {
	case "STRING":
		if s, ok := val.(string); ok {
			return s, nil
		}
		return fmt.Sprint(val), nil
	case "INT64":
		switch v := val.(type) {
		case int64:
			return v, nil
		case int:
			return int64(v), nil
		case float64:
			if math.Trunc(v) != v {
				return nil, fmt.Errorf("non-integer float %v for INT64 column %s", v, col.Name)
			}
			return int64(v), nil
		case json.Number:
			return v.Int64()
		case string:
			return strconv.ParseInt(strings.TrimSpace(v), 10, 64)
		default:
			return nil, fmt.Errorf("cannot convert %T to INT64 for column %s", val, col.Name)
		}
	case "FLOAT64":
		switch v := val.(type) {
		case float64:
			return v, nil
		case int64:
			return float64(v), nil
		case int:
			return float64(v), nil
		case json.Number:
			return v.Float64()
		default:
			return nil, fmt.Errorf("cannot convert %T to FLOAT64 for column %s", val, col.Name)
		}
	case "BOOL":
		if b, ok := val.(bool); ok {
			return b, nil
		}
		return nil, fmt.Errorf("cannot convert %T to BOOL for column %s", val, col.Name)
	case "NUMERIC":
		var s string
		switch v := val.(type) {
		case string:
			s = strings.TrimSpace(v)
		case json.Number:
			s = v.String()
		case float64:
			s = strconv.FormatFloat(v, 'f', -1, 64)
		case int64:
			s = strconv.FormatInt(v, 10)
		case int:
			s = strconv.Itoa(v)
		default:
			return nil, fmt.Errorf("cannot convert %T to NUMERIC for column %s", val, col.Name)
		}
		r, ok := new(big.Rat).SetString(s)
		if !ok {
			return nil, fmt.Errorf("invalid NUMERIC %q for column %s", s, col.Name)
		}
		return r, nil
	case "JSON":
		return spanner.NullJSON{Value: val, Valid: true}, nil
	case "UUID":
		s, ok := val.(string)
		if !ok {
			return nil, fmt.Errorf("cannot convert %T to UUID for column %s", val, col.Name)
		}
		return uuid.Parse(strings.TrimSpace(s))
	case "DATE":
		s, ok := val.(string)
		if !ok {
			return nil, fmt.Errorf("cannot convert %T to DATE for column %s", val, col.Name)
		}
		return civil.ParseDate(strings.TrimSpace(s))
	case "TIMESTAMP":
		s, ok := val.(string)
		if !ok {
			return nil, fmt.Errorf("cannot convert %T to TIMESTAMP for column %s", val, col.Name)
		}
		ts, err := time.Parse(time.RFC3339Nano, strings.TrimSpace(s))
		if err != nil {
			return nil, err
		}
		return ts.UTC(), nil
	case "BYTES":
		s, ok := val.(string)
		if !ok {
			return nil, fmt.Errorf("cannot convert %T to BYTES for column %s", val, col.Name)
		}
		return base64.StdEncoding.DecodeString(s)
	default:
		return val, nil
	}
}
