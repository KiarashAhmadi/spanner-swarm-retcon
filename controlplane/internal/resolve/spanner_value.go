package resolve

import (
	"context"
	"encoding/json"
	"fmt"
	"strconv"
	"strings"
	"time"

	"cloud.google.com/go/spanner"
	sppb "cloud.google.com/go/spanner/apiv1/spannerpb"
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
