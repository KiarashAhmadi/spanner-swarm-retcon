package dashboard

import (
	"encoding/json"
	"sort"
	"strconv"
	"time"

	"cloud.google.com/go/spanner"
	sppb "cloud.google.com/go/spanner/apiv1/spannerpb"
	"google.golang.org/protobuf/types/known/structpb"

	"github.com/KiarashAhmadi/spanner-swarm-retcon/controlplane/internal/resolve"
	"github.com/KiarashAhmadi/spanner-swarm-retcon/controlplane/internal/store"
)

// SummarizeGenericValue converts a Spanner GenericColumnValue into a JSON-safe
// display value. ARRAY<FLOAT32> and ARRAY<FLOAT64> values with length > 8 are
// replaced with a VectorSummary placeholder. Empty arrays serialize as [].
// Timestamps are normalized to UTC RFC3339Nano strings.
func SummarizeGenericValue(gcv spanner.GenericColumnValue) any {
	return summarizeValue(gcv.Type, gcv.Value)
}

func summarizeValue(typ *sppb.Type, val *structpb.Value) any {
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
	case sppb.TypeCode_TIMESTAMP:
		if s, ok := val.Kind.(*structpb.Value_StringValue); ok {
			if ts, err := time.Parse(time.RFC3339Nano, s.StringValue); err == nil {
				return ts.UTC().Format(time.RFC3339Nano)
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
			elemType := typ.GetArrayElementType()
			elemCode := elemType.GetCode()
			n := len(lv.ListValue.Values)
			if n > VectorSummaryThreshold {
				switch elemCode {
				case sppb.TypeCode_FLOAT32:
					return VectorSummary{
						Marker:      true,
						Length:      n,
						ElementType: "FLOAT32",
					}
				case sppb.TypeCode_FLOAT64:
					return VectorSummary{
						Marker:      true,
						Length:      n,
						ElementType: "FLOAT64",
					}
				}
			}
			out := make([]any, n)
			for i, elem := range lv.ListValue.Values {
				out[i] = summarizeValue(elemType, elem)
			}
			return out
		}
	}
	return val.AsInterface()
}

// SnapshotToDisplay converts a resolve.RowSnapshot into a JSON-ready column map,
// excluding Retcon tracking columns and summarizing large vector columns.
// Returns nil when snap is nil (row absent at the requested timestamp).
func SnapshotToDisplay(snap *resolve.RowSnapshot) map[string]any {
	if snap == nil {
		return nil
	}
	out := make(map[string]any, len(snap.Columns))
	for col, cv := range snap.Columns {
		if store.IsTrackingColumn(col) {
			continue
		}
		if gcv, ok := cv.Raw.(spanner.GenericColumnValue); ok {
			out[col] = SummarizeGenericValue(gcv)
			continue
		}
		out[col] = summarizeGoValue(cv.Display)
	}
	return out
}

func summarizeGoValue(v any) any {
	switch s := v.(type) {
	case []float32:
		if len(s) > VectorSummaryThreshold {
			return VectorSummary{Marker: true, Length: len(s), ElementType: "FLOAT32"}
		}
	case []float64:
		if len(s) > VectorSummaryThreshold {
			return VectorSummary{Marker: true, Length: len(s), ElementType: "FLOAT64"}
		}
	}
	return v
}

// DiffSnapshots returns the sorted list of non-tracking column names whose
// canonical ColumnValue differs between before and after (comparing full exact
// protobuf-encoded values before vector summarization). Always returns a non-nil slice.
func DiffSnapshots(before, after *resolve.RowSnapshot) []string {
	changed := []string{}
	switch {
	case before == nil && after == nil:
		return changed
	case before == nil:
		for col := range after.Columns {
			if !store.IsTrackingColumn(col) {
				changed = append(changed, col)
			}
		}
	case after == nil:
		for col := range before.Columns {
			if !store.IsTrackingColumn(col) {
				changed = append(changed, col)
			}
		}
	default:
		seen := make(map[string]bool, len(before.Columns)+len(after.Columns))
		for col, bVal := range before.Columns {
			if store.IsTrackingColumn(col) {
				continue
			}
			seen[col] = true
			aVal, ok := after.Columns[col]
			if !ok || !bVal.Equal(aVal) {
				changed = append(changed, col)
			}
		}
		for col := range after.Columns {
			if store.IsTrackingColumn(col) || seen[col] {
				continue
			}
			changed = append(changed, col)
		}
	}
	sort.Strings(changed)
	return changed
}
