package resolve

import (
	"reflect"
	"testing"

	"cloud.google.com/go/spanner"
	sppb "cloud.google.com/go/spanner/apiv1/spannerpb"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/types/known/structpb"
)

func TestColumnValueFromGeneric_EqualityAndDisplay(t *testing.T) {
	intGCV1 := spanner.GenericColumnValue{
		Type:  &sppb.Type{Code: sppb.TypeCode_INT64},
		Value: structpb.NewStringValue("5000"),
	}
	intGCV2 := spanner.GenericColumnValue{
		Type:  &sppb.Type{Code: sppb.TypeCode_INT64},
		Value: structpb.NewStringValue("5000"),
	}
	intGCV3 := spanner.GenericColumnValue{
		Type:  &sppb.Type{Code: sppb.TypeCode_INT64},
		Value: structpb.NewStringValue("6000"),
	}
	strGCV := spanner.GenericColumnValue{
		Type:  &sppb.Type{Code: sppb.TypeCode_STRING},
		Value: structpb.NewStringValue("5000"),
	}
	nullIntGCV := spanner.GenericColumnValue{
		Type:  &sppb.Type{Code: sppb.TypeCode_INT64},
		Value: structpb.NewNullValue(),
	}
	jsonGCV := spanner.GenericColumnValue{
		Type:  &sppb.Type{Code: sppb.TypeCode_JSON},
		Value: structpb.NewStringValue(`{"a":1,"b":"ok"}`),
	}
	vecGCV := spanner.GenericColumnValue{
		Type: &sppb.Type{
			Code:             sppb.TypeCode_ARRAY,
			ArrayElementType: &sppb.Type{Code: sppb.TypeCode_FLOAT32},
		},
		Value: structpb.NewListValue(&structpb.ListValue{
			Values: []*structpb.Value{
				structpb.NewNumberValue(0.25),
				structpb.NewNumberValue(0.75),
			},
		}),
	}

	v1, err := ColumnValueFromGeneric(intGCV1)
	if err != nil {
		t.Fatal(err)
	}
	v2, err := ColumnValueFromGeneric(intGCV2)
	if err != nil {
		t.Fatal(err)
	}
	v3, err := ColumnValueFromGeneric(intGCV3)
	if err != nil {
		t.Fatal(err)
	}
	vs, err := ColumnValueFromGeneric(strGCV)
	if err != nil {
		t.Fatal(err)
	}
	vn, err := ColumnValueFromGeneric(nullIntGCV)
	if err != nil {
		t.Fatal(err)
	}
	vj, err := ColumnValueFromGeneric(jsonGCV)
	if err != nil {
		t.Fatal(err)
	}
	vv, err := ColumnValueFromGeneric(vecGCV)
	if err != nil {
		t.Fatal(err)
	}

	if !v1.Equal(v2) {
		t.Errorf("identical INT64 GenericColumnValues should be equal")
	}
	if v1.Equal(v3) {
		t.Errorf("different INT64 GenericColumnValues should not be equal")
	}
	if v1.Equal(vs) {
		t.Errorf("INT64 '5000' and STRING '5000' should not be equal")
	}
	if v1.Equal(vn) {
		t.Errorf("INT64 5000 and NULL INT64 should not be equal")
	}
	if v1.Display != int64(5000) {
		t.Errorf("INT64 display = %#v, want int64(5000)", v1.Display)
	}
	if vn.Display != nil {
		t.Errorf("NULL display = %#v, want nil", vn.Display)
	}
	wantJSON := map[string]any{"a": float64(1), "b": "ok"}
	if !reflect.DeepEqual(vj.Display, wantJSON) {
		t.Errorf("JSON display = %#v, want %#v", vj.Display, wantJSON)
	}
	wantVec := []any{float64(0.25), float64(0.75)}
	if !reflect.DeepEqual(vv.Display, wantVec) {
		t.Errorf("ARRAY<FLOAT32> display = %#v, want %#v", vv.Display, wantVec)
	}
	if _, ok := v1.Raw.(spanner.GenericColumnValue); !ok {
		t.Errorf("Raw should hold spanner.GenericColumnValue, got %T", v1.Raw)
	}
}

func TestIsRetentionExpiredError(t *testing.T) {
	if !IsRetentionExpiredError(status.Error(codes.FailedPrecondition, "Timestamp is too far in the past; version retention period exceeded")) {
		t.Error("expected retention error to be detected")
	}
	if !IsRetentionExpiredError(status.Error(codes.OutOfRange, "Cannot read at timestamp before database creation")) {
		t.Error("expected before-db-creation error to be detected")
	}
	if IsRetentionExpiredError(status.Error(codes.NotFound, "Row not found")) {
		t.Error("NotFound should not be treated as retention expired")
	}
	if IsRetentionExpiredError(status.Error(codes.Unavailable, "transient network error")) {
		t.Error("Unavailable should not be treated as retention expired")
	}
}
