package dashboard

import (
	"context"
	"encoding/json"
	"errors"
	"reflect"
	"strings"
	"testing"
	"time"

	"cloud.google.com/go/civil"
	"cloud.google.com/go/spanner"
	sppb "cloud.google.com/go/spanner/apiv1/spannerpb"
	"github.com/google/uuid"
	"google.golang.org/protobuf/types/known/structpb"

	"github.com/KiarashAhmadi/spanner-swarm-retcon/controlplane/internal/resolve"
	"github.com/KiarashAhmadi/spanner-swarm-retcon/controlplane/internal/store"
)

func TestNormalizePageAndPaginate(t *testing.T) {
	p, err := NormalizePage(Page{})
	if err != nil || p.Limit != DefaultLimit || p.Offset != 0 {
		t.Fatalf("default page = (%+v, %v), want ({50 0}, nil)", p, err)
	}

	p, err = NormalizePage(Page{Limit: 999, Offset: 10})
	if err != nil || p.Limit != MaxLimit || p.Offset != 10 {
		t.Fatalf("capped page = (%+v, %v), want ({200 10}, nil)", p, err)
	}

	if _, err := NormalizePage(Page{Limit: -1}); !errors.Is(err, ErrInvalidInput) {
		t.Fatalf("negative limit err = %v, want ErrInvalidInput", err)
	}
	if _, err := NormalizePage(Page{Limit: 10, Offset: -5}); !errors.Is(err, ErrInvalidInput) {
		t.Fatalf("negative offset err = %v, want ErrInvalidInput", err)
	}

	trimmed, hasMore, next := paginate([]string{"a", "b", "c"}, Page{Limit: 2, Offset: 4})
	if !hasMore || next != 6 || !reflect.DeepEqual(trimmed, []string{"a", "b"}) {
		t.Fatalf("paginate hasMore = (%v, %v, %d), want ([a b], true, 6)", trimmed, hasMore, next)
	}

	trimmed, hasMore, next = paginate([]string{"a"}, Page{Limit: 2, Offset: 4})
	if hasMore || next != 5 || !reflect.DeepEqual(trimmed, []string{"a"}) {
		t.Fatalf("paginate last page = (%v, %v, %d), want ([a], false, 5)", trimmed, hasMore, next)
	}

	trimmed, hasMore, next = paginate[string](nil, Page{Limit: 2, Offset: 0})
	if trimmed == nil || len(trimmed) != 0 || hasMore || next != 0 {
		t.Fatalf("paginate nil = (%#v, %v, %d), want non-nil empty slice", trimmed, hasMore, next)
	}
}

func TestNormalizeLineageOptionsAndValidators(t *testing.T) {
	opts, err := NormalizeLineageOptions(LineageOptions{})
	if err != nil || opts.Direction != DirectionBoth || opts.MaxDepth != DefaultMaxDepth || opts.MaxNodes != DefaultMaxNodes {
		t.Fatalf("default lineage opts = (%+v, %v)", opts, err)
	}

	opts, err = NormalizeLineageOptions(LineageOptions{
		Direction:   "FORWARD",
		MaxDepth:    0,
		HasMaxDepth: true,
		MaxNodes:    9999,
	})
	if err != nil || opts.Direction != DirectionForward || opts.MaxDepth != 0 || opts.MaxNodes != MaxLineageNodes {
		t.Fatalf("bounded lineage opts = (%+v, %v)", opts, err)
	}

	opts, err = NormalizeLineageOptions(LineageOptions{Direction: "upstream", MaxDepth: 100, HasMaxDepth: true})
	if err != nil || opts.MaxDepth != MaxLineageDepth {
		t.Fatalf("depth-capped lineage opts = (%+v, %v)", opts, err)
	}

	if _, err := NormalizeLineageOptions(LineageOptions{Direction: "sideways"}); !errors.Is(err, ErrInvalidInput) {
		t.Fatalf("invalid direction err = %v, want ErrInvalidInput", err)
	}
	if _, err := NormalizeLineageOptions(LineageOptions{MaxDepth: -1, HasMaxDepth: true}); !errors.Is(err, ErrInvalidInput) {
		t.Fatalf("negative max_depth err = %v, want ErrInvalidInput", err)
	}
	if _, err := NormalizeLineageOptions(LineageOptions{MaxNodes: -1}); !errors.Is(err, ErrInvalidInput) {
		t.Fatalf("negative max_nodes err = %v, want ErrInvalidInput", err)
	}

	if err := ValidateIncidentPhase(""); err != nil {
		t.Fatalf("empty phase rejected: %v", err)
	}
	if err := ValidateIncidentPhase(store.IncidentPhaseContained); err != nil {
		t.Fatalf("valid phase rejected: %v", err)
	}
	if err := ValidateIncidentPhase("BOGUS"); !errors.Is(err, ErrInvalidInput) {
		t.Fatalf("invalid phase err = %v, want ErrInvalidInput", err)
	}

	if err := ValidateStepFilter(StepFilter{Kind: store.StepKindAgent, Status: store.StepStatusClean}); err != nil {
		t.Fatalf("valid step filter rejected: %v", err)
	}
	if err := ValidateStepFilter(StepFilter{Kind: "NOPE"}); !errors.Is(err, ErrInvalidInput) {
		t.Fatalf("invalid kind err = %v, want ErrInvalidInput", err)
	}
	if err := ValidateStepFilter(StepFilter{Status: "NOPE"}); !errors.Is(err, ErrInvalidInput) {
		t.Fatalf("invalid status err = %v, want ErrInvalidInput", err)
	}

	if !IsVectorColumn(store.Column{SpannerType: "ARRAY<FLOAT32>(vector_length=>768)"}) {
		t.Fatalf("expected FLOAT32 vector column")
	}
	if !IsVectorColumn(store.Column{SpannerType: "array< float64 >"}) {
		t.Fatalf("expected FLOAT64 vector column")
	}
	if IsVectorColumn(store.Column{SpannerType: "ARRAY<STRING(128)>"}) {
		t.Fatalf("ARRAY<STRING> should not be flagged as vector")
	}

	base := time.Date(2026, 12, 26, 12, 0, 10, 0, time.UTC)
	if got := ComputeLagSeconds(base, base.Add(-1500*time.Millisecond), store.StreamStateRunning); got != 1.5 {
		t.Fatalf("running lag = %v, want 1.5", got)
	}
	if got := ComputeLagSeconds(base, base.Add(2*time.Second), store.StreamStateRunning); got != 0 {
		t.Fatalf("negative lag should clamp to 0, got %v", got)
	}
	if got := ComputeLagSeconds(base, base.Add(-time.Hour), store.StreamStateFinished); got != 0 {
		t.Fatalf("finished lag = %v, want 0", got)
	}

	ts, err := ParseCommitTimestamp("2026-12-26T14:00:00.123456+02:00")
	if err != nil || ts.Location() != time.UTC || ts.Hour() != 12 {
		t.Fatalf("ParseCommitTimestamp = (%v, %v), want UTC 12:00", ts, err)
	}
	if _, err := ParseCommitTimestamp(""); !errors.Is(err, ErrInvalidInput) {
		t.Fatalf("empty commit_ts err = %v, want ErrInvalidInput", err)
	}
	if _, err := ParseCommitTimestamp("not-a-ts"); !errors.Is(err, ErrInvalidInput) {
		t.Fatalf("bad commit_ts err = %v, want ErrInvalidInput", err)
	}
	if err := ValidateDiffTimestamp(base, base); err != nil {
		t.Fatalf("equal diff timestamp rejected: %v", err)
	}
	if err := ValidateDiffTimestamp(base.Add(-time.Second), base); err != nil {
		t.Fatalf("past diff timestamp rejected: %v", err)
	}
	if err := ValidateDiffTimestamp(base.Add(time.Microsecond), base); !errors.Is(err, ErrInvalidInput) {
		t.Fatalf("future diff timestamp err = %v, want ErrInvalidInput", err)
	}
	if err := ValidateDiffTimestamp(time.Time{}, base); !errors.Is(err, ErrInvalidInput) {
		t.Fatalf("zero diff timestamp err = %v, want ErrInvalidInput", err)
	}
}

func makeFloatArrayGCV(elemCode sppb.TypeCode, vals []float64) spanner.GenericColumnValue {
	pbVals := make([]*structpb.Value, len(vals))
	for i, v := range vals {
		pbVals[i] = structpb.NewNumberValue(v)
	}
	return spanner.GenericColumnValue{
		Type: &sppb.Type{
			Code:             sppb.TypeCode_ARRAY,
			ArrayElementType: &sppb.Type{Code: elemCode},
		},
		Value: structpb.NewListValue(&structpb.ListValue{Values: pbVals}),
	}
}

func TestSummarizeGenericValue_VectorsAndTypes(t *testing.T) {
	// Length == 8 is NOT summarized.
	short := SummarizeGenericValue(makeFloatArrayGCV(sppb.TypeCode_FLOAT32, []float64{1, 2, 3, 4, 5, 6, 7, 8}))
	if sl, ok := short.([]any); !ok || len(sl) != 8 {
		t.Fatalf("len 8 FLOAT32 = %#v, want 8-element slice", short)
	}

	// Length == 9 FLOAT32 IS summarized.
	long32 := SummarizeGenericValue(makeFloatArrayGCV(sppb.TypeCode_FLOAT32, make([]float64, 9)))
	want32 := VectorSummary{Marker: true, Length: 9, ElementType: "FLOAT32"}
	if long32 != want32 {
		t.Fatalf("len 9 FLOAT32 = %#v, want %#v", long32, want32)
	}

	// Verify exact JSON shape of VectorSummary.
	b, err := json.Marshal(long32)
	if err != nil {
		t.Fatalf("marshal VectorSummary: %v", err)
	}
	if string(b) != `{"__retcon_vector__":true,"length":9,"element_type":"FLOAT32"}` {
		t.Fatalf("VectorSummary JSON = %s", string(b))
	}

	// Length == 768 FLOAT64 IS summarized.
	long64 := SummarizeGenericValue(makeFloatArrayGCV(sppb.TypeCode_FLOAT64, make([]float64, 768)))
	if long64 != (VectorSummary{Marker: true, Length: 768, ElementType: "FLOAT64"}) {
		t.Fatalf("len 768 FLOAT64 = %#v", long64)
	}

	// Empty array serializes as [] (non-nil).
	empty := SummarizeGenericValue(makeFloatArrayGCV(sppb.TypeCode_FLOAT32, nil))
	if sl, ok := empty.([]any); !ok || sl == nil || len(sl) != 0 {
		t.Fatalf("empty array = %#v, want non-nil empty slice", empty)
	}

	// Null vector returns nil.
	nullVec := SummarizeGenericValue(spanner.GenericColumnValue{
		Type:  &sppb.Type{Code: sppb.TypeCode_ARRAY, ArrayElementType: &sppb.Type{Code: sppb.TypeCode_FLOAT32}},
		Value: structpb.NewNullValue(),
	})
	if nullVec != nil {
		t.Fatalf("null vector = %#v, want nil", nullVec)
	}

	// Non-numeric array of length 10 is NOT summarized.
	strVals := make([]*structpb.Value, 10)
	for i := range strVals {
		strVals[i] = structpb.NewStringValue("x")
	}
	strArr := SummarizeGenericValue(spanner.GenericColumnValue{
		Type:  &sppb.Type{Code: sppb.TypeCode_ARRAY, ArrayElementType: &sppb.Type{Code: sppb.TypeCode_STRING}},
		Value: structpb.NewListValue(&structpb.ListValue{Values: strVals}),
	})
	if sl, ok := strArr.([]any); !ok || len(sl) != 10 {
		t.Fatalf("len 10 STRING array = %#v, want 10-element slice", strArr)
	}

	// INT64 decodes from Spanner decimal string to int64.
	i64 := SummarizeGenericValue(spanner.GenericColumnValue{
		Type:  &sppb.Type{Code: sppb.TypeCode_INT64},
		Value: structpb.NewStringValue("4200"),
	})
	if i64 != int64(4200) {
		t.Fatalf("INT64 = %#v, want int64(4200)", i64)
	}

	// JSON decodes into structured Go value.
	jv := SummarizeGenericValue(spanner.GenericColumnValue{
		Type:  &sppb.Type{Code: sppb.TypeCode_JSON},
		Value: structpb.NewStringValue(`{"k":"v"}`),
	})
	if !reflect.DeepEqual(jv, map[string]any{"k": "v"}) {
		t.Fatalf("JSON = %#v", jv)
	}

	// TIMESTAMP normalizes to UTC.
	tv := SummarizeGenericValue(spanner.GenericColumnValue{
		Type:  &sppb.Type{Code: sppb.TypeCode_TIMESTAMP},
		Value: structpb.NewStringValue("2026-12-26T15:30:00+02:00"),
	})
	if tv != "2026-12-26T13:30:00Z" {
		t.Fatalf("TIMESTAMP = %#v, want 2026-12-26T13:30:00Z", tv)
	}
}

func TestDiffSnapshots_VectorComparisonAndTrackingExclusion(t *testing.T) {
	v1 := make([]float64, 12)
	v2 := make([]float64, 12)
	v2[7] = 0.25

	cvStr := func(s string) resolve.ColumnValue {
		cv, err := resolve.ColumnValueFromGeneric(spanner.GenericColumnValue{
			Type:  &sppb.Type{Code: sppb.TypeCode_STRING},
			Value: structpb.NewStringValue(s),
		})
		if err != nil {
			t.Fatal(err)
		}
		return cv
	}
	cvVec := func(vs []float64) resolve.ColumnValue {
		cv, err := resolve.ColumnValueFromGeneric(makeFloatArrayGCV(sppb.TypeCode_FLOAT32, vs))
		if err != nil {
			t.Fatal(err)
		}
		return cv
	}

	before := &resolve.RowSnapshot{Columns: map[string]resolve.ColumnValue{
		"EmbeddingId":           cvStr("m1"),
		"Content":               cvStr("same"),
		"Embedding":             cvVec(v1),
		store.ColRetconStepID:   cvStr("step-1"),
		store.ColRetconCommitTs: cvStr("2026-12-26T00:00:00Z"),
	}}
	afterSame := &resolve.RowSnapshot{Columns: map[string]resolve.ColumnValue{
		"EmbeddingId":           cvStr("m1"),
		"Content":               cvStr("same"),
		"Embedding":             cvVec(v1),
		store.ColRetconStepID:   cvStr("step-2"),
		store.ColRetconCommitTs: cvStr("2026-12-26T00:01:00Z"),
	}}
	afterDiffVec := &resolve.RowSnapshot{Columns: map[string]resolve.ColumnValue{
		"EmbeddingId":           cvStr("m1"),
		"Content":               cvStr("updated"),
		"Embedding":             cvVec(v2),
		store.ColRetconStepID:   cvStr("step-3"),
		store.ColRetconCommitTs: cvStr("2026-12-26T00:02:00Z"),
	}}

	// Only tracking columns changed -> empty non-nil changed_columns.
	if got := DiffSnapshots(before, afterSame); got == nil || len(got) != 0 {
		t.Fatalf("same data diff = %#v, want empty non-nil slice", got)
	}

	// Same-length but modified vector MUST be detected in changed_columns, yet summarized in display.
	if got := DiffSnapshots(before, afterDiffVec); !reflect.DeepEqual(got, []string{"Content", "Embedding"}) {
		t.Fatalf("diff with changed vector = %v, want [Content Embedding]", got)
	}
	disp := SnapshotToDisplay(afterDiffVec)
	if _, hasTracking := disp[store.ColRetconStepID]; hasTracking {
		t.Fatalf("display map leaked tracking column")
	}
	if disp["Embedding"] != (VectorSummary{Marker: true, Length: 12, ElementType: "FLOAT32"}) {
		t.Fatalf("display vector = %#v, want VectorSummary", disp["Embedding"])
	}

	// Insert (before == nil) and Delete (after == nil).
	if got := DiffSnapshots(nil, before); !reflect.DeepEqual(got, []string{"Content", "Embedding", "EmbeddingId"}) {
		t.Fatalf("insert diff = %v", got)
	}
	if got := DiffSnapshots(before, nil); !reflect.DeepEqual(got, []string{"Content", "Embedding", "EmbeddingId"}) {
		t.Fatalf("delete diff = %v", got)
	}
	if got := DiffSnapshots(nil, nil); got == nil || len(got) != 0 {
		t.Fatalf("nil/nil diff = %#v, want empty non-nil slice", got)
	}
	if SnapshotToDisplay(nil) != nil {
		t.Fatalf("SnapshotToDisplay(nil) must be nil")
	}
}

func TestComputeTableRowDiff_RetentionExpiredAndTimestamps(t *testing.T) {
	ct := time.Date(2026, 12, 26, 12, 0, 0, 500_000, time.UTC)
	beforeTs := ct.Add(-time.Microsecond)
	afterSnap := &resolve.RowSnapshot{Columns: map[string]resolve.ColumnValue{
		"Name": resolve.NewColumnValue("Ada"),
	}}

	// Before read expired, after read present -> retention_expired=true, explicit nil maps, non-nil empty slice.
	diff, err := computeTableRowDiff(context.Background(), "Entities", `["e1"]`, ct, func(_ context.Context, ts time.Time) (*resolve.RowSnapshot, bool, error) {
		switch {
		case ts.Equal(beforeTs):
			return nil, true, nil
		case ts.Equal(ct):
			return afterSnap, false, nil
		default:
			t.Errorf("unexpected read timestamp %s", ts)
			return nil, false, nil
		}
	})
	if err != nil {
		t.Fatalf("before-expired err = %v", err)
	}
	if !diff.RetentionExpired || diff.Before != nil || diff.After != nil || diff.ChangedColumns == nil || len(diff.ChangedColumns) != 0 {
		t.Fatalf("before-expired diff = %+v", diff)
	}

	// After read expired -> retention_expired=true.
	diff, err = computeTableRowDiff(context.Background(), "Entities", `["e1"]`, ct, func(_ context.Context, ts time.Time) (*resolve.RowSnapshot, bool, error) {
		return nil, ts.Equal(ct), nil
	})
	if err != nil || !diff.RetentionExpired {
		t.Fatalf("after-expired = (%+v, %v), want retention_expired=true", diff, err)
	}

	// Both absent (NotFound) -> retention_expired=false, nil maps, non-nil empty slice.
	diff, err = computeTableRowDiff(context.Background(), "Entities", `["e1"]`, ct, func(_ context.Context, _ time.Time) (*resolve.RowSnapshot, bool, error) {
		return nil, false, nil
	})
	if err != nil || diff.RetentionExpired || diff.Before != nil || diff.After != nil || diff.ChangedColumns == nil || len(diff.ChangedColumns) != 0 {
		t.Fatalf("absent diff = (%+v, %v)", diff, err)
	}

	// Read errors propagate without masking as retention_expired.
	wantErr := errors.New("rpc unavailable")
	if _, err := computeTableRowDiff(context.Background(), "Entities", `["e1"]`, ct, func(_ context.Context, ts time.Time) (*resolve.RowSnapshot, bool, error) {
		if ts.Equal(beforeTs) {
			return nil, false, wantErr
		}
		return afterSnap, false, nil
	}); !errors.Is(err, wantErr) {
		t.Fatalf("before error = %v, want %v", err, wantErr)
	}
	if _, err := computeTableRowDiff(context.Background(), "Entities", `["e1"]`, ct, func(_ context.Context, ts time.Time) (*resolve.RowSnapshot, bool, error) {
		if ts.Equal(ct) {
			return nil, false, wantErr
		}
		return nil, false, nil
	}); !errors.Is(err, wantErr) {
		t.Fatalf("after error = %v, want %v", err, wantErr)
	}
}

func TestQuoteIdentAndBuildTableRowsQuery_Safety(t *testing.T) {
	badIdents := []string{
		"",
		"123abc",
		"Entities; DROP TABLE retcon.AgentSteps;--",
		"Entities` UNION SELECT 1--",
		"a.b",
		"Entities ",
		"foo-bar",
	}
	for _, bad := range badIdents {
		if _, err := QuoteIdent(bad); !errors.Is(err, ErrInvalidInput) {
			t.Errorf("QuoteIdent(%q) = %v, want ErrInvalidInput", bad, err)
		}
	}
	if got, err := QuoteIdent("Entity_Links2"); err != nil || got != "`Entity_Links2`" {
		t.Fatalf("QuoteIdent(Entity_Links2) = (%q, %v)", got, err)
	}

	// Table-name validation and segment quoting for default & named schemas.
	for _, tc := range []struct {
		in   string
		want string
	}{
		{"Entities", "`Entities`"},
		{"app.Assets", "`app`.`Assets`"},
		{"_s1.Table_2", "`_s1`.`Table_2`"},
	} {
		if !IsValidTableName(tc.in) {
			t.Errorf("IsValidTableName(%q) = false, want true", tc.in)
		}
		if got, err := QuoteTableName(tc.in); err != nil || got != tc.want {
			t.Errorf("QuoteTableName(%q) = (%q, %v), want (%q, nil)", tc.in, got, err, tc.want)
		}
	}
	for _, bad := range []string{
		"",
		".",
		"app.",
		".Assets",
		"a.b.c",
		"123abc",
		"app.123",
		"Entities; DROP TABLE retcon.Incidents;--",
		"app.Assets` UNION SELECT 1--",
		"app.bad-name",
		"Entities ",
	} {
		if IsValidTableName(bad) {
			t.Errorf("IsValidTableName(%q) = true, want false", bad)
		}
		if _, err := QuoteTableName(bad); !errors.Is(err, ErrInvalidInput) {
			t.Errorf("QuoteTableName(%q) = %v, want ErrInvalidInput", bad, err)
		}
	}

	// Unsafe table/column name rejected by buildTableRowsQuery even if caller bypassed LoadCatalog.
	badTbl := store.Table{
		Name:       "Entities; DROP TABLE retcon.Incidents",
		PrimaryKey: []store.Column{{Name: "EntityId", BaseType: "STRING", IsPrimaryKey: true}},
		Columns:    []store.Column{{Name: "EntityId", BaseType: "STRING", IsPrimaryKey: true}},
	}
	if _, err := buildTableRowsQuery(badTbl, TableRowFilter{Page: Page{Limit: 10}}, nil, nil); !errors.Is(err, ErrInvalidInput) {
		t.Fatalf("expected ErrInvalidInput for unsafe table name, got %v", err)
	}

	// Named-schema table app.Assets quotes each segment separately.
	assetTbl := store.Table{
		Name:       "app.Assets",
		Schema:     "app",
		RawName:    "Assets",
		PrimaryKey: []store.Column{{Name: "AssetId", BaseType: "STRING", IsPrimaryKey: true, KeyOrdinal: 1}},
		Columns: []store.Column{
			{Name: "AssetId", BaseType: "STRING", IsPrimaryKey: true, KeyOrdinal: 1},
			{Name: "Status", BaseType: "STRING"},
			{Name: store.ColRetconStepID, BaseType: "STRING"},
			{Name: store.ColRetconCommitTs, BaseType: "TIMESTAMP"},
		},
	}
	assetStmt, err := buildTableRowsQuery(assetTbl, TableRowFilter{Page: Page{Limit: 10}}, nil, nil)
	if err != nil {
		t.Fatalf("buildTableRowsQuery(app.Assets): %v", err)
	}
	if !strings.Contains(assetStmt.SQL, "FROM `app`.`Assets` AS t") {
		t.Fatalf("expected segment-quoted table in SQL: %s", assetStmt.SQL)
	}

	// Composite PK (STRING, INT64) with exact RowKey + pk injection string + quarantined=true.
	tbl := store.Table{
		Name: "Items",
		PrimaryKey: []store.Column{
			{Name: "TenantId", BaseType: "STRING", IsPrimaryKey: true, KeyOrdinal: 1},
			{Name: "Seq", BaseType: "INT64", IsPrimaryKey: true, KeyOrdinal: 2},
		},
		Columns: []store.Column{
			{Name: "TenantId", BaseType: "STRING", IsPrimaryKey: true, KeyOrdinal: 1},
			{Name: "Seq", BaseType: "INT64", IsPrimaryKey: true, KeyOrdinal: 2},
			{Name: "Label", BaseType: "STRING"},
			{Name: store.ColRetconStepID, BaseType: "STRING"},
			{Name: store.ColRetconCommitTs, BaseType: "TIMESTAMP"},
		},
	}

	qTrue := true
	evilPK := `["t1'; DROP TABLE retcon.Incidents;--","42"]`
	stmt, err := buildTableRowsQuery(tbl, TableRowFilter{
		PK:          evilPK,
		StepID:      "step-1",
		Quarantined: &qTrue,
		Page:        Page{Limit: 25, Offset: 50},
	}, [][]any{{"t1", int64(7)}}, nil)
	if err != nil {
		t.Fatalf("buildTableRowsQuery: %v", err)
	}
	if strings.Contains(stmt.SQL, "DROP TABLE") {
		t.Fatalf("SQL interpolated user pk value: %s", stmt.SQL)
	}
	if !strings.Contains(stmt.SQL, "FROM q JOIN@{JOIN_METHOD=APPLY_JOIN} `Items` AS t") {
		t.Fatalf("expected APPLY_JOIN against quoted table: %s", stmt.SQL)
	}
	if stmt.Params["pkExact0"] != "t1'; DROP TABLE retcon.Incidents;--" || stmt.Params["pkExact1"] != int64(42) {
		t.Fatalf("unexpected pkExact params: %#v", stmt.Params)
	}
	if !reflect.DeepEqual(stmt.Params["qPK0"], []string{"t1"}) || !reflect.DeepEqual(stmt.Params["qPK1"], []int64{7}) {
		t.Fatalf("unexpected typed qPK arrays: %#v", stmt.Params)
	}
	if stmt.Params["fetchLimit"] != int64(26) || stmt.Params["offset"] != int64(50) {
		t.Fatalf("unexpected pagination params: %#v", stmt.Params)
	}

	// Substring PK (non-JSON) + quarantined=false.
	qFalse := false
	stmt, err = buildTableRowsQuery(tbl, TableRowFilter{
		PK:          "t1",
		Quarantined: &qFalse,
		Page:        Page{Limit: 10, Offset: 0},
	}, [][]any{{"t1", int64(7)}}, nil)
	if err != nil {
		t.Fatalf("buildTableRowsQuery quarantined=false: %v", err)
	}
	if _, hasExact := stmt.Params["pkExact0"]; hasExact {
		t.Fatalf("non-JSON pk should not populate pkExact0")
	}
	if !strings.Contains(stmt.SQL, "NOT EXISTS (SELECT 1 FROM q WHERE") {
		t.Fatalf("expected NOT EXISTS clause: %s", stmt.SQL)
	}
}

// --- Offline lineage BFS tests ---

type fakeLineageReader struct {
	steps       map[string]StepSummary
	restored    map[string]map[rowRef]time.Time // incidentID -> ref -> restoredTs
	inputs      []stepInputRecord
	writes      []rowWriteRecord
	quarantined map[rowRef]string
	handoffs    []HandoffSummary
	actions     []ActionSummary
}

func (f *fakeLineageReader) GetSteps(_ context.Context, ids []string) (map[string]StepSummary, error) {
	out := make(map[string]StepSummary, len(ids))
	for _, id := range ids {
		if st, ok := f.steps[id]; ok {
			out[id] = st
		}
	}
	return out, nil
}

func (f *fakeLineageReader) GetRestoredRows(_ context.Context, incidentID string) (map[rowRef]time.Time, error) {
	if m, ok := f.restored[incidentID]; ok {
		return m, nil
	}
	return map[rowRef]time.Time{}, nil
}

func (f *fakeLineageReader) QueryOutgoingInputs(_ context.Context, srcIDs []string) ([]stepInputRecord, error) {
	set := make(map[string]bool, len(srcIDs))
	for _, id := range srcIDs {
		set[id] = true
	}
	var out []stepInputRecord
	for _, in := range f.inputs {
		if set[in.SourceStepID] {
			out = append(out, in)
		}
	}
	return out, nil
}

func (f *fakeLineageReader) QueryIncomingInputs(_ context.Context, stepIDs []string) ([]stepInputRecord, error) {
	set := make(map[string]bool, len(stepIDs))
	for _, id := range stepIDs {
		set[id] = true
	}
	var out []stepInputRecord
	for _, in := range f.inputs {
		if set[in.StepID] {
			out = append(out, in)
		}
	}
	return out, nil
}

func (f *fakeLineageReader) QueryRowWritesBySteps(_ context.Context, stepIDs []string) ([]rowWriteRecord, error) {
	set := make(map[string]bool, len(stepIDs))
	for _, id := range stepIDs {
		set[id] = true
	}
	var out []rowWriteRecord
	for _, w := range f.writes {
		if set[w.StepID] {
			out = append(out, w)
		}
	}
	return out, nil
}

func (f *fakeLineageReader) QueryForwardRowCarry(_ context.Context, queries []forwardRowCarryQuery) ([]stepInputRecord, error) {
	var out []stepInputRecord
	for _, q := range queries {
		for _, in := range f.inputs {
			if in.Kind != store.InputKindRead || in.Table != q.Ref.Table || in.RowKey != q.Ref.RowKey {
				continue
			}
			if in.SnapshotTs.Before(q.MinTs) {
				continue
			}
			if q.HasUpper && !in.SnapshotTs.Before(q.UpperBound) {
				continue
			}
			out = append(out, in)
		}
	}
	return out, nil
}

func (f *fakeLineageReader) QueryUpstreamRowCarry(_ context.Context, queries []upstreamRowCarryQuery) ([]rowWriteRecord, error) {
	var out []rowWriteRecord
	for _, q := range queries {
		for _, w := range f.writes {
			if w.Table != q.Ref.Table || w.RowKey != q.Ref.RowKey {
				continue
			}
			if w.CommitTs.After(q.MaxTs) {
				continue
			}
			if q.HasLower && !w.CommitTs.After(q.LowerBound) {
				continue
			}
			out = append(out, w)
		}
	}
	return out, nil
}

func (f *fakeLineageReader) QueryActiveQuarantinedRows(_ context.Context, refs []rowRef) (map[rowRef]string, error) {
	out := make(map[rowRef]string)
	for _, ref := range refs {
		if inc, ok := f.quarantined[ref]; ok {
			out[ref] = inc
		}
	}
	return out, nil
}

func (f *fakeLineageReader) QueryHandoffsBySteps(_ context.Context, stepIDs []string) ([]HandoffSummary, error) {
	set := make(map[string]bool, len(stepIDs))
	for _, id := range stepIDs {
		set[id] = true
	}
	var out []HandoffSummary
	for _, h := range f.handoffs {
		if set[h.StepID] {
			out = append(out, h)
		}
	}
	return out, nil
}

func (f *fakeLineageReader) QueryActionsBySteps(_ context.Context, stepIDs []string) ([]ActionSummary, error) {
	set := make(map[string]bool, len(stepIDs))
	for _, id := range stepIDs {
		set[id] = true
	}
	var out []ActionSummary
	for _, a := range f.actions {
		if set[a.StepID] {
			out = append(out, a)
		}
	}
	return out, nil
}

func TestTraverseLineage_ForwardUpstreamRowCarryAndRestoredCutoff(t *testing.T) {
	t0 := time.Date(2026, 12, 26, 10, 0, 0, 0, time.UTC)
	mkStep := func(id string, seq int64, offset time.Duration, status, inc string) StepSummary {
		return StepSummary{
			StepID:     id,
			AgentID:    "agent-" + id,
			RunID:      "run-1",
			TurnSeq:    seq,
			Kind:       store.StepKindAgent,
			Status:     status,
			IncidentID: inc,
			CommitTs:   t0.Add(offset),
		}
	}

	// Graph:
	//   untracked -> s0 (READ Entities ["e1"] at t0+1s)
	//   s0 writes Entities ["e1"] at t0+2s
	//   s0 -> s1 (TURN at t0+3s), s1 quarantined in inc-1, writes Records ["r1"] at t0+4s
	//   s_clean writes Records ["r1"] at t0+5s (blind partial overwrite of RetconStepId)
	//   s2 reads Records ["r1"] at t0+6s (SourceStepId=s_clean) -> ROW_CARRY from s1!
	//   s2 -> s3 (HANDOFF h1 at t0+7s)
	//   Records ["r1"] restored at t0+8s for inc-1
	//   s_after reads Records ["r1"] at t0+9s (SourceStepId=s_clean) -> NOT reached from s1 (past RestoredTs)
	r := &fakeLineageReader{
		steps: map[string]StepSummary{
			"s0":      mkStep("s0", 1, 2*time.Second, store.StepStatusClean, ""),
			"s1":      mkStep("s1", 2, 4*time.Second, store.StepStatusQuarantined, "inc-1"),
			"s_clean": mkStep("s_clean", 1, 5*time.Second, store.StepStatusClean, ""),
			"s2":      mkStep("s2", 1, 6*time.Second, store.StepStatusQuarantined, "inc-1"),
			"s3":      mkStep("s3", 1, 7*time.Second, store.StepStatusQuarantined, "inc-1"),
			"s_after": mkStep("s_after", 1, 9*time.Second, store.StepStatusClean, ""),
		},
		restored: map[string]map[rowRef]time.Time{
			"inc-1": {{Table: "Records", RowKey: `["r1"]`}: t0.Add(8 * time.Second)},
		},
		inputs: []stepInputRecord{
			{SourceStepID: store.UntrackedSourceStepID, StepID: "s0", Kind: store.InputKindRead, Table: "Entities", RowKey: `["e1"]`, SnapshotTs: t0.Add(1 * time.Second)},
			{SourceStepID: "s0", StepID: "s1", Kind: store.InputKindTurn, RowKey: "s1", SnapshotTs: t0.Add(3 * time.Second)},
			{SourceStepID: "s_clean", StepID: "s2", Kind: store.InputKindRead, Table: "Records", RowKey: `["r1"]`, SnapshotTs: t0.Add(6 * time.Second)},
			{SourceStepID: "s2", StepID: "s3", Kind: store.InputKindHandoff, RowKey: "h1", SnapshotTs: t0.Add(7 * time.Second)},
			{SourceStepID: "s_clean", StepID: "s_after", Kind: store.InputKindRead, Table: "Records", RowKey: `["r1"]`, SnapshotTs: t0.Add(9 * time.Second)},
		},
		writes: []rowWriteRecord{
			{StepID: "s0", Table: "Entities", RowKey: `["e1"]`, Op: store.OpInsert, CommitTs: t0.Add(2 * time.Second)},
			{StepID: "s1", Table: "Records", RowKey: `["r1"]`, Op: store.OpUpdate, CommitTs: t0.Add(4 * time.Second)},
			{StepID: "s_clean", Table: "Records", RowKey: `["r1"]`, Op: store.OpUpdate, CommitTs: t0.Add(5 * time.Second)},
		},
		quarantined: map[rowRef]string{
			{Table: "Records", RowKey: `["r1"]`}: "inc-1",
		},
		handoffs: []HandoffSummary{
			{HandoffID: "h1", StepID: "s2", ToAgent: "agent-s3", Status: store.HandoffStatusConsumed, ConsumedByStepID: "s3", CreatedAt: t0.Add(6 * time.Second)},
		},
		actions: []ActionSummary{
			{ActionID: "a1", StepID: "s3", ActionType: "dispatch_webhook", Status: store.ActionStatusCancelled, CreatedAt: t0.Add(7 * time.Second)},
		},
	}

	// 1. Bidirectional from s1.
	g, err := traverseLineage(context.Background(), r, "s1", LineageOptions{})
	if err != nil {
		t.Fatalf("traverseLineage(both): %v", err)
	}
	if g.Truncated {
		t.Fatalf("expected truncated=false")
	}
	nodeDepth := make(map[string]int)
	nodeRel := make(map[string]string)
	for _, n := range g.Nodes {
		nodeDepth[n.StepID] = n.Depth
		nodeRel[n.StepID] = n.Relation
	}
	wantDepth := map[string]int{"s0": -1, "s1": 0, "s2": 1, "s3": 2}
	if !reflect.DeepEqual(nodeDepth, wantDepth) {
		t.Fatalf("node depths = %v, want %v (s_clean/s_after/untracked must be absent)", nodeDepth, wantDepth)
	}
	if nodeRel["s0"] != RelationUpstream || nodeRel["s1"] != RelationRoot || nodeRel["s2"] != RelationDownstream {
		t.Fatalf("unexpected relations: %v", nodeRel)
	}

	var sawTurn, sawCarry, sawHandoff bool
	for _, e := range g.Edges {
		switch {
		case e.Source == "s0" && e.Target == "s1" && e.Kind == store.InputKindTurn:
			sawTurn = true
		case e.Source == "s1" && e.Target == "s2" && e.Kind == EdgeKindRowCarry && e.Table == "Records" && e.RowKey == `["r1"]`:
			sawCarry = true
		case e.Source == "s2" && e.Target == "s3" && e.Kind == store.InputKindHandoff && e.HandoffID == "h1":
			sawHandoff = true
		}
	}
	if !sawTurn || !sawCarry || !sawHandoff || len(g.Edges) != 3 {
		t.Fatalf("unexpected edges: %+v", g.Edges)
	}
	if len(g.Handoffs) != 1 || g.Handoffs[0].HandoffID != "h1" {
		t.Fatalf("unexpected handoffs: %+v", g.Handoffs)
	}
	if len(g.Actions) != 1 || g.Actions[0].ActionID != "a1" {
		t.Fatalf("unexpected actions: %+v", g.Actions)
	}
	if len(g.Rows) != 2 {
		t.Fatalf("expected 2 row writes (s0 and s1), got %+v", g.Rows)
	}
	if !g.Rows[1].Quarantined || g.Rows[1].IncidentID != "inc-1" {
		t.Fatalf("expected Records write quarantined under inc-1, got %+v", g.Rows[1])
	}

	// 2. Upstream from s2 picks up both s_clean (direct READ) and s1 (reverse ROW_CARRY), then s0.
	ug, err := traverseLineage(context.Background(), r, "s2", LineageOptions{Direction: DirectionUpstream})
	if err != nil {
		t.Fatalf("traverseLineage(upstream): %v", err)
	}
	uDepth := make(map[string]int)
	for _, n := range ug.Nodes {
		uDepth[n.StepID] = n.Depth
	}
	wantU := map[string]int{"s0": -2, "s1": -1, "s_clean": -1, "s2": 0}
	if !reflect.DeepEqual(uDepth, wantU) {
		t.Fatalf("upstream depths = %v, want %v", uDepth, wantU)
	}
	if ug.Truncated {
		t.Fatalf("expected upstream truncated=false")
	}

	// 3. Truncation via max_depth=1 from s1 (forward): reaches s2, truncates s3.
	dg, err := traverseLineage(context.Background(), r, "s1", LineageOptions{
		Direction:   DirectionForward,
		MaxDepth:    1,
		HasMaxDepth: true,
	})
	if err != nil {
		t.Fatalf("traverseLineage(max_depth=1): %v", err)
	}
	if !dg.Truncated || len(dg.Nodes) != 2 {
		t.Fatalf("expected truncated=true with 2 nodes, got truncated=%v nodes=%v", dg.Truncated, dg.Nodes)
	}

	// 4. Truncation via max_nodes=2 from s2 (upstream): keeps s2 + s_clean (direct prioritized over ROW_CARRY).
	ng, err := traverseLineage(context.Background(), r, "s2", LineageOptions{
		Direction: DirectionUpstream,
		MaxNodes:  2,
	})
	if err != nil {
		t.Fatalf("traverseLineage(max_nodes=2): %v", err)
	}
	if !ng.Truncated || len(ng.Nodes) != 2 {
		t.Fatalf("expected truncated=true with 2 nodes, got truncated=%v nodes=%v", ng.Truncated, ng.Nodes)
	}
	foundClean := false
	for _, n := range ng.Nodes {
		if n.StepID == "s_clean" {
			foundClean = true
		}
	}
	if !foundClean {
		t.Fatalf("expected direct parent s_clean prioritized over ROW_CARRY, got %+v", ng.Nodes)
	}

	// 5. Missing root returns ErrStepNotFound.
	if _, err := traverseLineage(context.Background(), r, "does-not-exist", LineageOptions{}); !errors.Is(err, ErrStepNotFound) {
		t.Fatalf("missing root err = %v, want ErrStepNotFound", err)
	}
}

func TestBuildTableRowsQuery_UniversalPKTypes(t *testing.T) {
	u := uuid.MustParse("550e8400-e29b-41d4-a716-446655440000")
	ts := time.Date(2026, 12, 26, 12, 0, 0, 500_000_000, time.UTC)
	d := civil.Date{Year: 2026, Month: time.December, Day: 26}
	b := []byte{0xde, 0xad, 0xbe, 0xef}

	pks := []store.Column{
		{Name: "KeyUuid", SpannerType: "UUID", BaseType: "UUID", IsPrimaryKey: true, KeyOrdinal: 1},
		{Name: "KeyTs", SpannerType: "TIMESTAMP", BaseType: "TIMESTAMP", IsPrimaryKey: true, KeyOrdinal: 2},
		{Name: "KeyDate", SpannerType: "DATE", BaseType: "DATE", IsPrimaryKey: true, KeyOrdinal: 3},
		{Name: "KeyBytes", SpannerType: "BYTES(16)", BaseType: "BYTES", IsPrimaryKey: true, KeyOrdinal: 4},
		{Name: "KeyBool", SpannerType: "BOOL", BaseType: "BOOL", IsPrimaryKey: true, KeyOrdinal: 5},
		{Name: "KeyInt", SpannerType: "INT64", BaseType: "INT64", IsPrimaryKey: true, KeyOrdinal: 6},
		{Name: "KeyStr", SpannerType: "STRING(32)", BaseType: "STRING", IsPrimaryKey: true, KeyOrdinal: 7},
	}
	tbl := store.Table{
		Name:       "TypedItems",
		PrimaryKey: pks,
		Columns: append(append([]store.Column(nil), pks...),
			store.Column{Name: "Payload", BaseType: "STRING"},
			store.Column{Name: store.ColRetconStepID, BaseType: "STRING"},
			store.Column{Name: store.ColRetconCommitTs, BaseType: "TIMESTAMP"},
		),
	}

	encodedPK := store.MustRowKey(u, ts, d, b, true, int64(-42), "abc")
	qTrue := true
	stmt, err := buildTableRowsQuery(tbl, TableRowFilter{
		PK:          encodedPK,
		Quarantined: &qTrue,
		Page:        Page{Limit: 10},
	}, [][]any{{u, ts, d, b, true, int64(-42), "abc"}}, nil)
	if err != nil {
		t.Fatalf("buildTableRowsQuery(TypedItems): %v", err)
	}

	if !reflect.DeepEqual(stmt.Params["qPK0"], []uuid.UUID{u}) {
		t.Errorf("qPK0 = %#v (%T), want []uuid.UUID", stmt.Params["qPK0"], stmt.Params["qPK0"])
	}
	if !reflect.DeepEqual(stmt.Params["qPK1"], []time.Time{ts}) {
		t.Errorf("qPK1 = %#v (%T), want []time.Time", stmt.Params["qPK1"], stmt.Params["qPK1"])
	}
	if !reflect.DeepEqual(stmt.Params["qPK2"], []civil.Date{d}) {
		t.Errorf("qPK2 = %#v (%T), want []civil.Date", stmt.Params["qPK2"], stmt.Params["qPK2"])
	}
	if !reflect.DeepEqual(stmt.Params["qPK3"], [][]byte{b}) {
		t.Errorf("qPK3 = %#v (%T), want [][]byte", stmt.Params["qPK3"], stmt.Params["qPK3"])
	}
	if !reflect.DeepEqual(stmt.Params["qPK4"], []bool{true}) {
		t.Errorf("qPK4 = %#v (%T), want []bool", stmt.Params["qPK4"], stmt.Params["qPK4"])
	}
	if !reflect.DeepEqual(stmt.Params["qPK5"], []int64{-42}) {
		t.Errorf("qPK5 = %#v (%T), want []int64", stmt.Params["qPK5"], stmt.Params["qPK5"])
	}
	if !reflect.DeepEqual(stmt.Params["qPK6"], []string{"abc"}) {
		t.Errorf("qPK6 = %#v (%T), want []string", stmt.Params["qPK6"], stmt.Params["qPK6"])
	}
	if stmt.Params["pkExact0"] != u || !stmt.Params["pkExact1"].(time.Time).Equal(ts) || stmt.Params["pkExact2"] != d ||
		!reflect.DeepEqual(stmt.Params["pkExact3"], b) || stmt.Params["pkExact4"] != true ||
		stmt.Params["pkExact5"] != int64(-42) || stmt.Params["pkExact6"] != "abc" {
		t.Fatalf("unexpected pkExact params: %#v", stmt.Params)
	}
	if !strings.Contains(stmt.SQL, "STRPOS(LOWER(CAST(t.`KeyUuid` AS STRING)), LOWER(@pkSub)) > 0") {
		t.Fatalf("expected CAST AS STRING substring predicate for UUID pk0: %s", stmt.SQL)
	}

	// BYTES pk0 must use TO_BASE64 (CAST on non-UTF8 BYTES fails in Spanner).
	bytesTbl := store.Table{
		Name:       "BinaryKeys",
		PrimaryKey: []store.Column{{Name: "KeyBytes", BaseType: "BYTES", IsPrimaryKey: true, KeyOrdinal: 1}},
		Columns:    []store.Column{{Name: "KeyBytes", BaseType: "BYTES", IsPrimaryKey: true, KeyOrdinal: 1}},
	}
	bStmt, err := buildTableRowsQuery(bytesTbl, TableRowFilter{PK: "3q2+", Page: Page{Limit: 10}}, nil, nil)
	if err != nil {
		t.Fatalf("buildTableRowsQuery(BinaryKeys): %v", err)
	}
	if !strings.Contains(bStmt.SQL, "STRPOS(LOWER(TO_BASE64(t.`KeyBytes`)), LOWER(@pkSub)) > 0") {
		t.Fatalf("expected TO_BASE64 substring predicate for BYTES pk0: %s", bStmt.SQL)
	}

	// TIMESTAMP pk0 must use FORMAT_TIMESTAMP in UTC (CAST uses session timezone).
	tsTbl := store.Table{
		Name:       "TimeSeries",
		PrimaryKey: []store.Column{{Name: "KeyTs", BaseType: "TIMESTAMP", IsPrimaryKey: true, KeyOrdinal: 1}},
		Columns:    []store.Column{{Name: "KeyTs", BaseType: "TIMESTAMP", IsPrimaryKey: true, KeyOrdinal: 1}},
	}
	tStmt, err := buildTableRowsQuery(tsTbl, TableRowFilter{PK: "2026-12-26T12:", Page: Page{Limit: 10}}, nil, nil)
	if err != nil {
		t.Fatalf("buildTableRowsQuery(TimeSeries): %v", err)
	}
	if !strings.Contains(tStmt.SQL, "STRPOS(LOWER(FORMAT_TIMESTAMP('%Y-%m-%dT%H:%M:%E*SZ', t.`KeyTs`, 'UTC')), LOWER(@pkSub)) > 0") {
		t.Fatalf("expected UTC FORMAT_TIMESTAMP substring predicate for TIMESTAMP pk0: %s", tStmt.SQL)
	}

	// Unsupported PK base type and mismatched tuple element type are rejected.
	if _, _, _, err := buildQuarantinedCTE([]store.Column{{Name: "F", BaseType: "FLOAT64"}}, []string{"`F`"}, [][]any{{1.5}}); !errors.Is(err, ErrInvalidInput) {
		t.Fatalf("expected ErrInvalidInput for FLOAT64 PK, got %v", err)
	}
	if _, _, _, err := buildQuarantinedCTE([]store.Column{{Name: "U", BaseType: "UUID"}}, []string{"`U`"}, [][]any{{"not-a-uuid-type"}}); err == nil {
		t.Fatal("expected error for mismatched UUID tuple element type")
	}
}

func TestBuildTableRowsQuery_SidecarMode(t *testing.T) {
	tbl := store.Table{
		Name:         "SidecarItems",
		RawName:      "SidecarItems",
		TrackingMode: store.TrackingModeSidecar,
		PrimaryKey:   []store.Column{{Name: "ItemId", SpannerType: "STRING(64)", BaseType: "STRING", IsPrimaryKey: true, KeyOrdinal: 1}},
		Columns: []store.Column{
			{Name: "ItemId", SpannerType: "STRING(64)", BaseType: "STRING", IsPrimaryKey: true, KeyOrdinal: 1},
			{Name: "Title", SpannerType: "STRING(256)", BaseType: "STRING"},
		},
	}

	info := tableInfoFromStore(tbl)
	if info.TrackingMode != store.TrackingModeSidecar {
		t.Fatalf("tableInfoFromStore TrackingMode = %q, want SIDECAR", info.TrackingMode)
	}

	// 1. Plain SIDECAR query omits RetconStepId and RetconCommitTs.
	stmt, err := buildTableRowsQuery(tbl, TableRowFilter{Page: Page{Limit: 10}}, nil, nil)
	if err != nil {
		t.Fatalf("buildTableRowsQuery(sidecar): %v", err)
	}
	if strings.Contains(stmt.SQL, store.ColRetconStepID) || strings.Contains(stmt.SQL, store.ColRetconCommitTs) {
		t.Fatalf("SIDECAR SELECT leaked tracking columns: %s", stmt.SQL)
	}

	// 2. Composed step_id + quarantined=true builds both s (sPK0) and q (qPK0) CTEs without referencing RetconStepId.
	qTrue := true
	stmtBoth, err := buildTableRowsQuery(tbl, TableRowFilter{
		StepID:      "step-1",
		Quarantined: &qTrue,
		PK:          "sc",
		Page:        Page{Limit: 10},
	}, [][]any{{"sc1"}}, [][]any{{"sc1"}, {"sc2"}})
	if err != nil {
		t.Fatalf("buildTableRowsQuery(sidecar step+quarantined): %v", err)
	}
	if strings.Contains(stmtBoth.SQL, store.ColRetconStepID) {
		t.Fatalf("SIDECAR filtered query leaked RetconStepId: %s", stmtBoth.SQL)
	}
	if !reflect.DeepEqual(stmtBoth.Params["qPK0"], []string{"sc1"}) || !reflect.DeepEqual(stmtBoth.Params["sPK0"], []string{"sc1", "sc2"}) {
		t.Fatalf("unexpected CTE params: %#v", stmtBoth.Params)
	}

	// 3. step_id set with empty sidecarStepKeys yields unsatisfiable predicate (FALSE).
	stmtEmpty, err := buildTableRowsQuery(tbl, TableRowFilter{
		StepID: "step-missing",
		Page:   Page{Limit: 10},
	}, nil, nil)
	if err != nil {
		t.Fatalf("buildTableRowsQuery(sidecar empty step keys): %v", err)
	}
	if !strings.Contains(stmtEmpty.SQL, "FALSE") {
		t.Fatalf("expected FALSE predicate for empty sidecarStepKeys: %s", stmtEmpty.SQL)
	}
}
