package store

import (
	"bytes"
	"encoding/base64"
	"encoding/json"
	"os"
	"path/filepath"
	"reflect"
	"runtime"
	"strings"
	"testing"
	"time"

	"cloud.google.com/go/civil"
	"cloud.google.com/go/spanner"
	sppb "cloud.google.com/go/spanner/apiv1/spannerpb"
	"github.com/google/uuid"
	"google.golang.org/protobuf/types/known/structpb"
)

type rowKeyVector struct {
	Name    string   `json:"name"`
	Types   []string `json:"types,omitempty"`
	Parts   []any    `json:"parts"`
	Encoded string   `json:"encoded"`
}

func loadRowKeyVectors(t *testing.T) []rowKeyVector {
	t.Helper()
	_, file, _, ok := runtime.Caller(0)
	if !ok {
		t.Fatal("failed to locate test file")
	}
	vectorsPath := filepath.Join(filepath.Dir(file), "..", "..", "..", "schema", "rowkey_vectors.json")
	data, err := os.ReadFile(vectorsPath)
	if err != nil {
		t.Fatalf("read %s: %v", vectorsPath, err)
	}
	dec := json.NewDecoder(bytes.NewReader(data))
	dec.UseNumber()
	var vectors []rowKeyVector
	if err := dec.Decode(&vectors); err != nil {
		t.Fatalf("decode %s: %v", vectorsPath, err)
	}
	if len(vectors) == 0 {
		t.Fatalf("%s has no vectors", vectorsPath)
	}
	return vectors
}

func parseVectorNativePart(t *testing.T, baseType string, raw any) any {
	t.Helper()
	switch strings.ToUpper(baseType) {
	case "STRING":
		s, ok := raw.(string)
		if !ok {
			t.Fatalf("STRING vector part %#v (%T) is not string", raw, raw)
		}
		return s
	case "INT64":
		switch v := raw.(type) {
		case json.Number:
			n, err := v.Int64()
			if err != nil {
				t.Fatalf("INT64 vector part %q: %v", v, err)
			}
			return n
		case string:
			var n int64
			if err := json.Unmarshal([]byte(v), &n); err != nil {
				t.Fatalf("INT64 string vector part %q: %v", v, err)
			}
			return n
		default:
			t.Fatalf("INT64 vector part %#v (%T) unsupported", raw, raw)
		}
	case "BOOL":
		switch v := raw.(type) {
		case bool:
			return v
		case string:
			return v == "true"
		default:
			t.Fatalf("BOOL vector part %#v (%T) unsupported", raw, raw)
		}
	case "UUID":
		s, ok := raw.(string)
		if !ok {
			t.Fatalf("UUID vector part %#v (%T) is not string", raw, raw)
		}
		u, err := uuid.Parse(s)
		if err != nil {
			t.Fatalf("UUID vector part %q: %v", s, err)
		}
		return u
	case "DATE":
		s, ok := raw.(string)
		if !ok {
			t.Fatalf("DATE vector part %#v (%T) is not string", raw, raw)
		}
		d, err := civil.ParseDate(s)
		if err != nil {
			t.Fatalf("DATE vector part %q: %v", s, err)
		}
		return d
	case "TIMESTAMP":
		s, ok := raw.(string)
		if !ok {
			t.Fatalf("TIMESTAMP vector part %#v (%T) is not string", raw, raw)
		}
		ts, err := time.Parse(time.RFC3339Nano, s)
		if err != nil {
			t.Fatalf("TIMESTAMP vector part %q: %v", s, err)
		}
		return ts.UTC()
	case "BYTES":
		s, ok := raw.(string)
		if !ok {
			t.Fatalf("BYTES vector part %#v (%T) is not string", raw, raw)
		}
		b, err := base64.StdEncoding.DecodeString(s)
		if err != nil {
			t.Fatalf("BYTES vector part %q: %v", s, err)
		}
		return b
	default:
		t.Fatalf("unexpected vector type %q", baseType)
	}
	return nil
}

func assertTypedPartsEqual(t *testing.T, got, want []any) {
	t.Helper()
	if len(got) != len(want) {
		t.Fatalf("typed parts len = %d (%#v), want %d (%#v)", len(got), got, len(want), want)
	}
	for i := range want {
		switch w := want[i].(type) {
		case time.Time:
			g, ok := got[i].(time.Time)
			if !ok {
				t.Fatalf("part %d type = %T, want time.Time", i, got[i])
			}
			if !g.Equal(w) || g.Location() != time.UTC {
				t.Fatalf("part %d = %v (loc=%v), want %v (UTC)", i, g, g.Location(), w)
			}
		case []byte:
			g, ok := got[i].([]byte)
			if !ok {
				t.Fatalf("part %d type = %T, want []byte", i, got[i])
			}
			if !bytes.Equal(g, w) {
				t.Fatalf("part %d = %x, want %x", i, g, w)
			}
		default:
			if !reflect.DeepEqual(got[i], want[i]) {
				t.Fatalf("part %d = %#v (%T), want %#v (%T)", i, got[i], got[i], want[i], want[i])
			}
		}
	}
}

func TestRowKeyGoldenVectors(t *testing.T) {
	vectors := loadRowKeyVectors(t)
	var untypedCount, typedCount int

	for _, vec := range vectors {
		if len(vec.Types) == 0 {
			untypedCount++
		} else {
			typedCount++
		}
		t.Run(vec.Name, func(t *testing.T) {
			if len(vec.Types) == 0 {
				got, err := RowKey(vec.Parts...)
				if err != nil {
					t.Fatalf("RowKey(%v) unexpected error: %v", vec.Parts, err)
				}
				if got != vec.Encoded {
					t.Fatalf("RowKey(%v) = %q, want %q", vec.Parts, got, vec.Encoded)
				}

				parts, err := ParseRowKey(got)
				if err != nil {
					t.Fatalf("ParseRowKey(%q) unexpected error: %v", got, err)
				}
				if len(parts) != len(vec.Parts) {
					t.Fatalf("ParseRowKey(%q) len = %d, want %d", got, len(parts), len(vec.Parts))
				}

				pkTypes := make([]string, len(vec.Parts))
				wantTyped := make([]any, len(vec.Parts))
				for i, p := range vec.Parts {
					switch v := p.(type) {
					case string:
						pkTypes[i] = "STRING(64)"
						wantTyped[i] = v
					case json.Number:
						n, err := v.Int64()
						if err != nil {
							t.Fatalf("vector %s part %d not int64: %v", vec.Name, i, err)
						}
						pkTypes[i] = "INT64"
						wantTyped[i] = n
					default:
						t.Fatalf("unexpected untyped vector part type %T", p)
					}
				}

				gotTyped, err := ParseRowKeyTyped(got, pkTypes)
				if err != nil {
					t.Fatalf("ParseRowKeyTyped(%q, %v) error: %v", got, pkTypes, err)
				}
				assertTypedPartsEqual(t, gotTyped, wantTyped)

				sk, err := SpannerKey(got, pkTypes)
				if err != nil {
					t.Fatalf("SpannerKey error: %v", err)
				}
				assertTypedPartsEqual(t, []any(sk), wantTyped)
				return
			}

			// Typed vector: encode from wire JSON values via RowKeyTyped.
			if len(vec.Types) != len(vec.Parts) {
				t.Fatalf("types len %d != parts len %d", len(vec.Types), len(vec.Parts))
			}
			gotWire, err := RowKeyTyped(vec.Parts, vec.Types)
			if err != nil {
				t.Fatalf("RowKeyTyped(wire %v, %v) error: %v", vec.Parts, vec.Types, err)
			}
			if gotWire != vec.Encoded {
				t.Fatalf("RowKeyTyped(wire) = %q, want %q", gotWire, vec.Encoded)
			}

			// Encode from parsed native Go values via both RowKey and RowKeyTyped.
			wantNative := make([]any, len(vec.Parts))
			for i, raw := range vec.Parts {
				wantNative[i] = parseVectorNativePart(t, vec.Types[i], raw)
			}
			gotNativeUntyped, err := RowKey(wantNative...)
			if err != nil {
				t.Fatalf("RowKey(native %#v) error: %v", wantNative, err)
			}
			if gotNativeUntyped != vec.Encoded {
				t.Fatalf("RowKey(native) = %q, want %q", gotNativeUntyped, vec.Encoded)
			}
			gotNativeTyped, err := RowKeyTyped(wantNative, vec.Types)
			if err != nil {
				t.Fatalf("RowKeyTyped(native %#v, %v) error: %v", wantNative, vec.Types, err)
			}
			if gotNativeTyped != vec.Encoded {
				t.Fatalf("RowKeyTyped(native) = %q, want %q", gotNativeTyped, vec.Encoded)
			}

			// Decode round-trip via ParseRowKeyTyped and SpannerKey.
			decoded, err := ParseRowKeyTyped(vec.Encoded, vec.Types)
			if err != nil {
				t.Fatalf("ParseRowKeyTyped(%q, %v) error: %v", vec.Encoded, vec.Types, err)
			}
			assertTypedPartsEqual(t, decoded, wantNative)

			sk, err := SpannerKey(vec.Encoded, vec.Types)
			if err != nil {
				t.Fatalf("SpannerKey(%q, %v) error: %v", vec.Encoded, vec.Types, err)
			}
			assertTypedPartsEqual(t, []any(sk), wantNative)
		})
	}

	if untypedCount < 7 {
		t.Fatalf("expected >= 7 untyped golden vectors, got %d", untypedCount)
	}
	if typedCount == 0 {
		t.Fatal("expected typed golden vectors in schema/rowkey_vectors.json")
	}
}

func TestRowKeyUniversalNativeAndNullTypes(t *testing.T) {
	u := uuid.MustParse("550e8400-e29b-41d4-a716-446655440000")
	plusTwo := time.FixedZone("UTC+2", 2*3600)
	tsWhole := time.Date(2026, 12, 26, 14, 0, 0, 0, plusTwo)
	tsFrac := time.Date(2026, 12, 26, 12, 0, 0, 500_000_000, time.UTC)
	tsNano := time.Date(2026, 12, 26, 12, 0, 0, 123_456_789, time.UTC)
	d := civil.Date{Year: 2026, Month: time.December, Day: 26}
	rawBytes := []byte{0xde, 0xad, 0xbe, 0xef}

	got, err := RowKey(
		spanner.NullBool{Bool: true, Valid: true},
		spanner.NullUUID{UUID: u, Valid: true},
		spanner.NullDate{Date: d, Valid: true},
		spanner.NullTime{Time: tsWhole, Valid: true},
		tsFrac,
		tsNano,
		rawBytes,
		[]byte{},
	)
	if err != nil {
		t.Fatalf("RowKey universal: %v", err)
	}
	want := `["true","550e8400-e29b-41d4-a716-446655440000","2026-12-26","2026-12-26T12:00:00Z","2026-12-26T12:00:00.5Z","2026-12-26T12:00:00.123456789Z","3q2+7w==",""]`
	if got != want {
		t.Fatalf("RowKey = %q, want %q", got, want)
	}

	// RowKeyTyped normalizes uppercase/hyphenless/braced UUIDs and does NOT double-encode base64 BYTES strings.
	gotTyped, err := RowKeyTyped(
		[]any{
			"550E8400-E29B-41D4-A716-446655440000",
			"550E8400E29B41D4A716446655440000",
			"{550E8400-E29B-41D4-A716-446655440000}",
			"3q2+7w==",
			"",
			rawBytes,
			"2026-12-26T12:00:00.000000Z",
		},
		[]string{"UUID", "UUID", "UUID", "BYTES(16)", "BYTES(MAX)", "BYTES(4)", "TIMESTAMP"},
	)
	if err != nil {
		t.Fatalf("RowKeyTyped normalization: %v", err)
	}
	wantTyped := `["550e8400-e29b-41d4-a716-446655440000","550e8400-e29b-41d4-a716-446655440000","550e8400-e29b-41d4-a716-446655440000","3q2+7w==","","3q2+7w==","2026-12-26T12:00:00Z"]`
	if gotTyped != wantTyped {
		t.Fatalf("RowKeyTyped = %q, want %q", gotTyped, wantTyped)
	}

	for _, typ := range []string{"STRING", "STRING(64)", "INT64", "BOOL", "UUID", "DATE", "TIMESTAMP", "BYTES", "BYTES(16)"} {
		if !IsSupportedPKType(typ) {
			t.Errorf("IsSupportedPKType(%q) = false, want true", typ)
		}
	}
	for _, typ := range []string{"", "FLOAT64", "FLOAT32", "NUMERIC", "JSON", "ARRAY<STRING>"} {
		if IsSupportedPKType(typ) {
			t.Errorf("IsSupportedPKType(%q) = true, want false", typ)
		}
	}
}

func TestRowKeyErrors(t *testing.T) {
	if _, err := RowKey(); err == nil {
		t.Fatal("expected error for empty parts")
	}
	if _, err := RowKey(3.14); err == nil {
		t.Fatal("expected error for float64")
	}
	if _, err := RowKey(nil); err == nil {
		t.Fatal("expected error for nil")
	}
	if _, err := RowKey(spanner.NullString{Valid: false}); err == nil {
		t.Fatal("expected error for null string")
	}
	if _, err := RowKey(spanner.NullBool{Valid: false}); err == nil {
		t.Fatal("expected error for null bool")
	}
	if _, err := RowKey(spanner.NullUUID{Valid: false}); err == nil {
		t.Fatal("expected error for null uuid")
	}
	if _, err := RowKey(spanner.NullDate{Valid: false}); err == nil {
		t.Fatal("expected error for null date")
	}
	if _, err := RowKey(spanner.NullTime{Valid: false}); err == nil {
		t.Fatal("expected error for null time")
	}
	if _, err := ParseRowKey("[]"); err == nil {
		t.Fatal("expected error for empty JSON array")
	}
	if _, err := ParseRowKey(`["a"] trailing`); err == nil {
		t.Fatal("expected error for trailing tokens")
	}
	if _, err := ParseRowKeyTyped(`["notanint"]`, []string{"INT64"}); err == nil {
		t.Fatal("expected error for non-int INT64 part")
	}
	if _, err := ParseRowKeyTyped(`["a"]`, []string{"STRING", "INT64"}); err == nil {
		t.Fatal("expected error for mismatched part count")
	}
	if _, err := ParseRowKeyTyped(`["maybe"]`, []string{"BOOL"}); err == nil {
		t.Fatal("expected error for invalid BOOL")
	}
	if _, err := ParseRowKeyTyped(`["not-a-uuid"]`, []string{"UUID"}); err == nil {
		t.Fatal("expected error for invalid UUID")
	}
	if _, err := ParseRowKeyTyped(`["2026-13-40"]`, []string{"DATE"}); err == nil {
		t.Fatal("expected error for invalid DATE")
	}
	if _, err := ParseRowKeyTyped(`["not-a-ts"]`, []string{"TIMESTAMP"}); err == nil {
		t.Fatal("expected error for invalid TIMESTAMP")
	}
	if _, err := ParseRowKeyTyped(`["!!!not-base64!!!"]`, []string{"BYTES"}); err == nil {
		t.Fatal("expected error for invalid BYTES base64")
	}
	if _, err := RowKeyTyped([]any{"3q2+7w"}, []string{"BYTES"}); err == nil {
		t.Fatal("expected error for unpadded BYTES base64")
	}
	if _, err := RowKeyTyped([]any{"not-base64!"}, []string{"BYTES"}); err == nil {
		t.Fatal("expected error for invalid BYTES base64 in RowKeyTyped")
	}
	if _, err := RowKeyTyped([]any{"a"}, []string{"FLOAT64"}); err == nil {
		t.Fatal("expected error for unsupported FLOAT64 PK type")
	}
	if _, err := RowKeyTyped([]any{"a"}, []string{"STRING", "INT64"}); err == nil {
		t.Fatal("expected error for mismatched RowKeyTyped lengths")
	}
}

func TestTableHelpers(t *testing.T) {
	tbl := Table{
		Name: "Records",
		Columns: []Column{
			{Name: "RecordId", SpannerType: "STRING(64)", BaseType: "STRING", OrdinalPosition: 1, IsPrimaryKey: true, KeyOrdinal: 1},
			{Name: "Amount", SpannerType: "INT64", BaseType: "INT64", OrdinalPosition: 2},
			{Name: ColRetconStepID, SpannerType: "STRING(36)", BaseType: "STRING", OrdinalPosition: 3},
			{Name: ColRetconCommitTs, SpannerType: "TIMESTAMP", BaseType: "TIMESTAMP", OrdinalPosition: 4},
		},
		PrimaryKey: []Column{
			{Name: "RecordId", SpannerType: "STRING(64)", BaseType: "STRING", OrdinalPosition: 1, IsPrimaryKey: true, KeyOrdinal: 1},
		},
	}

	dataCols := tbl.DataColumns()
	if len(dataCols) != 2 || dataCols[0].Name != "RecordId" || dataCols[1].Name != "Amount" {
		t.Fatalf("unexpected DataColumns: %+v", dataCols)
	}

	rk, err := tbl.RowKeyFromValues(map[string]any{"RecordId": "rec-1", "Amount": int64(500)})
	if err != nil {
		t.Fatalf("RowKeyFromValues error: %v", err)
	}
	if rk != `["rec-1"]` {
		t.Fatalf("RowKeyFromValues = %q, want %q", rk, `["rec-1"]`)
	}

	sk, err := tbl.SpannerKey(rk)
	if err != nil {
		t.Fatalf("SpannerKey error: %v", err)
	}
	if !reflect.DeepEqual(sk, spanner.Key{"rec-1"}) {
		t.Fatalf("SpannerKey = %#v", sk)
	}
}

func TestTableRowKeyFromValuesAndGenericValues(t *testing.T) {
	pks := []Column{
		{Name: "KeyUuid", SpannerType: "UUID", BaseType: "UUID", IsPrimaryKey: true, KeyOrdinal: 1},
		{Name: "KeyTs", SpannerType: "TIMESTAMP", BaseType: "TIMESTAMP", IsPrimaryKey: true, KeyOrdinal: 2},
		{Name: "KeyDate", SpannerType: "DATE", BaseType: "DATE", IsPrimaryKey: true, KeyOrdinal: 3},
		{Name: "KeyBytes", SpannerType: "BYTES(16)", BaseType: "BYTES", IsPrimaryKey: true, KeyOrdinal: 4},
		{Name: "KeyBool", SpannerType: "BOOL", BaseType: "BOOL", IsPrimaryKey: true, KeyOrdinal: 5},
		{Name: "KeyInt", SpannerType: "INT64", BaseType: "INT64", IsPrimaryKey: true, KeyOrdinal: 6},
		{Name: "KeyStr", SpannerType: "STRING(32)", BaseType: "STRING", IsPrimaryKey: true, KeyOrdinal: 7},
	}
	tbl := Table{Name: "TypedItems", Columns: pks, PrimaryKey: pks}

	u := uuid.MustParse("550e8400-e29b-41d4-a716-446655440000")
	ts := time.Date(2026, 12, 26, 12, 0, 0, 500_000_000, time.UTC)
	d := civil.Date{Year: 2026, Month: time.December, Day: 26}
	raw := []byte{0xde, 0xad, 0xbe, 0xef}

	want := `["550e8400-e29b-41d4-a716-446655440000","2026-12-26T12:00:00.5Z","2026-12-26","3q2+7w==","true","-42","item-1"]`

	rkVals, err := tbl.RowKeyFromValues(map[string]any{
		"KeyUuid":  u,
		"KeyTs":    ts,
		"KeyDate":  d,
		"KeyBytes": raw,
		"KeyBool":  true,
		"KeyInt":   int64(-42),
		"KeyStr":   "item-1",
	})
	if err != nil {
		t.Fatalf("RowKeyFromValues: %v", err)
	}
	if rkVals != want {
		t.Fatalf("RowKeyFromValues = %q, want %q", rkVals, want)
	}

	rkGeneric, err := tbl.RowKeyFromGenericValues(map[string]spanner.GenericColumnValue{
		"KeyUuid":  {Type: &sppb.Type{Code: sppb.TypeCode_UUID}, Value: structpb.NewStringValue("550e8400-e29b-41d4-a716-446655440000")},
		"KeyTs":    {Type: &sppb.Type{Code: sppb.TypeCode_TIMESTAMP}, Value: structpb.NewStringValue("2026-12-26T12:00:00.500000Z")},
		"KeyDate":  {Type: &sppb.Type{Code: sppb.TypeCode_DATE}, Value: structpb.NewStringValue("2026-12-26")},
		"KeyBytes": {Type: &sppb.Type{Code: sppb.TypeCode_BYTES}, Value: structpb.NewStringValue("3q2+7w==")},
		"KeyBool":  {Type: &sppb.Type{Code: sppb.TypeCode_BOOL}, Value: structpb.NewBoolValue(true)},
		"KeyInt":   {Type: &sppb.Type{Code: sppb.TypeCode_INT64}, Value: structpb.NewStringValue("-42")},
		"KeyStr":   {Type: &sppb.Type{Code: sppb.TypeCode_STRING}, Value: structpb.NewStringValue("item-1")},
	})
	if err != nil {
		t.Fatalf("RowKeyFromGenericValues: %v", err)
	}
	if rkGeneric != want {
		t.Fatalf("RowKeyFromGenericValues = %q, want %q", rkGeneric, want)
	}

	if _, err := tbl.RowKeyFromGenericValues(map[string]spanner.GenericColumnValue{
		"KeyUuid": {Type: &sppb.Type{Code: sppb.TypeCode_UUID}, Value: structpb.NewStringValue("550e8400-e29b-41d4-a716-446655440000")},
	}); err == nil {
		t.Fatal("expected error for missing PK column in RowKeyFromGenericValues")
	}
}

func TestRetconStepMutations(t *testing.T) {
	muts := RetconStep("step-1", "inc-1", []Write{
		{TableName: "Entities", RowKey: `["e1"]`, Op: OpUpdate},
		{TableName: "Records", RowKey: `["r1"]`, Op: OpDelete},
	})
	if len(muts) != 3 {
		t.Fatalf("len(muts) = %d, want 3", len(muts))
	}

	// Distinct steps produce distinct TurnSeq values so they never collide on retcon.AgentStepsByConversation.
	if turnSeqForStep("step-1") == turnSeqForStep("step-2") {
		t.Fatal("expected distinct TurnSeq for distinct step IDs")
	}
	if turnSeqForStep("step-1") <= 0 {
		t.Fatalf("expected positive TurnSeq, got %d", turnSeqForStep("step-1"))
	}
}
