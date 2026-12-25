package store

import (
	"bytes"
	"encoding/json"
	"os"
	"path/filepath"
	"reflect"
	"runtime"
	"testing"

	"cloud.google.com/go/spanner"
)

type rowKeyVector struct {
	Name    string `json:"name"`
	Parts   []any  `json:"parts"`
	Encoded string `json:"encoded"`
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

func TestRowKeyGoldenVectors(t *testing.T) {
	vectors := loadRowKeyVectors(t)
	for _, vec := range vectors {
		t.Run(vec.Name, func(t *testing.T) {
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

			// Verify typed round-trip matches the original part types.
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
					t.Fatalf("unexpected vector part type %T", p)
				}
			}

			gotTyped, err := ParseRowKeyTyped(got, pkTypes)
			if err != nil {
				t.Fatalf("ParseRowKeyTyped(%q, %v) error: %v", got, pkTypes, err)
			}
			if !reflect.DeepEqual(gotTyped, wantTyped) {
				t.Fatalf("ParseRowKeyTyped = %#v, want %#v", gotTyped, wantTyped)
			}

			sk, err := SpannerKey(got, pkTypes)
			if err != nil {
				t.Fatalf("SpannerKey error: %v", err)
			}
			if !reflect.DeepEqual(sk, spanner.Key(wantTyped)) {
				t.Fatalf("SpannerKey = %#v, want %#v", sk, spanner.Key(wantTyped))
			}
		})
	}
}

func TestRowKeyErrors(t *testing.T) {
	if _, err := RowKey(); err == nil {
		t.Fatal("expected error for empty parts")
	}
	if _, err := RowKey(3.14); err == nil {
		t.Fatal("expected error for float64")
	}
	if _, err := RowKey(true); err == nil {
		t.Fatal("expected error for bool")
	}
	if _, err := RowKey(nil); err == nil {
		t.Fatal("expected error for nil")
	}
	if _, err := RowKey(spanner.NullString{Valid: false}); err == nil {
		t.Fatal("expected error for null string")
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
}

func TestTableHelpers(t *testing.T) {
	tbl := Table{
		Name: "Orders",
		Columns: []Column{
			{Name: "OrderId", SpannerType: "STRING(64)", BaseType: "STRING", OrdinalPosition: 1, IsPrimaryKey: true, KeyOrdinal: 1},
			{Name: "AmountCents", SpannerType: "INT64", BaseType: "INT64", OrdinalPosition: 2},
			{Name: ColRetconStepID, SpannerType: "STRING(36)", BaseType: "STRING", OrdinalPosition: 3},
			{Name: ColRetconCommitTs, SpannerType: "TIMESTAMP", BaseType: "TIMESTAMP", OrdinalPosition: 4},
		},
		PrimaryKey: []Column{
			{Name: "OrderId", SpannerType: "STRING(64)", BaseType: "STRING", OrdinalPosition: 1, IsPrimaryKey: true, KeyOrdinal: 1},
		},
	}

	dataCols := tbl.DataColumns()
	if len(dataCols) != 2 || dataCols[0].Name != "OrderId" || dataCols[1].Name != "AmountCents" {
		t.Fatalf("unexpected DataColumns: %+v", dataCols)
	}

	rk, err := tbl.RowKeyFromValues(map[string]any{"OrderId": "ord-1", "AmountCents": int64(500)})
	if err != nil {
		t.Fatalf("RowKeyFromValues error: %v", err)
	}
	if rk != `["ord-1"]` {
		t.Fatalf("RowKeyFromValues = %q, want %q", rk, `["ord-1"]`)
	}

	sk, err := tbl.SpannerKey(rk)
	if err != nil {
		t.Fatalf("SpannerKey error: %v", err)
	}
	if !reflect.DeepEqual(sk, spanner.Key{"ord-1"}) {
		t.Fatalf("SpannerKey = %#v", sk)
	}
}

func TestRetconStepMutations(t *testing.T) {
	muts := RetconStep("step-1", "inc-1", []Write{
		{TableName: "Customers", RowKey: `["c1"]`, Op: OpUpdate},
		{TableName: "Orders", RowKey: `["o1"]`, Op: OpDelete},
	})
	if len(muts) != 3 {
		t.Fatalf("len(muts) = %d, want 3", len(muts))
	}

	// Distinct steps produce distinct TurnSeq values so they never collide on AgentStepsByConversation.
	if turnSeqForStep("step-1") == turnSeqForStep("step-2") {
		t.Fatal("expected distinct TurnSeq for distinct step IDs")
	}
	if turnSeqForStep("step-1") <= 0 {
		t.Fatalf("expected positive TurnSeq, got %d", turnSeqForStep("step-1"))
	}
}
