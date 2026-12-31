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
	"github.com/google/uuid"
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
