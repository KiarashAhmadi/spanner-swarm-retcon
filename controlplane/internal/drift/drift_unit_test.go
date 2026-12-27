package drift

import (
	"encoding/json"
	"reflect"
	"testing"
)

func TestReconstructRowKey(t *testing.T) {
	tests := []struct {
		name     string
		pkCols   []PKColumn
		keysJSON string
		want     string
	}{
		{
			name:     "single string pk",
			pkCols:   []PKColumn{{Name: "EntityId", BaseType: "STRING"}},
			keysJSON: `{"EntityId":"e42"}`,
			want:     `["e42"]`,
		},
		{
			name:     "composite string and int64 pk in ordinal order",
			pkCols:   []PKColumn{{Name: "RecordId", BaseType: "STRING"}, {Name: "LineNo", BaseType: "INT64"}},
			keysJSON: `{"LineNo":"2","RecordId":"42"}`,
			want:     `["42","2"]`,
		},
		{
			name:     "numeric json int64 pk",
			pkCols:   []PKColumn{{Name: "RecordId", BaseType: "INT64"}, {Name: "Tag", BaseType: "STRING"}},
			keysJSON: `{"RecordId":9007199254740993,"Tag":"a"}`,
			want:     `["9007199254740993","a"]`,
		},
		{
			name:     "special chars quotes backslash angle brackets ampersand non-ascii",
			pkCols:   []PKColumn{{Name: "K1", BaseType: "STRING"}, {Name: "K2", BaseType: "STRING"}},
			keysJSON: `{"K1":"a\"b\\c<&>","K2":"café"}`,
			want:     `["a\"b\\c<&>","café"]`,
		},
		{
			name:     "bool json booleans",
			pkCols:   []PKColumn{{Name: "B1", BaseType: "BOOL"}, {Name: "B2", BaseType: "BOOL"}},
			keysJSON: `{"B1":true,"B2":false}`,
			want:     `["true","false"]`,
		},
		{
			name:     "uuid uppercase normalized to lowercase",
			pkCols:   []PKColumn{{Name: "U", BaseType: "UUID"}},
			keysJSON: `{"U":"550E8400-E29B-41D4-A716-446655440000"}`,
			want:     `["550e8400-e29b-41d4-a716-446655440000"]`,
		},
		{
			name: "timestamp trimming and offset normalization",
			pkCols: []PKColumn{
				{Name: "T1", BaseType: "TIMESTAMP"},
				{Name: "T2", BaseType: "TIMESTAMP"},
				{Name: "T3", BaseType: "TIMESTAMP"},
				{Name: "T4", BaseType: "TIMESTAMP"},
			},
			keysJSON: `{"T1":"2026-12-26T12:00:00.000000Z","T2":"2026-12-26T12:00:00.500000Z","T3":"2026-12-26T14:00:00+02:00","T4":"2026-12-26T12:00:00.123456789Z"}`,
			want:     `["2026-12-26T12:00:00Z","2026-12-26T12:00:00.5Z","2026-12-26T12:00:00Z","2026-12-26T12:00:00.123456789Z"]`,
		},
		{
			name:     "bytes base64 not double encoded including empty",
			pkCols:   []PKColumn{{Name: "B1", BaseType: "BYTES"}, {Name: "B2", BaseType: "BYTES"}},
			keysJSON: `{"B1":"3q2+7w==","B2":""}`,
			want:     `["3q2+7w==",""]`,
		},
		{
			name: "all 7 pk types composite",
			pkCols: []PKColumn{
				{Name: "KeyUuid", BaseType: "UUID"},
				{Name: "KeyTs", BaseType: "TIMESTAMP"},
				{Name: "KeyDate", BaseType: "DATE"},
				{Name: "KeyBytes", BaseType: "BYTES"},
				{Name: "KeyBool", BaseType: "BOOL"},
				{Name: "KeyInt", BaseType: "INT64"},
				{Name: "KeyStr", BaseType: "STRING"},
			},
			keysJSON: `{"KeyStr":"s","KeyInt":"-7","KeyBool":true,"KeyBytes":"AQID","KeyDate":"2026-12-26","KeyTs":"2026-12-26T00:00:00Z","KeyUuid":"550e8400-e29b-41d4-a716-446655440000"}`,
			want:     `["550e8400-e29b-41d4-a716-446655440000","2026-12-26T00:00:00Z","2026-12-26","AQID","true","-7","s"]`,
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			got, err := ReconstructRowKey(tc.pkCols, json.RawMessage(tc.keysJSON))
			if err != nil {
				t.Fatalf("ReconstructRowKey: %v", err)
			}
			if got != tc.want {
				t.Fatalf("ReconstructRowKey = %q, want %q", got, tc.want)
			}
		})
	}
}

func TestReconstructRowKeyErrors(t *testing.T) {
	if _, err := ReconstructRowKey(nil, json.RawMessage(`{"Id":"1"}`)); err == nil {
		t.Fatal("expected error for empty pkCols")
	}
	if _, err := ReconstructRowKey([]PKColumn{{Name: "Id", BaseType: "STRING"}}, nil); err == nil {
		t.Fatal("expected error for empty keys JSON")
	}
	if _, err := ReconstructRowKey([]PKColumn{{Name: "Id", BaseType: "STRING"}}, json.RawMessage(`{"Other":"1"}`)); err == nil {
		t.Fatal("expected error for missing pk column")
	}
	if _, err := ReconstructRowKey([]PKColumn{{Name: "B", BaseType: "BYTES"}}, json.RawMessage(`{"B":"not-valid-base64!"}`)); err == nil {
		t.Fatal("expected error for invalid base64 BYTES")
	}
}

func TestPrimaryKeyColumnsFromRecord(t *testing.T) {
	cols := []ColumnType{
		{Name: "Label", Type: json.RawMessage(`{"code":"STRING"}`), IsPrimaryKey: false, OrdinalPosition: 8},
		{Name: "KeyStr", Type: json.RawMessage(`{"code":"STRING"}`), IsPrimaryKey: true, OrdinalPosition: 7},
		{Name: "KeyInt", Type: json.RawMessage(`{"code":"INT64"}`), IsPrimaryKey: true, OrdinalPosition: 6},
		{Name: "KeyBool", Type: json.RawMessage(`{"code":"BOOL"}`), IsPrimaryKey: true, OrdinalPosition: 5},
		{Name: "KeyBytes", Type: json.RawMessage(`{"code":"BYTES"}`), IsPrimaryKey: true, OrdinalPosition: 4},
		{Name: "KeyDate", Type: json.RawMessage(`{"code":"DATE"}`), IsPrimaryKey: true, OrdinalPosition: 3},
		{Name: "KeyTs", Type: json.RawMessage(`{"code":"TIMESTAMP"}`), IsPrimaryKey: true, OrdinalPosition: 2},
		{Name: "KeyUuid", Type: json.RawMessage(`{"code":"UUID"}`), IsPrimaryKey: true, OrdinalPosition: 1},
	}
	got := PrimaryKeyColumnsFromRecord(cols)
	want := []PKColumn{
		{Name: "KeyUuid", BaseType: "UUID"},
		{Name: "KeyTs", BaseType: "TIMESTAMP"},
		{Name: "KeyDate", BaseType: "DATE"},
		{Name: "KeyBytes", BaseType: "BYTES"},
		{Name: "KeyBool", BaseType: "BOOL"},
		{Name: "KeyInt", BaseType: "INT64"},
		{Name: "KeyStr", BaseType: "STRING"},
	}
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("PrimaryKeyColumnsFromRecord = %+v, want %+v", got, want)
	}
}
