package drift

import (
	"encoding/json"
	"testing"
	"time"
)

func TestReconstructRowKey(t *testing.T) {
	tests := []struct {
		name     string
		pkCols   []string
		keysJSON string
		want     string
	}{
		{
			name:     "single string pk",
			pkCols:   []string{"CustomerId"},
			keysJSON: `{"CustomerId":"c42"}`,
			want:     `["c42"]`,
		},
		{
			name:     "composite string and int64 pk in ordinal order",
			pkCols:   []string{"OrderId", "LineNo"},
			keysJSON: `{"LineNo":"2","OrderId":"42"}`,
			want:     `["42","2"]`,
		},
		{
			name:     "numeric json int64 pk",
			pkCols:   []string{"OrderId", "Tag"},
			keysJSON: `{"OrderId":9007199254740993,"Tag":"a"}`,
			want:     `["9007199254740993","a"]`,
		},
		{
			name:     "special chars quotes backslash angle brackets ampersand non-ascii",
			pkCols:   []string{"K1", "K2"},
			keysJSON: `{"K1":"a\"b\\c<&>","K2":"café"}`,
			want:     `["a\"b\\c<&>","café"]`,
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
	if _, err := ReconstructRowKey([]string{"Id"}, nil); err == nil {
		t.Fatal("expected error for empty keys JSON")
	}
	if _, err := ReconstructRowKey([]string{"Id"}, json.RawMessage(`{"Other":"1"}`)); err == nil {
		t.Fatal("expected error for missing pk column")
	}
}

func TestPrimaryKeyColumnsFromRecord(t *testing.T) {
	cols := []ColumnType{
		{Name: "Name", IsPrimaryKey: false, OrdinalPosition: 3},
		{Name: "LinkedCustomerId", IsPrimaryKey: true, OrdinalPosition: 2},
		{Name: "CustomerId", IsPrimaryKey: true, OrdinalPosition: 1},
	}
	got := PrimaryKeyColumnsFromRecord(cols)
	if len(got) != 2 || got[0] != "CustomerId" || got[1] != "LinkedCustomerId" {
		t.Fatalf("PrimaryKeyColumnsFromRecord = %v, want [CustomerId LinkedCustomerId]", got)
	}
}

func TestFormatArchiveRowsAndInsertID(t *testing.T) {
	commitTs := time.Date(2026, 12, 25, 10, 2, 0, 0, time.UTC)
	archivedAt := time.Date(2026, 12, 25, 10, 2, 1, 0, time.UTC)

	rec := DataChangeRecord{
		CommitTimestamp:                      commitTs,
		RecordSequence:                       "00000001",
		ServerTransactionID:                  "tx-abc",
		IsLastRecordInTransactionInPartition: true,
		TableName:                            "Customers",
		ModType:                              "UPDATE",
		ValueCaptureType:                     "NEW_ROW_AND_OLD_VALUES",
		ColumnTypes: []ColumnType{
			{Name: "CustomerId", Type: json.RawMessage(`{"code":"STRING"}`), IsPrimaryKey: true, OrdinalPosition: 1},
			{Name: "Tier", Type: json.RawMessage(`{"code":"STRING"}`), IsPrimaryKey: false, OrdinalPosition: 2},
		},
		Mods: []Mod{
			{
				Keys:      json.RawMessage(`{"CustomerId":"c1"}`),
				NewValues: json.RawMessage(`{"Tier":"VIP"}`),
				OldValues: json.RawMessage(`{"Tier":"STANDARD"}`),
			},
			{
				Keys:      json.RawMessage(`{"CustomerId":"c2"}`),
				NewValues: json.RawMessage(`{"Tier":"GOLD"}`),
				OldValues: json.RawMessage(`{"Tier":"STANDARD"}`),
			},
		},
	}

	rows, err := FormatArchiveRows(rec, nil, archivedAt)
	if err != nil {
		t.Fatalf("FormatArchiveRows: %v", err)
	}
	if len(rows) != 2 {
		t.Fatalf("got %d rows, want 2", len(rows))
	}

	if rows[0].InsertID != "tx-abc:00000001:0" {
		t.Fatalf("rows[0].InsertID = %q, want tx-abc:00000001:0", rows[0].InsertID)
	}
	if rows[1].InsertID != "tx-abc:00000001:1" {
		t.Fatalf("rows[1].InsertID = %q, want tx-abc:00000001:1", rows[1].InsertID)
	}
	if rows[0].RowKey != `["c1"]` || rows[1].RowKey != `["c2"]` {
		t.Fatalf("unexpected row keys: %q, %q", rows[0].RowKey, rows[1].RowKey)
	}
	if rows[0].TableName != "Customers" || rows[0].ModType != "UPDATE" {
		t.Fatalf("unexpected table/mod: %+v", rows[0])
	}
	if rows[0].NewValues != `{"Tier":"VIP"}` || rows[0].OldValues != `{"Tier":"STANDARD"}` {
		t.Fatalf("unexpected values: new=%s old=%s", rows[0].NewValues, rows[0].OldValues)
	}

	// Verify determinism across repeated calls (retry deduplication).
	rows2, err := FormatArchiveRows(rec, nil, archivedAt)
	if err != nil {
		t.Fatalf("FormatArchiveRows retry: %v", err)
	}
	if rows[0].InsertID != rows2[0].InsertID || rows[1].InsertID != rows2[1].InsertID {
		t.Fatal("InsertID is not deterministic across retries")
	}
}

func TestIsRecoveryEventTable(t *testing.T) {
	for _, tbl := range []string{"Incidents", "Actions", "ReviewItems", "QuarantinedRows"} {
		if !IsRecoveryEventTable(tbl) {
			t.Fatalf("expected %s to be a recovery event table", tbl)
		}
	}
	for _, tbl := range []string{"Customers", "Orders", "DriftEvents", "StreamPartitions"} {
		if IsRecoveryEventTable(tbl) {
			t.Fatalf("expected %s NOT to be a recovery event table", tbl)
		}
	}
}
