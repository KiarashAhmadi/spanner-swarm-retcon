package drift

import (
	"context"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"
)

type memPartitionStore struct {
	mu    sync.Mutex
	parts map[string]Partition
}

func newMemPartitionStore() *memPartitionStore {
	return &memPartitionStore{parts: make(map[string]Partition)}
}

func (m *memPartitionStore) LoadActivePartitions(_ context.Context, streamName string) ([]Partition, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	var out []Partition
	for _, p := range m.parts {
		if p.StreamName == streamName && p.State != PartitionStateFinished {
			out = append(out, p)
		}
	}
	return out, nil
}

func (m *memPartitionStore) HasAnyPartition(_ context.Context, streamName string) (bool, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	for _, p := range m.parts {
		if p.StreamName == streamName {
			return true, nil
		}
	}
	return false, nil
}

func (m *memPartitionStore) EnsurePartition(_ context.Context, p Partition) (bool, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	key := p.StreamName + "|" + p.PartitionToken
	if _, exists := m.parts[key]; exists {
		return false, nil
	}
	m.parts[key] = p
	return true, nil
}

func (m *memPartitionStore) UpdatePartition(_ context.Context, streamName, token, state string, watermark time.Time) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	key := streamName + "|" + token
	p, ok := m.parts[key]
	if !ok {
		return fmt.Errorf("partition %q not found", token)
	}
	p.State = state
	p.Watermark = watermark
	m.parts[key] = p
	return nil
}

type memStreamReader struct {
	mu      sync.Mutex
	streams map[string][]ChangeRecord
	reads   []readCall
}

type readCall struct {
	token   string
	startTs time.Time
	endTs   time.Time
}

func (r *memStreamReader) ReadPartition(
	_ context.Context,
	_ string,
	partitionToken string,
	startTs time.Time,
	endTs time.Time,
	_ int64,
	onRecord func(ChangeRecord) error,
) error {
	r.mu.Lock()
	r.reads = append(r.reads, readCall{token: partitionToken, startTs: startTs, endTs: endTs})
	recs := append([]ChangeRecord(nil), r.streams[partitionToken]...)
	r.mu.Unlock()

	for _, cr := range recs {
		filtered := filterChangeRecord(cr, startTs, endTs)
		if len(filtered.DataChangeRecords) == 0 && len(filtered.ChildPartitionsRecords) == 0 && len(filtered.HeartbeatRecords) == 0 {
			continue
		}
		if err := onRecord(filtered); err != nil {
			return err
		}
	}
	return nil
}

func filterChangeRecord(cr ChangeRecord, startTs, endTs time.Time) ChangeRecord {
	var out ChangeRecord
	inRange := func(ts time.Time) bool {
		if !startTs.IsZero() && ts.Before(startTs) {
			return false
		}
		if !endTs.IsZero() && ts.After(endTs) {
			return false
		}
		return true
	}
	for _, d := range cr.DataChangeRecords {
		if inRange(d.CommitTimestamp) {
			out.DataChangeRecords = append(out.DataChangeRecords, d)
		}
	}
	for _, c := range cr.ChildPartitionsRecords {
		if inRange(c.StartTimestamp) {
			out.ChildPartitionsRecords = append(out.ChildPartitionsRecords, c)
		}
	}
	for _, h := range cr.HeartbeatRecords {
		if inRange(h.Timestamp) {
			out.HeartbeatRecords = append(out.HeartbeatRecords, h)
		}
	}
	return out
}

type memLineage struct {
	mu      sync.Mutex
	tracked map[string]bool // table|rowKey|unixNano
	drifts  map[string]DriftEvent
}

func newMemLineage() *memLineage {
	return &memLineage{
		tracked: make(map[string]bool),
		drifts:  make(map[string]DriftEvent),
	}
}

func lineageKey(table, rowKey string, ts time.Time) string {
	return fmt.Sprintf("%s|%s|%d", table, rowKey, ts.UTC().UnixNano())
}

func (l *memLineage) MarkTracked(table, rowKey string, ts time.Time) {
	l.mu.Lock()
	defer l.mu.Unlock()
	l.tracked[lineageKey(table, rowKey, ts)] = true
}

func (l *memLineage) HasRowWrite(_ context.Context, tableName, rowKey string, commitTs time.Time) (bool, error) {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.tracked[lineageKey(tableName, rowKey, commitTs)], nil
}

func (l *memLineage) RecordDriftEvent(_ context.Context, ev DriftEvent) error {
	l.mu.Lock()
	defer l.mu.Unlock()
	l.drifts[lineageKey(ev.TableName, ev.RowKey, ev.CommitTs)] = ev
	return nil
}

type memArchiver struct {
	mu   sync.Mutex
	rows []ArchiveRow
}

func (a *memArchiver) Archive(_ context.Context, rows []ArchiveRow) error {
	a.mu.Lock()
	defer a.mu.Unlock()
	a.rows = append(a.rows, rows...)
	return nil
}

func TestDetectorFlagsRogueWritesAndIgnoresTrackedWrites(t *testing.T) {
	t0 := time.Date(2026, 12, 25, 10, 0, 0, 0, time.UTC)
	t1 := t0.Add(time.Second)
	t2 := t0.Add(2 * time.Second)
	t3 := t0.Add(3 * time.Second)
	t4 := t0.Add(4 * time.Second)
	t5 := t0.Add(5 * time.Second)

	parts := newMemPartitionStore()
	lineage := newMemLineage()
	archiver := &memArchiver{}

	// SDK write & retcon recovery write are tracked in RowWrites.
	lineage.MarkTracked("Customers", `["c-sdk"]`, t1)
	lineage.MarkTracked("Customers", `["c-retcon"]`, t2)

	reader := &memStreamReader{
		streams: map[string][]ChangeRecord{
			RootPartitionToken: {
				{
					DataChangeRecords: []DataChangeRecord{
						{
							CommitTimestamp:     t1,
							RecordSequence:      "0001",
							ServerTransactionID: "tx-sdk",
							TableName:           "Customers",
							ModType:             "INSERT",
							Mods:                []Mod{{Keys: json.RawMessage(`{"CustomerId":"c-sdk"}`)}},
						},
						{
							CommitTimestamp:     t2,
							RecordSequence:      "0002",
							ServerTransactionID: "tx-retcon",
							TableName:           "Customers",
							ModType:             "UPDATE",
							Mods:                []Mod{{Keys: json.RawMessage(`{"CustomerId":"c-retcon"}`)}},
						},
						{
							CommitTimestamp:     t3,
							RecordSequence:      "0003",
							ServerTransactionID: "tx-rogue-ins",
							TableName:           "Customers",
							ModType:             "INSERT",
							Mods:                []Mod{{Keys: json.RawMessage(`{"CustomerId":"c-rogue"}`)}},
						},
						{
							CommitTimestamp:     t4,
							RecordSequence:      "0004",
							ServerTransactionID: "tx-rogue-upd",
							TableName:           "Customers",
							ModType:             "UPDATE",
							Mods:                []Mod{{Keys: json.RawMessage(`{"CustomerId":"c-rogue"}`)}},
						},
						{
							CommitTimestamp:     t5,
							RecordSequence:      "0005",
							ServerTransactionID: "tx-rogue-del",
							TableName:           "Customers",
							ModType:             "DELETE",
							Mods:                []Mod{{Keys: json.RawMessage(`{"CustomerId":"c-rogue"}`)}},
						},
						{
							// Non-business control table: archived, never flagged as drift.
							CommitTimestamp:     t5,
							RecordSequence:      "0006",
							ServerTransactionID: "tx-inc",
							TableName:           "Incidents",
							ModType:             "INSERT",
							ColumnTypes:         []ColumnType{{Name: "IncidentId", IsPrimaryKey: true, OrdinalPosition: 1}},
							Mods:                []Mod{{Keys: json.RawMessage(`{"IncidentId":"inc-1"}`)}},
						},
					},
				},
			},
		},
	}

	det, err := NewDetector(
		parts,
		reader,
		lineage,
		archiver,
		map[string][]string{"Customers": {"CustomerId"}},
		DetectorConfig{
			StreamName:     DefaultStreamName,
			StartTimestamp: t0,
			EndTimestamp:   t5,
		},
	)
	if err != nil {
		t.Fatalf("NewDetector: %v", err)
	}
	if err := det.Run(context.Background()); err != nil {
		t.Fatalf("Run: %v", err)
	}

	if len(lineage.drifts) != 3 {
		t.Fatalf("got %d drift events, want 3 (INSERT, UPDATE, DELETE): %+v", len(lineage.drifts), lineage.drifts)
	}
	for _, ts := range []time.Time{t3, t4, t5} {
		if _, ok := lineage.drifts[lineageKey("Customers", `["c-rogue"]`, ts)]; !ok {
			t.Fatalf("missing drift event for rogue write at %v", ts)
		}
	}
	// All 6 records (including Incidents) must be archived.
	if len(archiver.rows) != 6 {
		t.Fatalf("got %d archived rows, want 6", len(archiver.rows))
	}
}

func TestDetectorChildPartitionsAndCheckpointResume(t *testing.T) {
	t0 := time.Date(2026, 12, 25, 10, 0, 0, 0, time.UTC)
	t1 := t0.Add(1 * time.Second)
	t2 := t0.Add(2 * time.Second)
	t3 := t0.Add(3 * time.Second)
	t4 := t0.Add(4 * time.Second)

	parts := newMemPartitionStore()
	lineage := newMemLineage()
	archiver := &memArchiver{}

	reader := &memStreamReader{
		streams: map[string][]ChangeRecord{
			RootPartitionToken: {
				{
					DataChangeRecords: []DataChangeRecord{
						{
							CommitTimestamp:     t1,
							RecordSequence:      "0001",
							ServerTransactionID: "tx-1",
							TableName:           "Customers",
							ModType:             "INSERT",
							Mods:                []Mod{{Keys: json.RawMessage(`{"CustomerId":"c1"}`)}},
						},
					},
					ChildPartitionsRecords: []ChildPartitionsRecord{
						{
							StartTimestamp: t2,
							RecordSequence: "0002",
							ChildPartitions: []ChildPartition{
								{Token: "child-a", ParentPartitionTokens: []string{RootPartitionToken}},
								{Token: "child-b", ParentPartitionTokens: []string{RootPartitionToken}},
							},
						},
					},
				},
			},
			"child-a": {
				{
					DataChangeRecords: []DataChangeRecord{
						{
							CommitTimestamp:     t2,
							RecordSequence:      "0001",
							ServerTransactionID: "tx-a",
							TableName:           "Customers",
							ModType:             "INSERT",
							Mods:                []Mod{{Keys: json.RawMessage(`{"CustomerId":"ca"}`)}},
						},
					},
					HeartbeatRecords: []HeartbeatRecord{{Timestamp: t3}},
				},
				{
					DataChangeRecords: []DataChangeRecord{
						{
							CommitTimestamp:     t4,
							RecordSequence:      "0002",
							ServerTransactionID: "tx-a2",
							TableName:           "Customers",
							ModType:             "UPDATE",
							Mods:                []Mod{{Keys: json.RawMessage(`{"CustomerId":"ca"}`)}},
						},
					},
				},
			},
			"child-b": {
				{
					// Simulate merge duplicate token emitted twice: must not reset or double-run.
					ChildPartitionsRecords: []ChildPartitionsRecord{},
					HeartbeatRecords:       []HeartbeatRecord{{Timestamp: t3}},
				},
			},
		},
	}

	// Run 1: bounded up to t3. Root splits into child-a and child-b; root becomes FINISHED, children stay RUNNING at t3.
	det1, err := NewDetector(
		parts, reader, lineage, archiver,
		map[string][]string{"Customers": {"CustomerId"}},
		DetectorConfig{StartTimestamp: t0, EndTimestamp: t3},
	)
	if err != nil {
		t.Fatalf("NewDetector 1: %v", err)
	}
	if err := det1.Run(context.Background()); err != nil {
		t.Fatalf("Run 1: %v", err)
	}

	if parts.parts[DefaultStreamName+"|"+RootPartitionToken].State != PartitionStateFinished {
		t.Fatalf("root partition state = %q, want FINISHED", parts.parts[DefaultStreamName+"|"+RootPartitionToken].State)
	}
	if parts.parts[DefaultStreamName+"|child-a"].State != PartitionStateRunning {
		t.Fatalf("child-a state = %q, want RUNNING", parts.parts[DefaultStreamName+"|child-a"].State)
	}
	if len(lineage.drifts) != 2 {
		t.Fatalf("run 1 drifts = %d, want 2 (c1, ca@t2)", len(lineage.drifts))
	}

	// Run 2 (simulated restart): bounded up to t4. Should resume ONLY child-a and child-b from t3 (not root!).
	prevReads := len(reader.reads)
	det2, err := NewDetector(
		parts, reader, lineage, archiver,
		map[string][]string{"Customers": {"CustomerId"}},
		DetectorConfig{StartTimestamp: t0, EndTimestamp: t4},
	)
	if err != nil {
		t.Fatalf("NewDetector 2: %v", err)
	}
	if err := det2.Run(context.Background()); err != nil {
		t.Fatalf("Run 2: %v", err)
	}

	for _, call := range reader.reads[prevReads:] {
		if call.token == RootPartitionToken {
			t.Fatal("root partition was re-read after being marked FINISHED")
		}
		if !call.startTs.Equal(t3) {
			t.Fatalf("partition %q resumed at %v, want %v", call.token, call.startTs, t3)
		}
	}
	if _, ok := lineage.drifts[lineageKey("Customers", `["ca"]`, t4)]; !ok {
		t.Fatal("missing drift event from resumed child-a at t4")
	}
}

func TestDetectorPartitionMergeDeduplicated(t *testing.T) {
	t0 := time.Date(2026, 12, 25, 10, 0, 0, 0, time.UTC)
	t1 := t0.Add(time.Second)
	t2 := t0.Add(2 * time.Second)

	parts := newMemPartitionStore()
	_, _ = parts.EnsurePartition(context.Background(), Partition{
		StreamName:     DefaultStreamName,
		PartitionToken: "parent-1",
		StartTs:        t0,
		Watermark:      t0,
		State:          PartitionStateCreated,
	})
	_, _ = parts.EnsurePartition(context.Background(), Partition{
		StreamName:     DefaultStreamName,
		PartitionToken: "parent-2",
		StartTs:        t0,
		Watermark:      t0,
		State:          PartitionStateCreated,
	})

	mergeRecord := ChangeRecord{
		ChildPartitionsRecords: []ChildPartitionsRecord{
			{
				StartTimestamp: t1,
				RecordSequence: "0001",
				ChildPartitions: []ChildPartition{
					{Token: "merged-child", ParentPartitionTokens: []string{"parent-1", "parent-2"}},
				},
			},
		},
	}

	reader := &memStreamReader{
		streams: map[string][]ChangeRecord{
			"parent-1": {mergeRecord},
			"parent-2": {mergeRecord},
			"merged-child": {
				{
					DataChangeRecords: []DataChangeRecord{
						{
							CommitTimestamp:     t2,
							RecordSequence:      "0001",
							ServerTransactionID: "tx-merged",
							TableName:           "Customers",
							ModType:             "INSERT",
							Mods:                []Mod{{Keys: json.RawMessage(`{"CustomerId":"cm"}`)}},
						},
					},
				},
			},
		},
	}

	lineage := newMemLineage()
	archiver := &memArchiver{}
	det, err := NewDetector(
		parts, reader, lineage, archiver,
		map[string][]string{"Customers": {"CustomerId"}},
		DetectorConfig{StartTimestamp: t0, EndTimestamp: t2},
	)
	if err != nil {
		t.Fatalf("NewDetector: %v", err)
	}
	if err := det.Run(context.Background()); err != nil {
		t.Fatalf("Run: %v", err)
	}

	mergedReads := 0
	for _, r := range reader.reads {
		if r.token == "merged-child" {
			mergedReads++
		}
	}
	if mergedReads != 1 {
		t.Fatalf("merged-child read %d times, want 1", mergedReads)
	}
	if len(archiver.rows) != 1 {
		t.Fatalf("archived %d rows, want 1", len(archiver.rows))
	}
}

func TestBigQuerySchemaDDLMatchesRecoveryTables(t *testing.T) {
	schemaPath := filepath.Join("..", "..", "..", "infra", "bigquery", "schema.sql")
	raw, err := os.ReadFile(schemaPath)
	if err != nil {
		t.Fatalf("read %s: %v", schemaPath, err)
	}
	sql := string(raw)
	for _, want := range []string{
		"CREATE TABLE IF NOT EXISTS `${DATASET}.change_records`",
		"CREATE OR REPLACE VIEW `${DATASET}.recovery_events`",
		"'Incidents'",
		"'Actions'",
		"'ReviewItems'",
		"'QuarantinedRows'",
		"commit_timestamp",
		"server_transaction_id",
		"record_sequence",
		"mod_index",
	} {
		if !strings.Contains(sql, want) {
			t.Fatalf("infra/bigquery/schema.sql missing expected clause %q", want)
		}
	}
}
