package drift

import (
	"context"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

func strPK(name string) []PKColumn {
	return []PKColumn{{Name: name, BaseType: "STRING"}}
}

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

	// SDK write & retcon recovery write are tracked in retcon.RowWrites.
	lineage.MarkTracked("Entities", `["e-sdk"]`, t1)
	lineage.MarkTracked("Entities", `["e-retcon"]`, t2)

	reader := &memStreamReader{
		streams: map[string][]ChangeRecord{
			RootPartitionToken: {
				{
					DataChangeRecords: []DataChangeRecord{
						{
							CommitTimestamp:     t1,
							RecordSequence:      "0001",
							ServerTransactionID: "tx-sdk",
							TableName:           "Entities",
							ModType:             "INSERT",
							Mods:                []Mod{{Keys: json.RawMessage(`{"EntityId":"e-sdk"}`)}},
						},
						{
							CommitTimestamp:     t2,
							RecordSequence:      "0002",
							ServerTransactionID: "tx-retcon",
							TableName:           "Entities",
							ModType:             "UPDATE",
							Mods:                []Mod{{Keys: json.RawMessage(`{"EntityId":"e-retcon"}`)}},
						},
						{
							CommitTimestamp:     t3,
							RecordSequence:      "0003",
							ServerTransactionID: "tx-rogue-ins",
							TableName:           "Entities",
							ModType:             "INSERT",
							Mods:                []Mod{{Keys: json.RawMessage(`{"EntityId":"e-rogue"}`)}},
						},
						{
							CommitTimestamp:     t4,
							RecordSequence:      "0004",
							ServerTransactionID: "tx-rogue-upd",
							TableName:           "Entities",
							ModType:             "UPDATE",
							Mods:                []Mod{{Keys: json.RawMessage(`{"EntityId":"e-rogue"}`)}},
						},
						{
							CommitTimestamp:     t5,
							RecordSequence:      "0005",
							ServerTransactionID: "tx-rogue-del",
							TableName:           "Entities",
							ModType:             "DELETE",
							Mods:                []Mod{{Keys: json.RawMessage(`{"EntityId":"e-rogue"}`)}},
						},
						{
							// Non-business control table: archived, never flagged as drift.
							CommitTimestamp:     t5,
							RecordSequence:      "0006",
							ServerTransactionID: "tx-inc",
							TableName:           "retcon.Incidents",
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
		map[string][]PKColumn{"Entities": strPK("EntityId")},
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
		if _, ok := lineage.drifts[lineageKey("Entities", `["e-rogue"]`, ts)]; !ok {
			t.Fatalf("missing drift event for rogue write at %v", ts)
		}
	}
	// All 6 records (including retcon.Incidents) must be archived.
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
							TableName:           "Entities",
							ModType:             "INSERT",
							Mods:                []Mod{{Keys: json.RawMessage(`{"EntityId":"e1"}`)}},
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
							TableName:           "Entities",
							ModType:             "INSERT",
							Mods:                []Mod{{Keys: json.RawMessage(`{"EntityId":"ea"}`)}},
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
							TableName:           "Entities",
							ModType:             "UPDATE",
							Mods:                []Mod{{Keys: json.RawMessage(`{"EntityId":"ea"}`)}},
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
		map[string][]PKColumn{"Entities": strPK("EntityId")},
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
		t.Fatalf("run 1 drifts = %d, want 2 (e1, ea@t2)", len(lineage.drifts))
	}

	// Run 2 (simulated restart): bounded up to t4. Should resume ONLY child-a and child-b from t3 (not root!).
	prevReads := len(reader.reads)
	det2, err := NewDetector(
		parts, reader, lineage, archiver,
		map[string][]PKColumn{"Entities": strPK("EntityId")},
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
	if _, ok := lineage.drifts[lineageKey("Entities", `["ea"]`, t4)]; !ok {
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
							TableName:           "Entities",
							ModType:             "INSERT",
							Mods:                []Mod{{Keys: json.RawMessage(`{"EntityId":"em"}`)}},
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
		map[string][]PKColumn{"Entities": strPK("EntityId")},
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
		"'retcon.Incidents'",
		"'retcon.Actions'",
		"'retcon.ReviewItems'",
		"'retcon.QuarantinedRows'",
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

type memCatalogProvider struct {
	mu    sync.Mutex
	pks   map[string][]PKColumn
	calls atomic.Int64
	onReq func()
}

func (p *memCatalogProvider) Set(pks map[string][]PKColumn) {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.pks = copyBusinessPKs(pks)
}

func (p *memCatalogProvider) LoadBusinessPKs(_ context.Context) (map[string][]PKColumn, error) {
	p.calls.Add(1)
	p.mu.Lock()
	out := copyBusinessPKs(p.pks)
	cb := p.onReq
	p.mu.Unlock()
	if cb != nil {
		cb()
	}
	return out, nil
}

type blockingStreamReader struct {
	started chan struct{}
}

func (r *blockingStreamReader) ReadPartition(ctx context.Context, _, _ string, _, _ time.Time, _ int64, _ func(ChangeRecord) error) error {
	select {
	case r.started <- struct{}{}:
	default:
	}
	<-ctx.Done()
	return ctx.Err()
}

func TestDetectorLiveCatalogRefresh(t *testing.T) {
	ctx := context.Background()
	t0 := time.Date(2026, 12, 26, 10, 0, 0, 0, time.UTC)
	now := t0

	provider := &memCatalogProvider{
		pks: map[string][]PKColumn{
			"Entities": strPK("EntityId"),
		},
	}
	parts := newMemPartitionStore()
	lineage := newMemLineage()
	archiver := &memArchiver{}
	reader := &memStreamReader{}

	det, err := NewDetector(
		parts, reader, lineage, archiver,
		map[string][]PKColumn{"Entities": strPK("EntityId")},
		DetectorConfig{
			CatalogProvider:        provider,
			CatalogRefreshInterval: time.Hour,
			CatalogMissCooldown:    5 * time.Second,
		},
	)
	if err != nil {
		t.Fatalf("NewDetector: %v", err)
	}
	det.now = func() time.Time { return now }

	// 1. Unknown retcon.* table must NOT trigger a cache-miss catalog refresh.
	if err := det.handleDataChange(ctx, DataChangeRecord{
		CommitTimestamp:     t0,
		RecordSequence:      "0001",
		ServerTransactionID: "tx-retcon",
		TableName:           "retcon.Incidents",
		ModType:             "INSERT",
		ColumnTypes:         []ColumnType{{Name: "IncidentId", IsPrimaryKey: true, OrdinalPosition: 1}},
		Mods:                []Mod{{Keys: json.RawMessage(`{"IncidentId":"inc-1"}`)}},
	}); err != nil {
		t.Fatalf("handleDataChange retcon.Incidents: %v", err)
	}
	if got := provider.calls.Load(); got != 0 {
		t.Fatalf("retcon.* table triggered %d catalog refreshes, want 0", got)
	}

	// 2. Newly attached named-schema table app.Assets triggers cache-miss refresh and flags drift.
	provider.Set(map[string][]PKColumn{
		"Entities":   strPK("EntityId"),
		"app.Assets": strPK("AssetId"),
	})
	if err := det.handleDataChange(ctx, DataChangeRecord{
		CommitTimestamp:     t0.Add(time.Second),
		RecordSequence:      "0002",
		ServerTransactionID: "tx-asset",
		TableName:           "app.Assets",
		ModType:             "INSERT",
		Mods:                []Mod{{Keys: json.RawMessage(`{"AssetId":"a1"}`)}},
	}); err != nil {
		t.Fatalf("handleDataChange app.Assets: %v", err)
	}
	if got := provider.calls.Load(); got != 1 {
		t.Fatalf("provider calls after app.Assets miss = %d, want 1", got)
	}
	if _, ok := lineage.drifts[lineageKey("app.Assets", `["a1"]`, t0.Add(time.Second))]; !ok {
		t.Fatalf("expected drift event for newly attached app.Assets, got %+v", lineage.drifts)
	}

	// 3. Another unknown table within CatalogMissCooldown is rate-limited (no immediate refresh).
	provider.Set(map[string][]PKColumn{
		"Entities":   strPK("EntityId"),
		"app.Assets": strPK("AssetId"),
		"NewTable":   strPK("Id"),
	})
	now = t0.Add(2 * time.Second)
	if err := det.handleDataChange(ctx, DataChangeRecord{
		CommitTimestamp:     now,
		RecordSequence:      "0003",
		ServerTransactionID: "tx-new-early",
		TableName:           "NewTable",
		ModType:             "INSERT",
		ColumnTypes:         []ColumnType{{Name: "Id", IsPrimaryKey: true, OrdinalPosition: 1}},
		Mods:                []Mod{{Keys: json.RawMessage(`{"Id":"n1"}`)}},
	}); err != nil {
		t.Fatalf("handleDataChange NewTable early: %v", err)
	}
	if got := provider.calls.Load(); got != 1 {
		t.Fatalf("cooldown violated: provider calls = %d, want 1", got)
	}
	if _, ok := lineage.drifts[lineageKey("NewTable", `["n1"]`, now)]; ok {
		t.Fatal("expected NewTable miss to be skipped while inside cooldown")
	}

	// 4. After cooldown expires, miss refresh runs again and picks up NewTable.
	now = t0.Add(6 * time.Second)
	if err := det.handleDataChange(ctx, DataChangeRecord{
		CommitTimestamp:     now,
		RecordSequence:      "0004",
		ServerTransactionID: "tx-new-after",
		TableName:           "NewTable",
		ModType:             "INSERT",
		Mods:                []Mod{{Keys: json.RawMessage(`{"Id":"n2"}`)}},
	}); err != nil {
		t.Fatalf("handleDataChange NewTable after cooldown: %v", err)
	}
	if got := provider.calls.Load(); got != 2 {
		t.Fatalf("provider calls after cooldown = %d, want 2", got)
	}
	if _, ok := lineage.drifts[lineageKey("NewTable", `["n2"]`, now)]; !ok {
		t.Fatalf("expected drift event for NewTable after cooldown, got %+v", lineage.drifts)
	}

	// 5. Explicit RefreshCatalog picks up a newly attached table without restarting Detector.
	provider.Set(map[string][]PKColumn{
		"Entities":   strPK("EntityId"),
		"app.Assets": strPK("AssetId"),
		"NewTable":   strPK("Id"),
		"LateTable":  strPK("Key"),
	})
	if err := det.RefreshCatalog(ctx); err != nil {
		t.Fatalf("RefreshCatalog: %v", err)
	}
	if got := provider.calls.Load(); got != 3 {
		t.Fatalf("provider calls after RefreshCatalog = %d, want 3", got)
	}
	if err := det.handleDataChange(ctx, DataChangeRecord{
		CommitTimestamp:     now.Add(time.Second),
		RecordSequence:      "0005",
		ServerTransactionID: "tx-late",
		TableName:           "LateTable",
		ModType:             "INSERT",
		Mods:                []Mod{{Keys: json.RawMessage(`{"Key":"k1"}`)}},
	}); err != nil {
		t.Fatalf("handleDataChange LateTable: %v", err)
	}
	if _, ok := lineage.drifts[lineageKey("LateTable", `["k1"]`, now.Add(time.Second))]; !ok {
		t.Fatalf("expected drift event for LateTable after RefreshCatalog, got %+v", lineage.drifts)
	}

	// 6. Periodic refresh during Run picks up a table on ticker without restart.
	refreshed := make(chan struct{}, 4)
	periodicProvider := &memCatalogProvider{
		pks: map[string][]PKColumn{"Entities": strPK("EntityId"), "PeriodicTable": strPK("Id")},
		onReq: func() {
			select {
			case refreshed <- struct{}{}:
			default:
			}
		},
	}
	runCtx, cancel := context.WithTimeout(ctx, 2*time.Second)
	defer cancel()
	blk := &blockingStreamReader{started: make(chan struct{}, 1)}
	periodicDet, err := NewDetector(
		newMemPartitionStore(), blk, newMemLineage(), &memArchiver{},
		map[string][]PKColumn{"Entities": strPK("EntityId")},
		DetectorConfig{
			CatalogProvider:        periodicProvider,
			CatalogRefreshInterval: 15 * time.Millisecond,
			CatalogMissCooldown:    time.Hour,
		},
	)
	if err != nil {
		t.Fatalf("NewDetector periodic: %v", err)
	}
	done := make(chan error, 1)
	go func() { done <- periodicDet.Run(runCtx) }()

	<-blk.started
	select {
	case <-refreshed:
	case <-runCtx.Done():
		t.Fatal("timed out waiting for periodic catalog refresh")
	}
	cancel()
	<-done

	if pks, ok := periodicDet.lookupBusinessPKs("PeriodicTable"); !ok || len(pks) != 1 || pks[0].Name != "Id" || pks[0].BaseType != "STRING" {
		t.Fatalf("PeriodicTable not populated by periodic refresh: pks=%v ok=%v", pks, ok)
	}
}
