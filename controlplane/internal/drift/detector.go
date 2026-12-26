package drift

import (
	"context"
	"errors"
	"fmt"
	"log"
	"sync"
	"time"

	"github.com/KiarashAhmadi/spanner-swarm-retcon/controlplane/internal/store"
)

const (
	// DefaultStreamName is the Spanner change stream created by 0001_retcon_core.sql.
	DefaultStreamName = store.DefaultChangeStream

	// DefaultHeartbeatMillis is the change stream heartbeat interval.
	DefaultHeartbeatMillis int64 = 5000

	// DefaultCatalogRefreshInterval is the default interval for periodic catalog refreshes.
	DefaultCatalogRefreshInterval = 60 * time.Second

	// DefaultCatalogMissCooldown is the minimum interval between cache-miss catalog refreshes.
	DefaultCatalogMissCooldown = 5 * time.Second
)

// CatalogProvider loads the current mapping of canonical business table names
// to primary-key columns in ordinal order.
type CatalogProvider interface {
	LoadBusinessPKs(ctx context.Context) (map[string][]PKColumn, error)
}

// Partition mirrors one row in StreamPartitions.
type Partition struct {
	StreamName     string
	PartitionToken string // "" represents root partition (SQL NULL)
	ParentTokens   []string
	StartTs        time.Time
	Watermark      time.Time
	State          string
}

// DriftEvent mirrors one row in DriftEvents.
type DriftEvent struct {
	TableName           string
	RowKey              string
	CommitTs            time.Time
	ModType             string
	ServerTransactionID string
}

// ChangeRecord is one logical record emitted by READ_<ChangeStream>.
type ChangeRecord struct {
	DataChangeRecords      []DataChangeRecord
	HeartbeatRecords       []HeartbeatRecord
	ChildPartitionsRecords []ChildPartitionsRecord
}

// PartitionStore persists StreamPartitions checkpoints.
type PartitionStore interface {
	LoadActivePartitions(ctx context.Context, streamName string) ([]Partition, error)
	HasAnyPartition(ctx context.Context, streamName string) (bool, error)
	EnsurePartition(ctx context.Context, p Partition) (created bool, err error)
	UpdatePartition(ctx context.Context, streamName, token, state string, watermark time.Time) error
}

// StreamReader streams change records for a single partition.
type StreamReader interface {
	ReadPartition(
		ctx context.Context,
		streamName string,
		partitionToken string,
		startTs time.Time,
		endTs time.Time,
		heartbeatMillis int64,
		onRecord func(ChangeRecord) error,
	) error
}

// LineageChecker checks RowWrites and records DriftEvents.
type LineageChecker interface {
	HasRowWrite(ctx context.Context, tableName, rowKey string, commitTs time.Time) (bool, error)
	RecordDriftEvent(ctx context.Context, ev DriftEvent) error
}

// DetectorConfig controls Detector behavior.
type DetectorConfig struct {
	StreamName             string
	StartTimestamp         time.Time
	EndTimestamp           time.Time // zero means continuous streaming (end_timestamp => NULL)
	HeartbeatMillis        int64
	ReconnectBackoff       time.Duration
	Logger                 *log.Logger
	CatalogProvider        CatalogProvider
	CatalogRefreshInterval time.Duration
	CatalogMissCooldown    time.Duration
}

func (c DetectorConfig) withDefaults() DetectorConfig {
	if c.StreamName == "" {
		c.StreamName = DefaultStreamName
	}
	if c.StartTimestamp.IsZero() {
		c.StartTimestamp = time.Now().UTC()
	}
	if c.HeartbeatMillis <= 0 {
		c.HeartbeatMillis = DefaultHeartbeatMillis
	}
	if c.ReconnectBackoff <= 0 {
		c.ReconnectBackoff = time.Second
	}
	if c.Logger == nil {
		c.Logger = log.Default()
	}
	if c.CatalogRefreshInterval <= 0 {
		c.CatalogRefreshInterval = DefaultCatalogRefreshInterval
	}
	if c.CatalogMissCooldown <= 0 {
		c.CatalogMissCooldown = DefaultCatalogMissCooldown
	}
	return c
}

// Detector consumes a Spanner Change Stream, checkpoints partition progress in
// StreamPartitions, reconciles business-table mutations against RowWrites to
// emit DriftEvents (M4.1), and optionally archives all change records to
// BigQuery (M4.2).
type Detector struct {
	partitions      PartitionStore
	reader          StreamReader
	lineage         LineageChecker
	archiver        Archiver
	catalogMu       sync.RWMutex
	businessPKs     map[string][]PKColumn // tableName -> primary key columns in ordinal order
	refreshMu       sync.Mutex            // serializes catalog refreshes and guards lastMissRefresh
	lastMissRefresh time.Time
	cfg             DetectorConfig
	now             func() time.Time
	mu              sync.Mutex
	driftDetected   int64
	archivedCount   int64
}

// NewDetector creates a Detector.
func NewDetector(
	partitions PartitionStore,
	reader StreamReader,
	lineage LineageChecker,
	archiver Archiver,
	businessPKs map[string][]PKColumn,
	cfg DetectorConfig,
) (*Detector, error) {
	if partitions == nil {
		return nil, fmt.Errorf("partition store is required")
	}
	if reader == nil {
		return nil, fmt.Errorf("stream reader is required")
	}
	if lineage == nil {
		return nil, fmt.Errorf("lineage checker is required")
	}
	if archiver == nil {
		archiver = NoopArchiver{}
	}
	return &Detector{
		partitions:  partitions,
		reader:      reader,
		lineage:     lineage,
		archiver:    archiver,
		businessPKs: copyBusinessPKs(businessPKs),
		cfg:         cfg.withDefaults(),
		now:         time.Now,
	}, nil
}

func copyBusinessPKs(src map[string][]PKColumn) map[string][]PKColumn {
	dst := make(map[string][]PKColumn, len(src))
	for k, v := range src {
		dst[k] = append([]PKColumn(nil), v...)
	}
	return dst
}

// RefreshCatalog reloads the tracked business-table PK mapping from
// DetectorConfig.CatalogProvider and atomically swaps the in-memory cache.
// When no CatalogProvider is configured, RefreshCatalog is a no-op returning nil.
func (d *Detector) RefreshCatalog(ctx context.Context) error {
	if d.cfg.CatalogProvider == nil {
		return nil
	}
	d.refreshMu.Lock()
	defer d.refreshMu.Unlock()
	return d.refreshCatalogLocked(ctx)
}

func (d *Detector) refreshCatalogLocked(ctx context.Context) error {
	fresh, err := d.cfg.CatalogProvider.LoadBusinessPKs(ctx)
	if err != nil {
		return err
	}
	pksCopy := copyBusinessPKs(fresh)
	d.catalogMu.Lock()
	d.businessPKs = pksCopy
	d.catalogMu.Unlock()
	return nil
}

func (d *Detector) lookupBusinessPKs(tableName string) ([]PKColumn, bool) {
	d.catalogMu.RLock()
	pkCols, ok := d.businessPKs[tableName]
	d.catalogMu.RUnlock()
	return pkCols, ok
}

func (d *Detector) refreshOnMiss(ctx context.Context, tableName string) ([]PKColumn, bool) {
	if d.cfg.CatalogProvider == nil || store.IsRetconTable(tableName) {
		return nil, false
	}
	d.refreshMu.Lock()
	defer d.refreshMu.Unlock()

	if pkCols, ok := d.lookupBusinessPKs(tableName); ok {
		return pkCols, true
	}
	now := d.now()
	if !d.lastMissRefresh.IsZero() && now.Sub(d.lastMissRefresh) < d.cfg.CatalogMissCooldown {
		return nil, false
	}
	d.lastMissRefresh = now
	if err := d.refreshCatalogLocked(ctx); err != nil {
		d.cfg.Logger.Printf("drift detector: catalog refresh on unknown table %q failed: %v", tableName, err)
		return nil, false
	}
	return d.lookupBusinessPKs(tableName)
}

// Stats returns counts of drift events recorded and rows archived during this
// Detector's lifetime.
func (d *Detector) Stats() (driftEvents, archivedRows int64) {
	d.mu.Lock()
	defer d.mu.Unlock()
	return d.driftDetected, d.archivedCount
}

// Run starts (or resumes) all non-FINISHED partitions for the configured change
// stream and processes records until ctx is canceled (continuous mode) or all
// active partitions reach EndTimestamp (bounded mode).
func (d *Detector) Run(ctx context.Context) error {
	runCtx, cancel := context.WithCancel(ctx)
	defer cancel()

	active, err := d.partitions.LoadActivePartitions(runCtx, d.cfg.StreamName)
	if err != nil {
		return fmt.Errorf("load active partitions: %w", err)
	}
	if len(active) == 0 {
		hasAny, err := d.partitions.HasAnyPartition(runCtx, d.cfg.StreamName)
		if err != nil {
			return fmt.Errorf("check existing partitions: %w", err)
		}
		if !hasAny {
			root := Partition{
				StreamName:     d.cfg.StreamName,
				PartitionToken: RootPartitionToken,
				StartTs:        d.cfg.StartTimestamp.UTC(),
				Watermark:      d.cfg.StartTimestamp.UTC(),
				State:          PartitionStateCreated,
			}
			if _, err := d.partitions.EnsurePartition(runCtx, root); err != nil {
				return fmt.Errorf("ensure root partition: %w", err)
			}
			active = []Partition{root}
		}
	}

	var (
		wg        sync.WaitGroup
		startedMu sync.Mutex
		started   = make(map[string]bool)
		errMu     sync.Mutex
		firstErr  error
	)
	recordErr := func(e error) {
		if e == nil || errors.Is(e, context.Canceled) {
			return
		}
		errMu.Lock()
		if firstErr == nil {
			firstErr = e
			cancel()
		}
		errMu.Unlock()
	}

	var spawn func(p Partition)
	spawn = func(p Partition) {
		startedMu.Lock()
		if started[p.PartitionToken] {
			startedMu.Unlock()
			return
		}
		started[p.PartitionToken] = true
		startedMu.Unlock()

		wg.Add(1)
		go func(part Partition) {
			defer wg.Done()
			if err := d.runPartition(runCtx, part, spawn); err != nil {
				recordErr(err)
			}
		}(p)
	}

	var (
		cancelTicker context.CancelFunc
		tickerDone   chan struct{}
	)
	if d.cfg.CatalogProvider != nil && d.cfg.CatalogRefreshInterval > 0 {
		var tickerCtx context.Context
		tickerCtx, cancelTicker = context.WithCancel(runCtx)
		defer cancelTicker()
		tickerDone = make(chan struct{})
		go func() {
			defer close(tickerDone)
			ticker := time.NewTicker(d.cfg.CatalogRefreshInterval)
			defer ticker.Stop()
			for {
				select {
				case <-tickerCtx.Done():
					return
				case <-ticker.C:
					if err := d.RefreshCatalog(tickerCtx); err != nil && !errors.Is(err, context.Canceled) {
						d.cfg.Logger.Printf("drift detector: periodic catalog refresh failed: %v", err)
					}
				}
			}
		}()
	}

	for _, p := range active {
		spawn(p)
	}
	wg.Wait()
	if cancelTicker != nil {
		cancelTicker()
		<-tickerDone
	}

	if firstErr != nil {
		return firstErr
	}
	return ctx.Err()
}

func (d *Detector) runPartition(ctx context.Context, p Partition, spawn func(Partition)) error {
	startTs := p.Watermark
	if startTs.IsZero() || startTs.Before(p.StartTs) {
		startTs = p.StartTs
	}
	if !d.cfg.EndTimestamp.IsZero() && startTs.After(d.cfg.EndTimestamp) {
		return nil
	}

	watermark := startTs
	if err := d.partitions.UpdatePartition(ctx, p.StreamName, p.PartitionToken, PartitionStateRunning, watermark); err != nil {
		return fmt.Errorf("mark partition %q running: %w", p.PartitionToken, err)
	}

	emittedChildren := false
	for {
		err := d.reader.ReadPartition(
			ctx,
			p.StreamName,
			p.PartitionToken,
			watermark,
			d.cfg.EndTimestamp,
			d.cfg.HeartbeatMillis,
			func(cr ChangeRecord) error {
				for _, dcr := range cr.DataChangeRecords {
					if err := d.handleDataChange(ctx, dcr); err != nil {
						return err
					}
					if dcr.CommitTimestamp.After(watermark) {
						watermark = dcr.CommitTimestamp
						if err := d.partitions.UpdatePartition(ctx, p.StreamName, p.PartitionToken, PartitionStateRunning, watermark); err != nil {
							return fmt.Errorf("checkpoint data watermark for %q: %w", p.PartitionToken, err)
						}
					}
				}
				for _, cpr := range cr.ChildPartitionsRecords {
					emittedChildren = true
					for _, cp := range cpr.ChildPartitions {
						child := Partition{
							StreamName:     p.StreamName,
							PartitionToken: cp.Token,
							ParentTokens:   append([]string(nil), cp.ParentPartitionTokens...),
							StartTs:        cpr.StartTimestamp.UTC(),
							Watermark:      cpr.StartTimestamp.UTC(),
							State:          PartitionStateCreated,
						}
						if _, err := d.partitions.EnsurePartition(ctx, child); err != nil {
							return fmt.Errorf("checkpoint child partition %q: %w", cp.Token, err)
						}
						spawn(child)
					}
					if cpr.StartTimestamp.After(watermark) {
						watermark = cpr.StartTimestamp
						if err := d.partitions.UpdatePartition(ctx, p.StreamName, p.PartitionToken, PartitionStateRunning, watermark); err != nil {
							return fmt.Errorf("checkpoint child watermark for %q: %w", p.PartitionToken, err)
						}
					}
				}
				for _, hb := range cr.HeartbeatRecords {
					if hb.Timestamp.After(watermark) {
						watermark = hb.Timestamp
						if err := d.partitions.UpdatePartition(ctx, p.StreamName, p.PartitionToken, PartitionStateRunning, watermark); err != nil {
							return fmt.Errorf("checkpoint heartbeat watermark for %q: %w", p.PartitionToken, err)
						}
					}
				}
				return nil
			},
		)
		if err == nil {
			break
		}
		if ctx.Err() != nil || !d.cfg.EndTimestamp.IsZero() {
			return fmt.Errorf("read partition %q: %w", p.PartitionToken, err)
		}
		d.cfg.Logger.Printf("drift detector: partition %q stream error, reconnecting from %s: %v", p.PartitionToken, watermark.Format(time.RFC3339Nano), err)
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(d.cfg.ReconnectBackoff):
		}
	}

	// Determine terminal state on clean stream end:
	// - In continuous mode (EndTimestamp is zero), clean end always means the
	//   partition finished (e.g. split/merged).
	// - In bounded mode (EndTimestamp is set), the partition is FINISHED only if
	//   it emitted child partitions; otherwise it paused at EndTimestamp and
	//   stays RUNNING with watermark advanced so a subsequent run resumes cleanly.
	if d.cfg.EndTimestamp.IsZero() || emittedChildren {
		if err := d.partitions.UpdatePartition(ctx, p.StreamName, p.PartitionToken, PartitionStateFinished, watermark); err != nil {
			return fmt.Errorf("mark partition %q finished: %w", p.PartitionToken, err)
		}
	} else {
		nextWatermark := watermark
		if d.cfg.EndTimestamp.After(nextWatermark) {
			nextWatermark = d.cfg.EndTimestamp.UTC()
		}
		if err := d.partitions.UpdatePartition(ctx, p.StreamName, p.PartitionToken, PartitionStateRunning, nextWatermark); err != nil {
			return fmt.Errorf("advance bounded watermark for %q: %w", p.PartitionToken, err)
		}
	}
	return nil
}

func (d *Detector) handleDataChange(ctx context.Context, dcr DataChangeRecord) error {
	pkCols, isBusiness := d.lookupBusinessPKs(dcr.TableName)
	if !isBusiness {
		pkCols, isBusiness = d.refreshOnMiss(ctx, dcr.TableName)
	}

	archiveRows, err := FormatArchiveRows(dcr, pkCols, d.now().UTC())
	if err != nil {
		return fmt.Errorf("format archive rows for %s: %w", dcr.TableName, err)
	}
	if len(archiveRows) > 0 {
		if err := d.archiver.Archive(ctx, archiveRows); err != nil {
			return fmt.Errorf("archive %d rows for %s: %w", len(archiveRows), dcr.TableName, err)
		}
		d.mu.Lock()
		d.archivedCount += int64(len(archiveRows))
		d.mu.Unlock()
	}

	if !isBusiness {
		return nil
	}

	switch dcr.ModType {
	case "INSERT", "UPDATE", "DELETE":
	default:
		return nil
	}

	for _, mod := range dcr.Mods {
		rowKey, err := ReconstructRowKey(pkCols, mod.Keys)
		if err != nil {
			return fmt.Errorf("reconstruct row key for %s: %w", dcr.TableName, err)
		}
		tracked, err := d.lineage.HasRowWrite(ctx, dcr.TableName, rowKey, dcr.CommitTimestamp)
		if err != nil {
			return fmt.Errorf("check RowWrites (%s, %s, %s): %w", dcr.TableName, rowKey, dcr.CommitTimestamp, err)
		}
		if !tracked {
			ev := DriftEvent{
				TableName:           dcr.TableName,
				RowKey:              rowKey,
				CommitTs:            dcr.CommitTimestamp.UTC(),
				ModType:             dcr.ModType,
				ServerTransactionID: dcr.ServerTransactionID,
			}
			if err := d.lineage.RecordDriftEvent(ctx, ev); err != nil {
				return fmt.Errorf("record drift event (%s, %s): %w", dcr.TableName, rowKey, err)
			}
			d.mu.Lock()
			d.driftDetected++
			d.mu.Unlock()
		}
	}
	return nil
}
