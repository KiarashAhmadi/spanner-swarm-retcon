package drift

import (
	"context"
	"encoding/json"
	"fmt"
	"regexp"
	"time"

	"cloud.google.com/go/spanner"
	"google.golang.org/api/iterator"
	"google.golang.org/grpc/codes"

	"github.com/KiarashAhmadi/spanner-swarm-retcon/controlplane/internal/store"
)

var validStreamNameRe = regexp.MustCompile(`^[A-Za-z_][A-Za-z0-9_]*$`)

// BusinessPKsFromCatalog converts a store.LoadCatalog result into the
// tableName -> PK-columns map consumed by Detector.
func BusinessPKsFromCatalog(catalog map[string]store.Table) map[string][]PKColumn {
	out := make(map[string][]PKColumn, len(catalog))
	for name, tbl := range catalog {
		cols := make([]PKColumn, len(tbl.PrimaryKey))
		for i, pk := range tbl.PrimaryKey {
			cols[i] = PKColumn{Name: pk.Name, BaseType: pk.BaseType}
		}
		out[name] = cols
	}
	return out
}

type spannerCatalogProvider struct {
	client *spanner.Client
}

// NewSpannerCatalogProvider returns a CatalogProvider backed by store.LoadCatalog.
func NewSpannerCatalogProvider(client *spanner.Client) CatalogProvider {
	return &spannerCatalogProvider{client: client}
}

func (p *spannerCatalogProvider) LoadBusinessPKs(ctx context.Context) (map[string][]PKColumn, error) {
	if p == nil || p.client == nil {
		return nil, fmt.Errorf("spanner client is required")
	}
	catalog, err := store.LoadCatalog(ctx, p.client)
	if err != nil {
		return nil, err
	}
	return BusinessPKsFromCatalog(catalog), nil
}

// SpannerStore implements PartitionStore, StreamReader, LineageChecker,
// RuleProvider, QuarantineChecker, and AlertRecorder backed by Cloud Spanner.
type SpannerStore struct {
	client *spanner.Client
}

// NewSpannerStore constructs a SpannerStore.
func NewSpannerStore(client *spanner.Client) (*SpannerStore, error) {
	if client == nil {
		return nil, fmt.Errorf("spanner client is required")
	}
	return &SpannerStore{client: client}, nil
}

// LoadActivePartitions returns all StreamPartitions rows for streamName that
// are not in FINISHED state.
func (s *SpannerStore) LoadActivePartitions(ctx context.Context, streamName string) ([]Partition, error) {
	stmt := spanner.Statement{
		SQL: `SELECT StreamName, PartitionToken, ParentTokens, StartTs, Watermark, State
		      FROM retcon.StreamPartitions
		      WHERE StreamName = @stream AND State != @finished
		      ORDER BY StartTs ASC`,
		Params: map[string]any{
			"stream":   streamName,
			"finished": PartitionStateFinished,
		},
	}
	iter := s.client.Single().WithTimestampBound(spanner.StrongRead()).Query(ctx, stmt)
	defer iter.Stop()

	var out []Partition
	for {
		row, err := iter.Next()
		if err == iterator.Done {
			return out, nil
		}
		if err != nil {
			return nil, fmt.Errorf("query active StreamPartitions: %w", err)
		}
		var (
			p            Partition
			parentTokens []spanner.NullString
		)
		if err := row.Columns(&p.StreamName, &p.PartitionToken, &parentTokens, &p.StartTs, &p.Watermark, &p.State); err != nil {
			return nil, fmt.Errorf("scan StreamPartitions row: %w", err)
		}
		for _, pt := range parentTokens {
			if pt.Valid {
				p.ParentTokens = append(p.ParentTokens, pt.StringVal)
			}
		}
		out = append(out, p)
	}
}

// HasAnyPartition reports whether StreamPartitions already has at least one row
// for streamName.
func (s *SpannerStore) HasAnyPartition(ctx context.Context, streamName string) (bool, error) {
	stmt := spanner.Statement{
		SQL:    "SELECT 1 FROM retcon.StreamPartitions WHERE StreamName = @stream LIMIT 1",
		Params: map[string]any{"stream": streamName},
	}
	iter := s.client.Single().WithTimestampBound(spanner.StrongRead()).Query(ctx, stmt)
	defer iter.Stop()
	_, err := iter.Next()
	if err == iterator.Done {
		return false, nil
	}
	if err != nil {
		return false, fmt.Errorf("check StreamPartitions existence: %w", err)
	}
	return true, nil
}

// EnsurePartition inserts p into StreamPartitions if and only if no row for
// (StreamName, PartitionToken) already exists, preserving existing state and
// watermarks across partition merges and restarts.
func (s *SpannerStore) EnsurePartition(ctx context.Context, p Partition) (bool, error) {
	created := false
	_, err := s.client.ReadWriteTransaction(ctx, func(ctx context.Context, txn *spanner.ReadWriteTransaction) error {
		created = false
		_, err := txn.ReadRow(
			ctx,
			store.TableStreamPartitions,
			spanner.Key{p.StreamName, p.PartitionToken},
			[]string{"State"},
		)
		if err == nil {
			return nil
		}
		if spanner.ErrCode(err) != codes.NotFound {
			return fmt.Errorf("read StreamPartitions(%s, %s): %w", p.StreamName, p.PartitionToken, err)
		}

		parents := p.ParentTokens
		if parents == nil {
			parents = []string{}
		}
		watermark := p.Watermark
		if watermark.IsZero() {
			watermark = p.StartTs
		}
		state := p.State
		if state == "" {
			state = PartitionStateCreated
		}

		mut := spanner.Insert(
			store.TableStreamPartitions,
			[]string{"StreamName", "PartitionToken", "ParentTokens", "StartTs", "Watermark", "State"},
			[]any{p.StreamName, p.PartitionToken, parents, p.StartTs.UTC(), watermark.UTC(), state},
		)
		if err := txn.BufferWrite([]*spanner.Mutation{mut}); err != nil {
			return err
		}
		created = true
		return nil
	})
	return created, err
}

// UpdatePartition monotonically advances Watermark and updates State in
// StreamPartitions without downgrading a FINISHED partition.
func (s *SpannerStore) UpdatePartition(ctx context.Context, streamName, token, state string, watermark time.Time) error {
	_, err := s.client.ReadWriteTransaction(ctx, func(ctx context.Context, txn *spanner.ReadWriteTransaction) error {
		row, err := txn.ReadRow(
			ctx,
			store.TableStreamPartitions,
			spanner.Key{streamName, token},
			[]string{"State", "Watermark"},
		)
		if err != nil {
			return fmt.Errorf("read StreamPartitions(%s, %s): %w", streamName, token, err)
		}
		var (
			existingState     string
			existingWatermark time.Time
		)
		if err := row.Columns(&existingState, &existingWatermark); err != nil {
			return fmt.Errorf("scan StreamPartitions(%s, %s): %w", streamName, token, err)
		}

		nextState := state
		if existingState == PartitionStateFinished {
			nextState = PartitionStateFinished
		}
		nextWatermark := watermark.UTC()
		if existingWatermark.After(nextWatermark) {
			nextWatermark = existingWatermark.UTC()
		}
		if nextState == existingState && nextWatermark.Equal(existingWatermark.UTC()) {
			return nil
		}

		mut := spanner.Update(
			store.TableStreamPartitions,
			[]string{"StreamName", "PartitionToken", "State", "Watermark"},
			[]any{streamName, token, nextState, nextWatermark},
		)
		return txn.BufferWrite([]*spanner.Mutation{mut})
	})
	return err
}

// Spanner TVF wire structs for READ_<ChangeStream>.
type spannerChangeRecord struct {
	DataChangeRecords      []*spannerDataChangeRecord      `spanner:"data_change_record"`
	HeartbeatRecords       []*spannerHeartbeatRecord       `spanner:"heartbeat_record"`
	ChildPartitionsRecords []*spannerChildPartitionsRecord `spanner:"child_partitions_record"`
}

type spannerDataChangeRecord struct {
	CommitTimestamp                      time.Time            `spanner:"commit_timestamp"`
	RecordSequence                       string               `spanner:"record_sequence"`
	ServerTransactionID                  string               `spanner:"server_transaction_id"`
	IsLastRecordInTransactionInPartition bool                 `spanner:"is_last_record_in_transaction_in_partition"`
	TableName                            string               `spanner:"table_name"`
	ColumnTypes                          []*spannerColumnType `spanner:"column_types"`
	Mods                                 []*spannerMod        `spanner:"mods"`
	ModType                              string               `spanner:"mod_type"`
	ValueCaptureType                     string               `spanner:"value_capture_type"`
	NumberOfRecordsInTransaction         int64                `spanner:"number_of_records_in_transaction"`
	NumberOfPartitionsInTransaction      int64                `spanner:"number_of_partitions_in_transaction"`
	TransactionTag                       string               `spanner:"transaction_tag"`
	IsSystemTransaction                  bool                 `spanner:"is_system_transaction"`
}

type spannerColumnType struct {
	Name            string           `spanner:"name"`
	Type            spanner.NullJSON `spanner:"type"`
	IsPrimaryKey    bool             `spanner:"is_primary_key"`
	OrdinalPosition int64            `spanner:"ordinal_position"`
}

type spannerMod struct {
	Keys      spanner.NullJSON `spanner:"keys"`
	NewValues spanner.NullJSON `spanner:"new_values"`
	OldValues spanner.NullJSON `spanner:"old_values"`
}

type spannerHeartbeatRecord struct {
	Timestamp time.Time `spanner:"timestamp"`
}

type spannerChildPartitionsRecord struct {
	StartTimestamp  time.Time                `spanner:"start_timestamp"`
	RecordSequence  string                   `spanner:"record_sequence"`
	ChildPartitions []*spannerChildPartition `spanner:"child_partitions"`
}

type spannerChildPartition struct {
	Token                 string               `spanner:"token"`
	ParentPartitionTokens []spanner.NullString `spanner:"parent_partition_tokens"`
}

// ReadPartition streams records from READ_<streamName>(...).
func (s *SpannerStore) ReadPartition(
	ctx context.Context,
	streamName string,
	partitionToken string,
	startTs time.Time,
	endTs time.Time,
	heartbeatMillis int64,
	onRecord func(ChangeRecord) error,
) error {
	if !validStreamNameRe.MatchString(streamName) {
		return fmt.Errorf("invalid change stream name %q", streamName)
	}
	var tokenParam spanner.NullString
	if partitionToken != RootPartitionToken {
		tokenParam = spanner.NullString{StringVal: partitionToken, Valid: true}
	}
	var endParam spanner.NullTime
	if !endTs.IsZero() {
		endParam = spanner.NullTime{Time: endTs.UTC(), Valid: true}
	}

	stmt := spanner.Statement{
		SQL: fmt.Sprintf(`SELECT ChangeRecord FROM READ_%s(
			start_timestamp => @start_ts,
			end_timestamp => @end_ts,
			partition_token => @partition_token,
			heartbeat_milliseconds => @heartbeat_ms
		)`, streamName),
		Params: map[string]any{
			"start_ts":        startTs.UTC(),
			"end_ts":          endParam,
			"partition_token": tokenParam,
			"heartbeat_ms":    heartbeatMillis,
		},
	}

	iter := s.client.Single().Query(ctx, stmt)
	defer iter.Stop()

	for {
		row, err := iter.Next()
		if err == iterator.Done {
			return nil
		}
		if err != nil {
			return fmt.Errorf("read change stream %s (token=%q): %w", streamName, partitionToken, err)
		}

		var rawRecords []*spannerChangeRecord
		if err := row.Column(0, &rawRecords); err != nil {
			return fmt.Errorf("decode ChangeRecord column: %w", err)
		}
		for _, raw := range rawRecords {
			if raw == nil {
				continue
			}
			cr, err := convertChangeRecord(raw)
			if err != nil {
				return err
			}
			if err := onRecord(cr); err != nil {
				return err
			}
		}
	}
}

func convertChangeRecord(raw *spannerChangeRecord) (ChangeRecord, error) {
	var out ChangeRecord
	for _, d := range raw.DataChangeRecords {
		if d == nil {
			continue
		}
		dcr := DataChangeRecord{
			CommitTimestamp:                      d.CommitTimestamp.UTC(),
			RecordSequence:                       d.RecordSequence,
			ServerTransactionID:                  d.ServerTransactionID,
			IsLastRecordInTransactionInPartition: d.IsLastRecordInTransactionInPartition,
			TableName:                            d.TableName,
			ModType:                              d.ModType,
			ValueCaptureType:                     d.ValueCaptureType,
			NumberOfRecordsInTransaction:         d.NumberOfRecordsInTransaction,
			NumberOfPartitionsInTransaction:      d.NumberOfPartitionsInTransaction,
			TransactionTag:                       d.TransactionTag,
			IsSystemTransaction:                  d.IsSystemTransaction,
		}
		for _, c := range d.ColumnTypes {
			if c == nil {
				continue
			}
			rawType, err := spannerNullJSONToRaw(c.Type)
			if err != nil {
				return ChangeRecord{}, fmt.Errorf("encode column type %s: %w", c.Name, err)
			}
			dcr.ColumnTypes = append(dcr.ColumnTypes, ColumnType{
				Name:            c.Name,
				Type:            rawType,
				IsPrimaryKey:    c.IsPrimaryKey,
				OrdinalPosition: c.OrdinalPosition,
			})
		}
		for _, m := range d.Mods {
			if m == nil {
				continue
			}
			keys, err := spannerNullJSONToRaw(m.Keys)
			if err != nil {
				return ChangeRecord{}, fmt.Errorf("encode mod keys: %w", err)
			}
			newVals, err := spannerNullJSONToRaw(m.NewValues)
			if err != nil {
				return ChangeRecord{}, fmt.Errorf("encode mod new_values: %w", err)
			}
			oldVals, err := spannerNullJSONToRaw(m.OldValues)
			if err != nil {
				return ChangeRecord{}, fmt.Errorf("encode mod old_values: %w", err)
			}
			dcr.Mods = append(dcr.Mods, Mod{
				Keys:      keys,
				NewValues: newVals,
				OldValues: oldVals,
			})
		}
		out.DataChangeRecords = append(out.DataChangeRecords, dcr)
	}
	for _, h := range raw.HeartbeatRecords {
		if h == nil {
			continue
		}
		out.HeartbeatRecords = append(out.HeartbeatRecords, HeartbeatRecord{
			Timestamp: h.Timestamp.UTC(),
		})
	}
	for _, cpr := range raw.ChildPartitionsRecords {
		if cpr == nil {
			continue
		}
		rec := ChildPartitionsRecord{
			StartTimestamp: cpr.StartTimestamp.UTC(),
			RecordSequence: cpr.RecordSequence,
		}
		for _, cp := range cpr.ChildPartitions {
			if cp == nil {
				continue
			}
			var parents []string
			for _, pt := range cp.ParentPartitionTokens {
				if pt.Valid {
					parents = append(parents, pt.StringVal)
				}
			}
			rec.ChildPartitions = append(rec.ChildPartitions, ChildPartition{
				Token:                 cp.Token,
				ParentPartitionTokens: parents,
			})
		}
		out.ChildPartitionsRecords = append(out.ChildPartitionsRecords, rec)
	}
	return out, nil
}

func spannerNullJSONToRaw(v spanner.NullJSON) (json.RawMessage, error) {
	if !v.Valid || v.Value == nil {
		return nil, nil
	}
	b, err := json.Marshal(v.Value)
	if err != nil {
		return nil, err
	}
	return json.RawMessage(b), nil
}

// HasRowWrite checks RowWrites using RowWritesByRow for a matching
// (TableName, RowKey, CommitTs) entry.
func (s *SpannerStore) HasRowWrite(ctx context.Context, tableName, rowKey string, commitTs time.Time) (bool, error) {
	stmt := spanner.Statement{
		SQL: `SELECT 1
		      FROM retcon.RowWrites@{FORCE_INDEX=` + "`retcon.RowWritesByRow`" + `}
		      WHERE TableName = @table_name
		        AND RowKey = @row_key
		        AND CommitTs = @commit_ts
		      LIMIT 1`,
		Params: map[string]any{
			"table_name": tableName,
			"row_key":    rowKey,
			"commit_ts":  commitTs.UTC(),
		},
	}
	iter := s.client.Single().WithTimestampBound(spanner.StrongRead()).Query(ctx, stmt)
	defer iter.Stop()
	_, err := iter.Next()
	if err == iterator.Done {
		return false, nil
	}
	if err != nil {
		return false, fmt.Errorf("lookup RowWrites(%s, %s, %s): %w", tableName, rowKey, commitTs, err)
	}
	return true, nil
}

// RecordDriftEvent idempotently inserts/updates a DriftEvents row, including
// TransactionTag when present.
func (s *SpannerStore) RecordDriftEvent(ctx context.Context, ev DriftEvent) error {
	txTag := spanner.NullString{StringVal: ev.TransactionTag, Valid: ev.TransactionTag != ""}
	mut := spanner.InsertOrUpdate(
		store.TableDriftEvents,
		[]string{"TableName", "RowKey", "CommitTs", "ModType", "ServerTransactionId", "TransactionTag", "DetectedAt"},
		[]any{
			ev.TableName,
			ev.RowKey,
			ev.CommitTs.UTC(),
			ev.ModType,
			ev.ServerTransactionID,
			txTag,
			spanner.CommitTimestamp,
		},
	)
	_, err := s.client.Apply(ctx, []*spanner.Mutation{mut})
	return err
}

// LoadDriftRules loads all classification rules from retcon.DriftRules.
func (s *SpannerStore) LoadDriftRules(ctx context.Context) ([]DriftRule, error) {
	stmt := spanner.Statement{
		SQL: `SELECT TableName, TransactionTag, Disposition
		      FROM retcon.DriftRules
		      ORDER BY TableName ASC, TransactionTag ASC`,
	}
	iter := s.client.Single().WithTimestampBound(spanner.StrongRead()).Query(ctx, stmt)
	defer iter.Stop()

	var rules []DriftRule
	for {
		row, err := iter.Next()
		if err == iterator.Done {
			return rules, nil
		}
		if err != nil {
			return nil, fmt.Errorf("query retcon.DriftRules: %w", err)
		}
		var r DriftRule
		if err := row.Columns(&r.TableName, &r.TransactionTag, &r.Disposition); err != nil {
			return nil, fmt.Errorf("scan retcon.DriftRules: %w", err)
		}
		rules = append(rules, r)
	}
}

// FindQuarantiningIncident reports whether (tableName, rowKey) was inside an
// active quarantine interval [PoisonTs, RestoredTs) at commitTs.
func (s *SpannerStore) FindQuarantiningIncident(ctx context.Context, tableName, rowKey string, commitTs time.Time) (string, bool, error) {
	stmt := spanner.Statement{
		SQL: `SELECT IncidentId
		      FROM retcon.QuarantinedRows
		      WHERE TableName = @table_name
		        AND RowKey = @row_key
		        AND PoisonTs <= @commit_ts
		        AND (RestoredTs IS NULL OR @commit_ts < RestoredTs)
		      ORDER BY PoisonTs ASC, IncidentId ASC
		      LIMIT 1`,
		Params: map[string]any{
			"table_name": tableName,
			"row_key":    rowKey,
			"commit_ts":  commitTs.UTC(),
		},
	}
	iter := s.client.Single().WithTimestampBound(spanner.StrongRead()).Query(ctx, stmt)
	defer iter.Stop()
	row, err := iter.Next()
	if err == iterator.Done {
		return "", false, nil
	}
	if err != nil {
		return "", false, fmt.Errorf("lookup QuarantinedRows(%s, %s, %s): %w", tableName, rowKey, commitTs, err)
	}
	var incidentID string
	if err := row.Columns(&incidentID); err != nil {
		return "", false, fmt.Errorf("scan QuarantinedRows IncidentId: %w", err)
	}
	return incidentID, true, nil
}

// RecordAlert idempotently inserts alert into retcon.Alerts using alert.AlertID.
// Returns created=true if a new row was inserted, or created=false if it already existed.
func (s *SpannerStore) RecordAlert(ctx context.Context, alert Alert) (bool, error) {
	if alert.AlertID == "" {
		return false, fmt.Errorf("alert_id is required")
	}
	created := false
	_, err := s.client.ReadWriteTransaction(ctx, func(ctx context.Context, txn *spanner.ReadWriteTransaction) error {
		created = false
		_, err := txn.ReadRow(ctx, store.TableAlerts, spanner.Key{alert.AlertID}, []string{"AlertId"})
		if err == nil {
			return nil
		}
		if spanner.ErrCode(err) != codes.NotFound {
			return fmt.Errorf("read retcon.Alerts(%s): %w", alert.AlertID, err)
		}

		cols := map[string]any{
			"AlertId":   alert.AlertID,
			"Kind":      alert.Kind,
			"Severity":  alert.Severity,
			"CreatedAt": spanner.CommitTimestamp,
		}
		if alert.TableName != "" {
			cols["TableName"] = alert.TableName
		}
		if alert.RowKey != "" {
			cols["RowKey"] = alert.RowKey
		}
		if alert.CommitTs != nil && !alert.CommitTs.IsZero() {
			cols["CommitTs"] = alert.CommitTs.UTC()
		}
		if alert.IncidentID != "" {
			cols["IncidentId"] = alert.IncidentID
		}
		if alert.StepID != "" {
			cols["StepId"] = alert.StepID
		}
		if alert.TransactionTag != "" {
			cols["TransactionTag"] = alert.TransactionTag
		}
		if alert.Source != "" {
			cols["Source"] = alert.Source
		}
		if alert.Detail != nil {
			cols["Detail"] = spanner.NullJSON{Value: alert.Detail, Valid: true}
		}
		if alert.NotifiedAt != nil && !alert.NotifiedAt.IsZero() {
			cols["NotifiedAt"] = alert.NotifiedAt.UTC()
		}

		if err := txn.BufferWrite([]*spanner.Mutation{spanner.InsertMap(store.TableAlerts, cols)}); err != nil {
			return err
		}
		created = true
		return nil
	})
	return created, err
}

// MarkAlertNotified records the timestamp when an alert notification succeeded.
func (s *SpannerStore) MarkAlertNotified(ctx context.Context, alertID string, notifiedAt time.Time) error {
	mut := spanner.UpdateMap(store.TableAlerts, map[string]any{
		"AlertId":    alertID,
		"NotifiedAt": notifiedAt.UTC(),
	})
	_, err := s.client.Apply(ctx, []*spanner.Mutation{mut})
	return err
}
