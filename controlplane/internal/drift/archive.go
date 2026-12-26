package drift

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"time"

	"github.com/KiarashAhmadi/spanner-swarm-retcon/controlplane/internal/store"
)

// RecoveryEventTables lists the Spanner tables surfaced by the BigQuery
// recovery_events view (docs/contracts.md §10).
var RecoveryEventTables = map[string]bool{
	store.TableIncidents:       true,
	store.TableActions:         true,
	store.TableReviewItems:     true,
	store.TableQuarantinedRows: true,
}

// IsRecoveryEventTable reports whether tableName is part of the recovery_events
// audit view.
func IsRecoveryEventTable(tableName string) bool {
	return RecoveryEventTables[tableName]
}

// FormatInsertID constructs a deterministic BigQuery streaming InsertID for a
// specific mod inside a DataChangeRecord so retries deduplicate cleanly.
func FormatInsertID(serverTxID, recordSeq string, modIndex int) string {
	return fmt.Sprintf("%s:%s:%d", serverTxID, recordSeq, modIndex)
}

// ArchiveRow represents one row written to BigQuery change_records (M4.2).
type ArchiveRow struct {
	InsertID                             string
	CommitTimestamp                      time.Time
	RecordSequence                       string
	ServerTransactionID                  string
	ModIndex                             int64
	IsLastRecordInTransactionInPartition bool
	TableName                            string
	ModType                              string
	ValueCaptureType                     string
	RowKey                               string
	Keys                                 string
	NewValues                            string
	OldValues                            string
	ColumnTypes                          string
	TransactionTag                       string
	IsSystemTransaction                  bool
	ArchivedAt                           time.Time
}

// Archiver persists formatted change stream rows to a long-term audit sink
// (such as BigQuery).
type Archiver interface {
	Archive(ctx context.Context, rows []ArchiveRow) error
}

// NoopArchiver drops archived rows when BigQuery archiving is disabled.
type NoopArchiver struct{}

// Archive implements Archiver as a no-op.
func (NoopArchiver) Archive(context.Context, []ArchiveRow) error { return nil }

// FormatArchiveRows converts a DataChangeRecord into one ArchiveRow per mod.
// pkCols, if non-empty, is used to reconstruct the canonical Retcon RowKey;
// otherwise primary key columns are derived from rec.ColumnTypes.
func FormatArchiveRows(rec DataChangeRecord, pkCols []PKColumn, archivedAt time.Time) ([]ArchiveRow, error) {
	if len(rec.Mods) == 0 {
		return nil, nil
	}
	if len(pkCols) == 0 {
		pkCols = PrimaryKeyColumnsFromRecord(rec.ColumnTypes)
	}
	colTypesJSON := ""
	if len(rec.ColumnTypes) > 0 {
		b, err := json.Marshal(rec.ColumnTypes)
		if err != nil {
			return nil, fmt.Errorf("marshal column_types: %w", err)
		}
		colTypesJSON = string(b)
	}
	if archivedAt.IsZero() {
		archivedAt = time.Now().UTC()
	}

	rows := make([]ArchiveRow, 0, len(rec.Mods))
	for i, mod := range rec.Mods {
		var rowKey string
		if len(pkCols) > 0 && len(bytes.TrimSpace(mod.Keys)) > 0 {
			rk, err := ReconstructRowKey(pkCols, mod.Keys)
			if err == nil {
				rowKey = rk
			}
		}
		rows = append(rows, ArchiveRow{
			InsertID:                             FormatInsertID(rec.ServerTransactionID, rec.RecordSequence, i),
			CommitTimestamp:                      rec.CommitTimestamp.UTC(),
			RecordSequence:                       rec.RecordSequence,
			ServerTransactionID:                  rec.ServerTransactionID,
			ModIndex:                             int64(i),
			IsLastRecordInTransactionInPartition: rec.IsLastRecordInTransactionInPartition,
			TableName:                            rec.TableName,
			ModType:                              rec.ModType,
			ValueCaptureType:                     rec.ValueCaptureType,
			RowKey:                               rowKey,
			Keys:                                 normalizeJSONString(mod.Keys),
			NewValues:                            normalizeJSONString(mod.NewValues),
			OldValues:                            normalizeJSONString(mod.OldValues),
			ColumnTypes:                          colTypesJSON,
			TransactionTag:                       rec.TransactionTag,
			IsSystemTransaction:                  rec.IsSystemTransaction,
			ArchivedAt:                           archivedAt.UTC(),
		})
	}
	return rows, nil
}

func normalizeJSONString(raw json.RawMessage) string {
	trimmed := bytes.TrimSpace(raw)
	if len(trimmed) == 0 || string(trimmed) == "null" {
		return ""
	}
	return string(trimmed)
}
