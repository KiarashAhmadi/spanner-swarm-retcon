package drift

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"strings"

	"cloud.google.com/go/bigquery"
	"google.golang.org/api/googleapi"
)

const (
	// DefaultBigQueryTable is the target table for change stream records (M4.2).
	DefaultBigQueryTable = "change_records"

	// DefaultRecoveryEventsView is the BigQuery view projecting recovery tables.
	DefaultRecoveryEventsView = "recovery_events"
)

// ChangeRecordsSchema returns the BigQuery schema matching infra/bigquery/schema.sql.
func ChangeRecordsSchema() bigquery.Schema {
	return bigquery.Schema{
		{Name: "commit_timestamp", Type: bigquery.TimestampFieldType, Required: true},
		{Name: "record_sequence", Type: bigquery.StringFieldType, Required: true},
		{Name: "server_transaction_id", Type: bigquery.StringFieldType, Required: true},
		{Name: "mod_index", Type: bigquery.IntegerFieldType, Required: true},
		{Name: "is_last_record_in_transaction_in_partition", Type: bigquery.BooleanFieldType},
		{Name: "table_name", Type: bigquery.StringFieldType, Required: true},
		{Name: "mod_type", Type: bigquery.StringFieldType, Required: true},
		{Name: "value_capture_type", Type: bigquery.StringFieldType},
		{Name: "row_key", Type: bigquery.StringFieldType},
		{Name: "keys", Type: bigquery.JSONFieldType},
		{Name: "new_values", Type: bigquery.JSONFieldType},
		{Name: "old_values", Type: bigquery.JSONFieldType},
		{Name: "column_types", Type: bigquery.JSONFieldType},
		{Name: "transaction_tag", Type: bigquery.StringFieldType},
		{Name: "is_system_transaction", Type: bigquery.BooleanFieldType},
		{Name: "archived_at", Type: bigquery.TimestampFieldType, Required: true},
	}
}

// Save implements bigquery.ValueSaver with a deterministic InsertID for
// streaming deduplication across retries.
func (r ArchiveRow) Save() (map[string]bigquery.Value, string, error) {
	row := map[string]bigquery.Value{
		"commit_timestamp":      r.CommitTimestamp.UTC(),
		"record_sequence":       r.RecordSequence,
		"server_transaction_id": r.ServerTransactionID,
		"mod_index":             r.ModIndex,
		"is_last_record_in_transaction_in_partition": r.IsLastRecordInTransactionInPartition,
		"table_name":            r.TableName,
		"mod_type":              r.ModType,
		"value_capture_type":    nullableString(r.ValueCaptureType),
		"row_key":               nullableString(r.RowKey),
		"keys":                  nullableString(r.Keys),
		"new_values":            nullableString(r.NewValues),
		"old_values":            nullableString(r.OldValues),
		"column_types":          nullableString(r.ColumnTypes),
		"transaction_tag":       nullableString(r.TransactionTag),
		"is_system_transaction": r.IsSystemTransaction,
		"archived_at":           r.ArchivedAt.UTC(),
	}
	return row, r.InsertID, nil
}

func nullableString(s string) any {
	if s == "" {
		return nil
	}
	return s
}

// BigQueryArchiver streams change stream rows into BigQuery change_records.
type BigQueryArchiver struct {
	client    *bigquery.Client
	datasetID string
	tableID   string
}

// NewBigQueryArchiver creates a BigQueryArchiver targeting datasetID.change_records.
func NewBigQueryArchiver(client *bigquery.Client, datasetID string) (*BigQueryArchiver, error) {
	if client == nil {
		return nil, fmt.Errorf("bigquery client is required")
	}
	if datasetID == "" {
		return nil, fmt.Errorf("bigquery dataset ID is required")
	}
	return &BigQueryArchiver{
		client:    client,
		datasetID: datasetID,
		tableID:   DefaultBigQueryTable,
	}, nil
}

// EnsureSchema ensures the dataset (in location), change_records table, and
// recovery_events view exist.
func (a *BigQueryArchiver) EnsureSchema(ctx context.Context, location string) error {
	ds := a.client.Dataset(a.datasetID)
	if _, err := ds.Metadata(ctx); err != nil {
		if !isHTTPStatus(err, http.StatusNotFound) {
			return fmt.Errorf("check bigquery dataset %s: %w", a.datasetID, err)
		}
		meta := &bigquery.DatasetMetadata{
			Location:    location,
			Description: "Retcon long-term Spanner Change Stream audit archive.",
		}
		if err := ds.Create(ctx, meta); err != nil && !isHTTPStatus(err, http.StatusConflict) {
			return fmt.Errorf("create bigquery dataset %s: %w", a.datasetID, err)
		}
	}

	tbl := ds.Table(a.tableID)
	if _, err := tbl.Metadata(ctx); err != nil {
		if !isHTTPStatus(err, http.StatusNotFound) {
			return fmt.Errorf("check bigquery table %s.%s: %w", a.datasetID, a.tableID, err)
		}
		meta := &bigquery.TableMetadata{
			Schema:      ChangeRecordsSchema(),
			Description: "Long-term audit archive of Cloud Spanner RetconChanges change stream records.",
			TimePartitioning: &bigquery.TimePartitioning{
				Type:  bigquery.DayPartitioningType,
				Field: "commit_timestamp",
			},
			Clustering: &bigquery.Clustering{
				Fields: []string{"table_name", "mod_type"},
			},
		}
		if err := tbl.Create(ctx, meta); err != nil && !isHTTPStatus(err, http.StatusConflict) {
			return fmt.Errorf("create bigquery table %s.%s: %w", a.datasetID, a.tableID, err)
		}
	}

	viewQuery := fmt.Sprintf(`SELECT
  commit_timestamp,
  record_sequence,
  server_transaction_id,
  mod_index,
  table_name,
  mod_type,
  row_key,
  keys,
  new_values,
  old_values,
  transaction_tag,
  archived_at
FROM `+"`%s.%s.%s`"+`
WHERE table_name IN ('retcon.Incidents', 'retcon.Actions', 'retcon.ReviewItems', 'retcon.QuarantinedRows')`,
		a.client.Project(), a.datasetID, a.tableID,
	)

	view := ds.Table(DefaultRecoveryEventsView)
	existing, err := view.Metadata(ctx)
	if err != nil {
		if !isHTTPStatus(err, http.StatusNotFound) {
			return fmt.Errorf("check bigquery view %s.%s: %w", a.datasetID, DefaultRecoveryEventsView, err)
		}
		meta := &bigquery.TableMetadata{
			ViewQuery:   viewQuery,
			Description: "Retcon recovery audit events filtered from change_records.",
		}
		if err := view.Create(ctx, meta); err != nil && !isHTTPStatus(err, http.StatusConflict) {
			return fmt.Errorf("create bigquery view %s.%s: %w", a.datasetID, DefaultRecoveryEventsView, err)
		}
	} else if strings.TrimSpace(existing.ViewQuery) != strings.TrimSpace(viewQuery) {
		if _, err := view.Update(ctx, bigquery.TableMetadataToUpdate{
			ViewQuery: viewQuery,
		}, existing.ETag); err != nil && !isHTTPStatus(err, http.StatusPreconditionFailed) {
			return fmt.Errorf("update bigquery view %s.%s: %w", a.datasetID, DefaultRecoveryEventsView, err)
		}
	}
	return nil
}

// Archive streams rows into BigQuery change_records using deterministic InsertIDs.
func (a *BigQueryArchiver) Archive(ctx context.Context, rows []ArchiveRow) error {
	if len(rows) == 0 {
		return nil
	}
	inserter := a.client.Dataset(a.datasetID).Table(a.tableID).Inserter()
	savers := make([]bigquery.ValueSaver, len(rows))
	for i := range rows {
		savers[i] = rows[i]
	}
	if err := inserter.Put(ctx, savers); err != nil {
		return fmt.Errorf("bigquery stream insert into %s.%s: %w", a.datasetID, a.tableID, err)
	}
	return nil
}

func isHTTPStatus(err error, code int) bool {
	var gerr *googleapi.Error
	if errors.As(err, &gerr) {
		return gerr.Code == code
	}
	return false
}
