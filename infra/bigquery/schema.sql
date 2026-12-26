-- Retcon BigQuery long-term audit archive schema (M4.2).
-- Replace ${DATASET} with the target BigQuery dataset ID (e.g. retcon_audit).

CREATE TABLE IF NOT EXISTS `${DATASET}.change_records` (
  commit_timestamp TIMESTAMP NOT NULL,
  record_sequence STRING NOT NULL,
  server_transaction_id STRING NOT NULL,
  mod_index INT64 NOT NULL,
  is_last_record_in_transaction_in_partition BOOL,
  table_name STRING NOT NULL,
  mod_type STRING NOT NULL,
  value_capture_type STRING,
  row_key STRING,
  keys JSON,
  new_values JSON,
  old_values JSON,
  column_types JSON,
  transaction_tag STRING,
  is_system_transaction BOOL,
  archived_at TIMESTAMP NOT NULL
)
PARTITION BY DATE(commit_timestamp)
CLUSTER BY table_name, mod_type
OPTIONS (
  description = 'Long-term audit archive of Cloud Spanner RetconChanges change stream records.'
);

CREATE OR REPLACE VIEW `${DATASET}.recovery_events` AS
SELECT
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
FROM `${DATASET}.change_records`
WHERE table_name IN ('retcon.Incidents', 'retcon.Actions', 'retcon.ReviewItems', 'retcon.QuarantinedRows');
