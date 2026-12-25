# BigQuery Long-Term Audit Archive

Defines the BigQuery schema for archiving Cloud Spanner `RetconChanges` change stream records beyond Spanner's 7-day MVCC version retention window (M4.2).

## Objects

- `change_records` (table): partitioned by `DATE(commit_timestamp)` and clustered by `(table_name, mod_type)`. Stores one row per change stream `mod`, with deterministic streaming `InsertID` (`<server_transaction_id>:<record_sequence>:<mod_index>`).
- `recovery_events` (view): projects `change_records` filtered to Retcon recovery tables (`Incidents`, `Actions`, `ReviewItems`, `QuarantinedRows`).

## Environment Variables

- `RETCON_SPANNER_PROJECT` (or `GOOGLE_CLOUD_PROJECT`): target Google Cloud project ID.
- `RETCON_REGION`: BigQuery dataset location (e.g. matching your Spanner region).
- `RETCON_BIGQUERY_DATASET`: target dataset name (defaults to `retcon_audit` in `setup.sh`).

## Usage

```bash
./infra/bigquery/setup.sh
```

To remove a dataset:

```bash
./infra/bigquery/teardown.sh
```
