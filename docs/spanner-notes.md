# Cloud Spanner Notes

Record verified Cloud Spanner behavior here before building on it. Always note how each fact was checked (real instance or public docs).

## Checked on a real instance

Nothing yet.

## To confirm on a real instance

Seen once on a local emulator during scaffolding, which the project no longer uses. Confirm each one when a task first relies on it, then move it up.

- DDL accepted: commit-timestamp columns, `CREATE QUEUE` with a `JSON` payload, a change stream, a property graph, a vector index, and `version_retention_period='7d'`.
- A graph query with a quantified path (`-[e:Fed]->{1,10}`) returned every downstream step.
- Reading at a step's commit timestamp minus 1 microsecond returned the previous row version; reading at the timestamp returned the new one.
- Deleting an undelivered queue row cancels it: `RECEIVE_<Queue>` no longer returned it.
- `RECEIVE_<Queue>` doesn't remove messages. The row stays until it's deleted (that is the ack).

## From the public docs

- Queues, Spanner Graph, and vector indexes all need Enterprise or Enterprise Plus edition.
- Queue delivery is at least once. A message lease lasts 10 seconds; extend it with `RENEWLEASE_<Queue>`. Receiving needs a strong read. Keep payloads under 4 KB.
- After DML uses `PENDING_COMMIT_TIMESTAMP()` on a table, that table can't be read again in the same transaction. So the commit path must do its quarantine check first and write timestamps last.
- `version_retention_period` defaults to 1 hour. The 7-day window in the design has to be set explicitly.
- Database IDs are 2 to 30 characters.
- Instances under 1 node allow 10 databases per 100 processing units, 1 node and larger allow 100, and a free trial instance allows 5.
- Schema changes usually take minutes, so create tables and their indexes together when creating the database.
- When two transactions conflict, the older one can abort the younger (wound-wait) and the client library retries the aborted one, so the quarantine check must be inside the retried function and run again on every attempt.

## Not checked yet

- Reading records from a change stream.
- `Send` / `Ack` mutations in the Python client (DML works).
- Both orders of an agent commit racing a quarantine write (M2.2).
- Whether a free trial instance accepts `CREATE QUEUE`.

## References

- Spanner queues overview: https://docs.cloud.google.com/spanner/docs/queues/queues-overview
- Spanner quotas and limits: https://docs.cloud.google.com/spanner/quotas
- Spanner free trial instances: https://docs.cloud.google.com/spanner/docs/free-trial-instance
- Spanner transactions: https://docs.cloud.google.com/spanner/docs/transactions
