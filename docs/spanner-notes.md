# Cloud Spanner Notes

Record verified Spanner and emulator behavior here before building on it. Always note how each fact was checked (emulator version, real instance, or public documentation).

## Checked on the emulator (1.5.63, 2026-12-25)

- It accepts all the DDL the design needs: commit-timestamp columns, `CREATE QUEUE` with a `JSON` payload, a change stream, a property graph, a vector index, and `version_retention_period='7d'`.
- A graph query with a quantified path (`-[e:Fed]->{1,10}`) returned every downstream step.
- Reading at a step's commit timestamp minus 1 microsecond returned the previous row version; reading at the timestamp returned the new one.
- Deleting an undelivered queue row cancels it: `RECEIVE_<Queue>` no longer returned it.
- `RECEIVE_<Queue>` doesn't remove messages. The row stays until it's deleted (that is the ack).
- When a quarantine write arrived while an agent transaction was open, the agent committed first and the quarantine second. The other order, where the agent is rejected, is not tested yet.
- Database IDs must be 2 to 30 characters.

## From the public docs

- Queues need Enterprise or Enterprise Plus edition. Check Spanner Graph and vector indexes too before creating an instance.
- Queue delivery is at least once. A message lease lasts 10 seconds; extend it with `RENEWLEASE_<Queue>`. Receiving needs a strong read. Keep payloads under 4 KB.
- After DML uses `PENDING_COMMIT_TIMESTAMP()` on a table, that table can't be read again in the same transaction. So the commit path must do its quarantine check first and write timestamps last.
- `version_retention_period` defaults to 1 hour. The 7-day window in the design has to be set explicitly.
- The emulator runs one read-write transaction at a time and aborts the others, keeps data in memory only, and says nothing about real latency. Containment time and throughput can only be measured on a real instance.

## Not checked yet

- Reading records from a change stream.
- `Send` / `Ack` mutations in the Python client (DML works).
- Anything on a real Cloud Spanner instance.

## References

- Spanner queues overview: https://docs.cloud.google.com/spanner/docs/queues/queues-overview
- Cloud Spanner Emulator: https://github.com/GoogleCloudPlatform/cloud-spanner-emulator
