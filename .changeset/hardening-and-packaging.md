---
"txob": patch
---

- `instanceof` now recognizes txob's error classes (`ErrorUnprocessableEventHandler`, `TxOBError`, `TxOBValidationError`, `TxOBTimeoutError`) when an app loads both the ESM and the CommonJS build, so a CommonJS handler's `ErrorUnprocessableEventHandler` is dead-lettered by an ESM processor instead of being retried.
- MongoDB: txob's collections always read from the primary, even when the client's read preference is `secondaryPreferred`, so claims can't exceed concurrency limits or lose claimed deliveries to replication lag.
- Postgres: a table created before 0.6 now fails with an error that names the missing `defer_until` column and the `ALTER TABLE` to run, instead of a bare SQL error.
- The npm package no longer ships the CommonJS build cache (`dist/tsconfig.cjs.tsbuildinfo`, 532 kB).
- Docs: passing a pool or a non-transaction handle to `publish`, handlers that ignore their timeout signal, fan-out fencing, and the Redis cost of many keys at their per-key limit.
