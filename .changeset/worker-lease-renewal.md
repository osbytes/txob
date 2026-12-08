---
"txob": minor
---

Keep leases renewed while a handler blocks the event loop, and record why a lease-lost attempt failed.

- **`leaseRenewer` option:** renews delivery leases from a worker thread with its own store connection, so a handler that runs synchronous code for longer than `leaseMs` no longer loses its lease, has its result discarded and, after `retry.maxAttempts` such attempts, goes dead. For Postgres pass `pgLeaseRenewer({ connectionString })` from `txob/pg` (new `txob/pg/lease-renewer` export; needs the `pg` package); other stores can point it at a module exporting `createLeaseRenewer(options)`. Until the worker is ready, and if it fails, leases are renewed on the main thread as before, and the failure is logged. Without the option nothing changes.
- **Lease-lost attempts record an error:** an attempt that lost its lease now writes a `LeaseLostError` ("delivery lease lost after the handler ran for 41234ms (leaseMs: 30000) ...", exported as `TxOBLeaseLostError`) to `last_error`, fenced by its lease token so it only lands if no other attempt has claimed the delivery, and marks the delivery dead if it was the last attempt. When the next attempt in the same processor finds the attempts used up, its "max attempts exceeded" error names the lease loss too, instead of only "max attempts (5) exceeded".
