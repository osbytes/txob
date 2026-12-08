---
"txob": minor
---

Renew leases from a worker thread, so handlers that block the event loop keep their leases, and record why a lease-lost attempt failed.

- **Leases are renewed from a worker thread by default.** It opens one connection of its own, reading the driver and settings off the client given to the store: `pg`, postgres.js, Drizzle, Prisma (`@prisma/adapter-pg`), Sequelize, Knex, TypeORM, MongoDB, ioredis/iovalkey (including clusters), node-redis and the DynamoDB SDK. A handler that runs synchronous code for longer than `leaseMs` used to starve the main-thread renewal timer, so its lease expired, its result was discarded and, after `retry.maxAttempts` such attempts, the delivery went dead.
  - New store option `leaseRenewal` on `createPgStore`, `createMongoStore`, `createRedisStore` and `createDynamoStore`: connection settings for the worker where they can't be read (Kysely keeps them private) or should differ, or `false` to renew on the main thread.
  - New processor option `leaseRenewal: "worker" | "main-thread"` (default `"worker"`).
  - Until the worker is ready, and if it can't start or exits, leases are renewed on the main thread as before; the fallback is logged. The memory store, and custom stores without the new optional `TxOBStore.workerLeaseRenewal`, renew on the main thread.
  - **Behavior change:** each processor keeps one more database connection open, for the worker.
- **Lease-lost attempts record an error.** An attempt that lost its lease writes a `LeaseLostError` (exported as `TxOBLeaseLostError`) to `last_error`, e.g. "delivery lease lost after the handler ran for 41234ms (leaseMs: 30000)". The write is fenced by the lease token, so it only lands if no other attempt has claimed the delivery. The delivery is then retried with the handler's `retry.backoff`; it used to become claimable again as soon as the lease expired. If it was the last attempt, the delivery is marked dead. When the next attempt in the same processor finds the attempts used up, its "max attempts exceeded" error names the lease loss too.
