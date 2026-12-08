# txob

## 0.8.1

### Patch Changes

- [#106](https://github.com/osbytes/txob/pull/106) [`6004f07`](https://github.com/osbytes/txob/commit/6004f07db392434abde2801034e323cf2f89eb1b) Thanks [@dillonstreator](https://github.com/dillonstreator)! - Fix deferred and backed-off deliveries occasionally waiting a full polling interval: when the due-time timer fired a moment before the delivery's `run_after`, the poll found nothing due. The timer now re-arms until the delivery is due.

## 0.8.0

### Minor Changes

- [#104](https://github.com/osbytes/txob/pull/104) [`08231c4`](https://github.com/osbytes/txob/commit/08231c47606fcad8623c5cac2cf4c9ae56cc73fb) Thanks [@dillonstreator](https://github.com/dillonstreator)! - Renew leases from a worker thread, so handlers that block the event loop keep their leases, and record why a lease-lost attempt failed.
  - **Leases are renewed from a worker thread by default.** It opens one connection of its own, reading the driver and settings off the client given to the store: `pg`, postgres.js, Drizzle, Prisma (`@prisma/adapter-pg`), Sequelize, Knex, TypeORM, MongoDB, ioredis/iovalkey (including clusters), node-redis and the DynamoDB SDK. A handler that runs synchronous code for longer than `leaseMs` used to starve the main-thread renewal timer, so its lease expired, its result was discarded and, after `retry.maxAttempts` such attempts, the delivery went dead.
    - New store option `leaseRenewal` on `createPgStore`, `createMongoStore`, `createRedisStore` and `createDynamoStore`: connection settings for the worker where they can't be read (Kysely keeps them private) or should differ, or `false` to renew on the main thread.
    - New processor option `leaseRenewal: "worker" | "main-thread"` (default `"worker"`).
    - Until the worker is ready, and if it can't start or exits, leases are renewed on the main thread as before; the fallback is logged. The memory store, and custom stores without the new optional `TxOBStore.workerLeaseRenewal`, renew on the main thread.
    - **Behavior change:** each processor keeps one more database connection open, for the worker.
  - **Lease-lost attempts record an error.** An attempt that lost its lease writes a `LeaseLostError` (exported as `TxOBLeaseLostError`) to `last_error`, e.g. "delivery lease lost after the handler ran for 41234ms (leaseMs: 30000)". The write is fenced by the lease token, so it only lands if no other attempt has claimed the delivery. The delivery is then retried with the handler's `retry.backoff`; it used to become claimable again as soon as the lease expired. If it was the last attempt, the delivery is marked dead. When the next attempt in the same processor finds the attempts used up, its "max attempts exceeded" error names the lease loss too.

## 0.7.1

### Patch Changes

- [#100](https://github.com/osbytes/txob/pull/100) [`c55c144`](https://github.com/osbytes/txob/commit/c55c144aeb0d1065fed82a6ed53f085412534ece) Thanks [@dillonstreator](https://github.com/dillonstreator)! - - `instanceof` now recognizes txob's error classes (`ErrorUnprocessableEventHandler`, `TxOBError`, `TxOBValidationError`, `TxOBTimeoutError`) when an app loads both the ESM and the CommonJS build, so a CommonJS handler's `ErrorUnprocessableEventHandler` is dead-lettered by an ESM processor instead of being retried.
  - MongoDB: txob's collections always read from the primary, even when the client's read preference is `secondaryPreferred`, so claims can't exceed concurrency limits or lose claimed deliveries to replication lag.
  - Postgres: a table created before 0.6 now fails with an error that names the missing `defer_until` column and the `ALTER TABLE` to run, instead of a bare SQL error.
  - The npm package no longer ships the CommonJS build cache (`dist/tsconfig.cjs.tsbuildinfo`, 532 kB).
  - Docs: passing a pool or a non-transaction handle to `publish`, handlers that ignore their timeout signal, fan-out fencing, and the Redis cost of many keys at their per-key limit.

## 0.7.0

### Minor Changes

- [#97](https://github.com/osbytes/txob/pull/97) [`767b90d`](https://github.com/osbytes/txob/commit/767b90d48ae620bc1b794007178145bc2440195f) Thanks [@dillonstreator](https://github.com/dillonstreator)! - Store event data as published and parse it once at delivery. `publish` used to store the schema's output and the processor parsed that again as input, so `z.date()` fields were dead-lettered on their first claim on Postgres, Redis and DynamoDB (while passing on the memory store), transforms ran twice, and transforms whose output isn't valid input never delivered. Now:
  - the event keeps the data passed to `publish` (the schema's input), and handlers and `priority`/`perKey`/`defer` functions get the parsed output, with transforms applied once;
  - `publish` validates the data in the form the store hands it back (new optional `TxOBStore.roundTripData`), so data a store can't keep, like a `Date` under `z.date()` in a JSON store, throws `TxOBValidationError` at publish with a hint to use `z.coerce.date()`;
  - the memory store keeps event data as JSON like the Postgres, Redis and DynamoDB stores.

  **Behavior change:** publishes that used to be dead-lettered at delivery now throw, and new rows in `txob_events.data` hold the input shape. Events stored by 0.6.0 deliver as before. See MIGRATING.md.

- [#98](https://github.com/osbytes/txob/pull/98) [`84faea4`](https://github.com/osbytes/txob/commit/84faea4786ae058cdfe3d8d59bf8636232c5c482) Thanks [@dillonstreator](https://github.com/dillonstreator)! - Fix three ways one bad delivery could stall processing, and make the documented `defer` opt-out real:
  - **Deleted events:** a pending delivery whose event was deleted (e.g. by a retention job; only Postgres cascades) crashed every MongoDB processor through an unhandled rejection, wedged the whole Redis claim batch with climbing attempts, and was claimed again forever on DynamoDB. These stores now mark such deliveries dead with `last_error` "event '...' not found", and the processor marks dead any delivery a store returns without its event and no longer lets an unexpected error escape as an unhandled rejection.
  - **`perKey` keys:** a key function returning `undefined`, which its type allows, blocked every handler of the event forever. `undefined` now means no key, like `null`.
  - **Fan-out errors:** a `priority`, `perKey` key or `defer` function that throws or returns an invalid value still keeps the event unfanned, but only for the failing handler's `retry.maxAttempts` fan-out attempts; then its delivery is created dead with the error and the event's other handlers run. `TxOBNewDelivery` gains an optional `error` that stores must honor (custom stores: see MIGRATING.md).
  - **`defer` functions** are now called for events published with `defer` and can override it, as the docs said; returning `null`/`undefined` keeps the publisher's `defer_until`. **Behavior change:** a `defer` function that returns a value for such events used to be ignored and now wins. Static `defer` values are still overridden by `publish`.

## 0.6.0

### Minor Changes

- [#94](https://github.com/osbytes/txob/pull/94) [`ffb6a51`](https://github.com/osbytes/txob/commit/ffb6a5160cd78821648a38014cc17e90a8965ea5) Thanks [@dillonstreator](https://github.com/dillonstreator)! - Deferred delivery: `defer: { delayMs } | { until }` on handler definitions sets when deliveries become claimable, and `publish(..., { defer })` overrides it per event. The publish-time defer is resolved into `event.defer_until` when published; handler defers are resolved at fan-out. Either way the result lands in the delivery's `run_after`, and `delayMs` counts from the event's `created_at`.

  **Breaking for Postgres and custom stores:** `txob_events` gains a `defer_until TIMESTAMPTZ` column (`ALTER TABLE txob_events ADD COLUMN IF NOT EXISTS defer_until TIMESTAMPTZ` on existing installs), `TxOBEvent` gains `defer_until`, and `TxOBNewDelivery` gains `run_after`. See MIGRATING.md.

### Patch Changes

- [#96](https://github.com/osbytes/txob/pull/96) [`1bd84f8`](https://github.com/osbytes/txob/commit/1bd84f8dee4808cadc42edc280591afe4d14ae80) Thanks [@dillonstreator](https://github.com/dillonstreator)! - Fix CommonJS consumers: each export now gives `require` its own CommonJS type declarations, the build no longer copies a `"type": "module"` package.json into `dist/`, and `engines.node` is now `^20.19.0 || >=22.12.0` (the versions that can `require()` the ESM-only `p-limit` and `p-queue`).

## 0.5.0

### Minor Changes

- [#88](https://github.com/osbytes/txob/pull/88) [`d5ce2ea`](https://github.com/osbytes/txob/commit/d5ce2ea80ca6c9d4d561dfc2f3f7bea40f518723) Thanks [@dillonstreator](https://github.com/dillonstreator)! - txob 0.5 reworks processing around a pluggable store. **Breaking:** see [MIGRATING.md](https://github.com/osbytes/txob/blob/main/MIGRATING.md) to upgrade from 0.4.
  - Stores for Postgres (`txob/pg`), MongoDB (`txob/mongodb`), Redis/Valkey (`txob/redis`), DynamoDB (`txob/dynamodb`) and in-memory (`txob/memory`)
  - Postgres ORM adapters for Drizzle, Kysely, Prisma, postgres.js, Sequelize, Knex and TypeORM, with schema and migration helpers
  - Lazy fan-out: publishing writes one event; processors create a delivery per handler, each retried independently
  - Lease-based claims fenced by lease tokens, so no transaction is held while handlers run
  - Per-handler concurrency, per-key concurrency and rate limits, enforced across all processors
  - `timeoutMs` aborts the handler's `signal`; `processor.configure()` tunes limits, retries and timeouts at runtime with type checking
  - `onDeliveryDead` runs in the transaction that marks the delivery dead
