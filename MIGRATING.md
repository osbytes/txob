# Migrating from 0.6 to 0.7

- **Event data is stored as published.** 0.6 stored the schema's _output_ and parsed it again at delivery, which applied transforms twice and dead-lettered events whose output isn't valid input (e.g. `z.string().transform(Number)`). 0.7 stores the data you pass to `publish` (the schema's _input_) and parses it once per delivery; `priority`, `perKey` and `defer` functions now get the parsed output too, as their types always said. Events already stored by 0.6 keep the output and are parsed exactly as 0.6 parsed them, so they deliver as before. If you read `txob_events.data` directly (SQL, dashboards), new rows hold the input shape.
- **`publish` rejects data the store can't round-trip.** It validates the data in the form the store hands back (JSON for Postgres, Redis, DynamoDB and the memory store; BSON for MongoDB). A `Date` under `z.date()` used to be dead-lettered on its first delivery on Postgres, Redis and DynamoDB; now `publish` throws `TxOBValidationError`. Use `z.coerce.date()` (or another schema that accepts an ISO string) for dates.
- **Defaults and transforms run at delivery**, once per delivery. Make them deterministic: compute IDs and timestamps before publishing instead of in `.default()` or `.transform()`.
- **The memory store keeps event data as JSON**, like the Postgres, Redis and DynamoDB stores, so tests catch the cases above.
- **Custom stores:** optionally implement `roundTripData(data)` to return event data as the store will read it back. Without it, `publish` validates data as given, as before.
- **`defer` functions decide for themselves.** A handler's `defer` function is now called for events published with `defer` too, and a non-null result overrides the publisher's `defer_until`. Returning `null` or `undefined` keeps `defer_until`, as before. Static `defer` values are still overridden by `publish`. If you have a `defer` function that always returns a value and want publish-time defers to win, return `null` when `event.defer_until` is set.
- **A `perKey` key of `undefined` means no key**, like `null` (it used to block the event).
- **Fan-out errors are capped.** A `priority`, `perKey` key or `defer` function that throws or returns an invalid value keeps the event unfanned, as before, but only for the failing handler's `retry.maxAttempts` fan-out attempts. Then that delivery is created dead, with the error in `last_error`, and the event's other handlers run. `onDeliveryDead` isn't called for it.
- **Deliveries whose event was deleted** are marked dead (`last_error` "event '...' not found") on MongoDB, Redis and DynamoDB instead of crashing the processor (MongoDB) or being claimed again forever (Redis, DynamoDB). On Postgres the foreign key already deletes them with the event.
- **Custom stores:** `TxOBNewDelivery` gains an optional `error`. When `completeFanout` gets a delivery with `error`, create it dead with that `last_error`, and never claim it. A claimed delivery whose event no longer exists should be marked dead in the store (with `eventMissingError(eventId)` as its error) rather than returned; if a store does return one without its `event`, the processor marks it dead. The contract in `test/contract.ts` covers both.

# Migrating from 0.5 to 0.6

0.6 adds deferred delivery (`defer` on handler definitions and `publish`). Events gain a `defer_until` timestamp, and new deliveries carry a `run_after`.

- **Postgres:** add the column to existing tables. `migrate` and `getMigrationSql` include it for new installs only:

  ```sql
  ALTER TABLE txob_events ADD COLUMN IF NOT EXISTS defer_until TIMESTAMPTZ;
  ```

  Drizzle users regenerate their migration from `txobTables()`.

- **MongoDB, Redis, DynamoDB:** no migration; old events read back with `defer_until: null`.
- **Custom stores:** persist `event.defer_until` (a `Date` or `null`) from `insertEvent` and return it on reads, and apply `run_after` (a `Date`, or `null` for "now") when `completeFanout` creates deliveries. The store contract in `test/contract.ts` checks both.

# Migrating from 0.4 to 0.5

0.5 reworks the processing model and is not backwards compatible. The ideas you're used to stay the same: typed event schemas, a handler map keyed by event type, at-least-once delivery. Storage, the processing model and most APIs change.

## What changed and why

| 0.4                                                                        | 0.5                                                                                                                | Why                                                          |
| -------------------------------------------------------------------------- | ------------------------------------------------------------------------------------------------------------------ | ------------------------------------------------------------ |
| One `events` row per event; per-handler state in `handler_results` JSON    | `txob_events` (immutable) plus `txob_deliveries` (one row per event × handler)                                     | Gives each handler its own retries, priority and concurrency |
| Row locked with `FOR UPDATE` while all handlers ran inside one transaction | Short lease-based claims; no transaction held during handlers                                                      | Works with pools, PgBouncer and ORM transaction timeouts     |
| You wrote the `INSERT INTO events` yourself                                | `outbox.publish(tx, type, data)` validates and inserts                                                             | Typed, schema-validated writes                               |
| `maxErrors` per event                                                      | `retry.maxAttempts` per handler                                                                                    | Handlers fail independently                                  |
| `maxEventConcurrency`, `maxHandlerConcurrency`, `maxQueuedEvents`          | `concurrency` (per processor) plus per-handler `concurrency`, `perKey`, `rateLimit` enforced across all processors | Limits hold when scaled horizontally                         |
| `onEventMaxErrorsReached({ event, txClient })`                             | `onDeliveryDead({ event, handler, error, publish, tx })`                                                           | Per handler; `publish` is typed                              |
| `createProcessorClient` (`txob/pg`, `txob/mongodb`)                        | `createPgStore` (`txob/pg`), `createMongoStore` (`txob/mongodb`), `createMemoryStore` (`txob/memory`)              | New store interface                                          |
| `createWakeupEmitter`                                                      | Postgres: `migrate()` creates the triggers, `createPgWakeupEmitter` listens. MongoDB: `createMongoWakeupEmitter`   | Schema setup happens in one place                            |

## Steps

1. **Create the new tables** with `migrate(pool)`, or add `getMigrationSql()` to your migrations. They live next to your old `events` table.

2. **Switch writers** to `outbox.publish(tx, type, data, { correlation_id })`. `tx` is the connection your transaction runs on (e.g. a `pg.PoolClient` after `BEGIN`).

3. **Update the processor:**

   ```diff
   - new EventProcessor({
   -   client: createProcessorClient({ querier: client, eventSchemas }),
   -   handlerMap,
   -   maxErrors: 5,
   -   maxEventConcurrency: 20,
   -   onEventMaxErrorsReached: async ({ event, txClient }) => { ... },
   - })
   + createEventProcessor({
   +   store: createPgStore({ pool }),
   +   eventSchemas,
   +   handlerMap,
   +   handlerDefaults: { retry: { maxAttempts: 5 } },
   +   concurrency: 20,
   +   onDeliveryDead: async ({ event, handler, publish }) => { ... },
   + })
   ```

   Handler functions keep the same signature `(event, { signal })` and gain `attempt` and `handler` in the context. Event fields: `timestamp` is now `created_at`; `handler_results`, `errors`, `backoff_until` and `processed_at` are gone from the event (state lives on deliveries).

   `timeoutMs` (new) aborts the handler's `signal`; honoring it is up to the handler.

   Custom `backoff` now returns a delay in ms (or a `Date`) and receives `{ attempt, error, event, handler }`.

   **MongoDB:** `createProcessorClient({ mongo, db })` becomes `createMongoStore({ client, db })`; run `migrate({ client, db })` once to create indexes. Publish with `outbox.publish(session, ...)` inside `session.withTransaction`. New collections are `txob_events` and `txob_deliveries` (plus `txob_locks` and `txob_rate_limit_claims`).

4. **Drain the old table.** Keep a 0.4 processor running against `events` until it has no unprocessed rows, then stop it. New events go to `txob_events` from step 2 onward.

   ```sql
   SELECT count(*) FROM events WHERE processed_at IS NULL;
   -- MongoDB: db.events.countDocuments({ processed_at: null })
   ```

   Alternatively, copy unprocessed events across and let 0.5 deliver them. Handlers that already succeeded under 0.4 will run again, so this relies on idempotent handlers:

   ```sql
   INSERT INTO txob_events (id, type, data, correlation_id, created_at)
   SELECT id::text, type, data, correlation_id::text, timestamp FROM events WHERE processed_at IS NULL
   ON CONFLICT DO NOTHING;
   ```

5. **Requirements:** Node.js 20.3+, and Postgres 14+ or a MongoDB replica set.
