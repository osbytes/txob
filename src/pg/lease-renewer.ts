/**
 * Postgres lease renewer for the processor's `leaseRenewer` option. Runs in a worker thread with
 * its own `pg` pool, so leases stay renewed while a handler blocks the main thread.
 *
 * This module is loaded on its own in the worker: keep it free of runtime imports from the rest
 * of the package (type imports are fine).
 */
import type {
  TxOBLeaseRef,
  TxOBLeaseRenewer,
  TxOBLeaseRenewerSpec,
} from "../lease-renewer.js";

export type PgLeaseRenewerOptions = {
  /** Postgres schema of txob's tables. Must match the store's. Default: unqualified. */
  schema?: string;
  /** Prefix of txob's table names. Must match the store's. Default: "txob_". */
  tablePrefix?: string;
  /** Connection string for the renewer's own connection. */
  connectionString?: string;
  /**
   * Other `pg.Pool` options (e.g. `ssl`, `host`, `user`). Sent to the worker thread, so plain
   * data only: no functions or class instances other than Buffers. `max` defaults to 1.
   */
  pool?: Record<string, unknown>;
};

// Same quoting as `schema.ts` (not imported, see above)
const quote = (name: string) => `"${name.replace(/"/g, '""')}"`;

/** The `extendLeases` statement for a deliveries table. Also used by `createPgStore`. */
export const pgExtendLeasesSql = (deliveries: string): string => `
UPDATE ${deliveries} d SET run_after = now() + ($4::float8 * interval '1 millisecond')
FROM unnest($1::text[], $2::text[], $3::uuid[]) AS l (event_id, handler, lease_token)
WHERE d.event_id = l.event_id AND d.handler = l.handler AND d.lease_token = l.lease_token
RETURNING d.lease_token`;

/** Factory loaded by the worker thread. Needs the `pg` package. */
export const createLeaseRenewer = async (
  opts: PgLeaseRenewerOptions = {},
): Promise<TxOBLeaseRenewer> => {
  const pg = await import("pg");
  const Pool = (pg.default ?? pg).Pool;
  const pool = new Pool({
    max: 1,
    ...opts.pool,
    ...(opts.connectionString !== undefined
      ? { connectionString: opts.connectionString }
      : {}),
  });
  // An idle connection dropping must not crash the worker; the next query reconnects
  pool.on("error", () => {});
  const table = `${opts.tablePrefix ?? "txob_"}deliveries`;
  const deliveries = opts.schema
    ? `${quote(opts.schema)}.${quote(table)}`
    : quote(table);
  const sql = pgExtendLeasesSql(deliveries);

  return {
    extendLeases: async (leases, { leaseMs }) => {
      if (leases.length === 0) return [];
      const { rows } = await pool.query(sql, [
        leases.map((l) => l.event_id),
        leases.map((l) => l.handler),
        leases.map((l) => l.lease_token),
        leaseMs,
      ]);
      // Match on the token: a stale and a current lease can share the same delivery key
      const extended = new Set(
        rows.map((r: { lease_token: string }) => r.lease_token),
      );
      return leases.filter((l: TxOBLeaseRef) => !extended.has(l.lease_token));
    },
    close: () => pool.end(),
  };
};

/**
 * `leaseRenewer` for the Postgres store: renews leases from a worker thread over its own
 * connection, so they stay renewed while a handler blocks the event loop.
 *
 * @example
 * ```typescript
 * createEventProcessor({
 *   store: createPgStore({ adapter: drizzleAdapter(db) }),
 *   leaseRenewer: pgLeaseRenewer({ connectionString: process.env.DATABASE_URL }),
 *   // ...
 * });
 * ```
 */
export const pgLeaseRenewer = (
  opts: PgLeaseRenewerOptions & {
    /**
     * Where the worker loads this module from. Default: `txob/pg/lease-renewer`, resolved from
     * the working directory; pass `import.meta.resolve("txob/pg/lease-renewer")` (ESM) or
     * `require.resolve("txob/pg/lease-renewer")` (CommonJS) if txob isn't resolvable from there.
     */
    module?: string | URL;
  } = {},
): TxOBLeaseRenewerSpec => {
  const { module, ...options } = opts;
  return {
    module: module ?? "txob/pg/lease-renewer",
    export: "createLeaseRenewer",
    options,
  };
};
