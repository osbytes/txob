/**
 * Loaded in the processor's lease renewal worker thread (see `TxOBStore.workerLeaseRenewal`):
 * opens one connection with the app's Postgres driver and renews leases with the store's own
 * `extendLeases`.
 */
import type { PgLeaseRenewalConnection } from "./connection.js";
import { postgresAdapter } from "./postgres.js";
import { createPgStore, pgPoolAdapter, type PgAdapter } from "./store.js";

type Options = {
  schema?: string;
  tablePrefix?: string;
  connection: PgLeaseRenewalConnection;
};

const importPg = async () => {
  const pg: any = await import("pg");
  return (pg.default ?? pg).Pool;
};

const importPostgres = async () => {
  const mod: any = await import("postgres");
  return mod.default ?? mod;
};

/** pg.Pool-style config as postgres.js options. */
const toPostgresOptions = (config: Record<string, any>) => {
  const { connectionString, password, ...rest } = config;
  return {
    url: connectionString as string | undefined,
    options: { ...rest, ...(password !== undefined ? { pass: password } : {}) },
  };
};

const connect = async (
  connection: PgLeaseRenewalConnection,
): Promise<{ adapter: PgAdapter<unknown>; close: () => Promise<void> }> => {
  let driver = connection.driver;
  if (driver === "auto") {
    driver = await importPg().then(
      () => "pg" as const,
      () => "postgres" as const,
    );
  }
  if (driver === "pg") {
    const Pool = await importPg();
    const config =
      connection.driver === "postgres" ? connection.options : connection.config;
    const pool = new Pool({ ...config, max: 1, min: 0 });
    // An idle connection dropping must not crash the worker; the next query reconnects
    pool.on("error", () => {});
    return {
      adapter: pgPoolAdapter(pool) as PgAdapter<unknown>,
      close: () => pool.end(),
    };
  }
  const postgres = await importPostgres();
  const { url, options } =
    connection.driver === "postgres"
      ? { url: undefined, options: connection.options }
      : toPostgresOptions(connection.config);
  const opts = { ...options, max: 1, onnotice: () => {} };
  const sql = url ? postgres(url, opts) : postgres(opts);
  return {
    adapter: postgresAdapter(sql) as PgAdapter<unknown>,
    close: () => sql.end(),
  };
};

export const createLeaseRenewer = async (options: Options) => {
  const { adapter, close } = await connect(options.connection);
  try {
    // Fail now, so the processor falls back to renewing on the main thread, rather than at
    // every renewal
    await adapter.query("SELECT 1", []);
  } catch (error) {
    await close().catch(() => {});
    throw error;
  }
  const store = createPgStore({
    adapter,
    schema: options.schema,
    tablePrefix: options.tablePrefix,
    leaseRenewal: false,
  });
  return { extendLeases: store.extendLeases, close };
};
