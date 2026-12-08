import { plainData } from "../lease-renewal.js";

/**
 * Connection settings for the lease renewal worker's own connection: `pg.Pool` config
 * (`connectionString`, `host`, `user`, `password`, `ssl`, ...). Plain data only, since it is sent
 * to a worker thread. The worker connects with `pg`, or postgres.js if `pg` isn't installed.
 */
export type PgLeaseRenewalConfig = {
  connectionString?: string;
  host?: string;
  port?: number;
  user?: string;
  password?: string;
  database?: string;
  ssl?: unknown;
  [option: string]: unknown;
};

/** How the lease renewal worker connects: the app's own driver, configured like its client. */
export type PgLeaseRenewalConnection =
  /** `pg.Pool` config. */
  | { driver: "pg"; config: Record<string, unknown> }
  /** postgres.js options. */
  | { driver: "postgres"; options: Record<string, unknown> }
  /** `pg.Pool`-style config, for whichever driver is installed. */
  | { driver: "auto"; config: Record<string, unknown> };

const plain = (value: unknown) =>
  (plainData(value) ?? {}) as Record<string, unknown>;

const hasConnectionDetails = (config: Record<string, unknown>) =>
  Object.keys(config).length > 0;

/** From a `pg.Pool` or `pg.Client` (or a driver with the same shape). */
export const pgPoolConnection = (
  pool: unknown,
): PgLeaseRenewalConnection | string => {
  const p = pool as {
    options?: Record<string, unknown>;
    connectionParameters?: Record<string, unknown>;
  };
  const source = p?.options ?? p?.connectionParameters;
  if (!source || typeof source !== "object") {
    return "the pool doesn't expose its connection settings (expected a pg.Pool or pg.Client)";
  }
  if (typeof source.password === "function") {
    return "the pool's password is a function, which can't be sent to a worker thread";
  }
  const config = plain(source);
  if (!hasConnectionDetails(config)) {
    return "the pool doesn't expose its connection settings";
  }
  return { driver: "pg", config };
};

/** From a postgres.js `sql` instance. */
export const postgresJsConnection = (
  sql: unknown,
): PgLeaseRenewalConnection | string => {
  const options = (sql as { options?: Record<string, any> })?.options;
  if (!options || typeof options !== "object") {
    return "the postgres.js client doesn't expose its options";
  }
  if (typeof options.pass === "function") {
    return "the postgres.js password is a function, which can't be sent to a worker thread";
  }
  return {
    driver: "postgres",
    options: plain({
      host: options.host,
      port: options.port,
      path: options.path,
      database: options.database,
      user: options.user,
      pass: options.pass,
      ssl: options.ssl,
      connection: options.connection,
      connect_timeout: options.connect_timeout,
      keep_alive: options.keep_alive,
      target_session_attrs: options.target_session_attrs,
    }),
  };
};

const isPostgresJs = (client: any): boolean =>
  typeof client === "function" &&
  typeof client.unsafe === "function" &&
  typeof client.options === "object";

/** From whatever a Drizzle database wraps: node-postgres or postgres.js. */
export const drizzleConnection = (
  db: unknown,
): PgLeaseRenewalConnection | string => {
  const client = (db as { $client?: unknown })?.$client;
  if (client === undefined) {
    return "the Drizzle database doesn't expose its client ($client)";
  }
  if (isPostgresJs(client)) return postgresJsConnection(client);
  return pgPoolConnection(client);
};

/** From a Prisma Client's driver adapter (`@prisma/adapter-pg`). */
export const prismaConnection = (
  prisma: unknown,
): PgLeaseRenewalConnection | string => {
  const p = prisma as any;
  const adapter =
    p?._engineConfig?.adapter ?? p?._originalClient?._engineConfig?.adapter;
  if (!adapter) {
    return "the Prisma Client has no driver adapter (@prisma/adapter-pg) to read connection settings from";
  }
  if (adapter.externalPool) return pgPoolConnection(adapter.externalPool);
  if (typeof adapter.config === "string") {
    return { driver: "pg", config: { connectionString: adapter.config } };
  }
  if (adapter.config && typeof adapter.config === "object") {
    if (typeof adapter.config.options === "object" && adapter.config.query) {
      return pgPoolConnection(adapter.config); // a pg.Pool given as config
    }
    return { driver: "pg", config: plain(adapter.config) };
  }
  return "the Prisma driver adapter doesn't expose its connection settings";
};

/** From a Sequelize instance using the postgres dialect. */
export const sequelizeConnection = (
  sequelize: unknown,
): PgLeaseRenewalConnection | string => {
  const s = sequelize as {
    config?: Record<string, any>;
    options?: Record<string, any>;
  };
  if (!s?.config) return "the Sequelize instance doesn't expose its config";
  const { database, username, password, host, port } = s.config;
  return {
    driver: "pg",
    config: plain({
      ...(s.options?.dialectOptions ?? {}),
      host,
      port: port === undefined ? undefined : Number(port),
      user: username,
      password,
      database,
    }),
  };
};

/** From a Knex instance using the `pg` client. */
export const knexConnection = (
  knex: unknown,
): PgLeaseRenewalConnection | string => {
  const client = (knex as { client?: any })?.client;
  if (typeof client?.config?.connection === "function") {
    return "the Knex connection is a function, which can't be sent to a worker thread";
  }
  const settings = client?.connectionSettings ?? client?.config?.connection;
  if (typeof settings === "string") {
    return { driver: "pg", config: { connectionString: settings } };
  }
  if (!settings || typeof settings !== "object") {
    return "the Knex instance doesn't expose its connection settings";
  }
  // Knex keeps the password non-enumerable
  return {
    driver: "pg",
    config: plain({ ...settings, password: settings.password }),
  };
};

/** From a TypeORM Postgres `DataSource`. */
export const typeormConnection = (
  dataSource: unknown,
): PgLeaseRenewalConnection | string => {
  const options = (dataSource as { options?: Record<string, any> })?.options;
  if (!options) return "the DataSource doesn't expose its options";
  if (typeof options.password === "function") {
    return "the DataSource password is a function, which can't be sent to a worker thread";
  }
  return {
    driver: "pg",
    config: plain({
      ...(options.extra ?? {}),
      connectionString: options.url,
      host: options.host,
      port: options.port,
      user: options.username,
      password: options.password,
      database: options.database,
      ssl: options.ssl,
    }),
  };
};
