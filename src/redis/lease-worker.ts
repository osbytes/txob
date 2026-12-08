/**
 * Loaded in the processor's lease renewal worker thread (see `TxOBStore.workerLeaseRenewal`):
 * opens its own client with the app's Redis library and renews leases with the store's own
 * `extendLeases`.
 */
import type { RedisLeaseRenewalConnection } from "./connection.js";
import { createRedisStore } from "./store.js";

type Options = { prefix?: string; connection: RedisLeaseRenewalConnection };

const importFirst = async (names: string[]): Promise<any> => {
  let lastError: unknown;
  for (const name of names) {
    try {
      const mod: any = await import(name);
      return mod;
    } catch (error) {
      lastError = error;
    }
  }
  throw lastError;
};

const connect = async (
  connection: RedisLeaseRenewalConnection,
): Promise<{ client: any; close: () => Promise<void> }> => {
  if (connection.library === "ioredis") {
    const mod = await importFirst(["ioredis", "iovalkey"]);
    const Redis = mod.default ?? mod.Redis ?? mod;
    const options = { ...connection.options, lazyConnect: false };
    const client =
      connection.cluster !== undefined
        ? new (mod.Cluster ?? Redis.Cluster)(connection.cluster, options)
        : connection.url !== undefined
          ? new Redis(connection.url, options)
          : new Redis(options);
    client.on("error", () => {});
    return {
      client,
      close: async () => {
        await client.quit().catch(() => client.disconnect());
      },
    };
  }
  const mod = await importFirst(["redis", "@redis/client"]);
  const options = {
    ...connection.options,
    ...(connection.url !== undefined ? { url: connection.url } : {}),
  };
  const client =
    connection.cluster !== undefined
      ? mod.createCluster({ ...options, rootNodes: connection.cluster })
      : mod.createClient(options);
  client.on("error", () => {});
  await client.connect();
  return {
    client,
    close: async () => {
      await (typeof client.close === "function"
        ? client.close()
        : client.quit());
    },
  };
};

export const createLeaseRenewer = async (options: Options) => {
  const { client, close } = await connect(options.connection);
  const store = createRedisStore({
    client,
    prefix: options.prefix,
    leaseRenewal: false,
  });
  try {
    // Fail now, so the processor falls back to renewing on the main thread
    await store.extendLeases([], { leaseMs: 1 });
    await (typeof client.call === "function"
      ? client.call("PING")
      : client.sendCommand(["PING"]));
  } catch (error) {
    await close().catch(() => {});
    throw error;
  }
  return { extendLeases: store.extendLeases, close };
};
