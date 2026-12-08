/**
 * Loaded in the processor's lease renewal worker thread (see `TxOBStore.workerLeaseRenewal`):
 * opens its own MongoClient and renews leases with the store's own `extendLeases`.
 */
import { MongoClient } from "mongodb";
import { createMongoStore } from "./store.js";

type Options = {
  db: string;
  collectionPrefix?: string;
  url: string;
  options?: Record<string, unknown>;
};

export const createLeaseRenewer = async (options: Options) => {
  const client = new MongoClient(options.url, {
    ...options.options,
    maxPoolSize: 1,
  });
  await client.connect();
  try {
    await client.db(options.db).command({ ping: 1 });
  } catch (error) {
    await client.close().catch(() => {});
    throw error;
  }
  const store = createMongoStore({
    client,
    db: options.db,
    collectionPrefix: options.collectionPrefix,
    leaseRenewal: false,
  });
  return { extendLeases: store.extendLeases, close: () => client.close() };
};
