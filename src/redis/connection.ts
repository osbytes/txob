import { plainData } from "../lease-renewal.js";

/** Settings for the lease renewal worker's own Redis connection. Plain data only. */
export type RedisLeaseRenewalConfig = {
  /** e.g. `redis://user:pass@host:6379/0`. */
  url?: string;
  /** Client options for the library the app uses (ioredis/iovalkey or node-redis). */
  options?: Record<string, unknown>;
};

/** How the lease renewal worker connects: the app's own library, configured like its client. */
export type RedisLeaseRenewalConnection = {
  library: "ioredis" | "node-redis";
  url?: string;
  options: Record<string, unknown>;
  /** Startup/root nodes of a cluster client. */
  cluster?: unknown[];
};

const plain = (value: unknown) =>
  (plainData(value) ?? {}) as Record<string, unknown>;

const libraryOf = (client: any): "ioredis" | "node-redis" | undefined =>
  typeof client?.call === "function"
    ? "ioredis"
    : typeof client?.sendCommand === "function"
      ? "node-redis"
      : undefined;

/** Reads the connection settings off an ioredis/iovalkey or node-redis client. */
export const redisConnection = (
  client: unknown,
  override?: RedisLeaseRenewalConfig,
): RedisLeaseRenewalConnection | string => {
  const c = client as any;
  const library = libraryOf(c);
  if (!library) return "unrecognized Redis client";
  if (override) {
    return { library, url: override.url, options: plain(override.options) };
  }
  if (library === "ioredis") {
    if (c.isCluster) {
      return {
        library,
        cluster: plainData(c.startupNodes) as unknown[],
        options: plain(c.options),
      };
    }
    if (!c.options) return "the ioredis client doesn't expose its options";
    if (typeof c.options.password === "function") {
      return "the Redis password is a function, which can't be sent to a worker thread";
    }
    return { library, options: plain(c.options) };
  }
  const options = c.options ?? c._options;
  if (!options) return "the node-redis client doesn't expose its options";
  if (Array.isArray(options.rootNodes)) {
    return {
      library,
      cluster: plainData(options.rootNodes) as unknown[],
      options: plain({ ...options, rootNodes: undefined, modules: undefined }),
    };
  }
  if (typeof options.credentialsProvider === "object") {
    return "the node-redis client uses a credentials provider, which can't be sent to a worker thread";
  }
  // `modules` holds command definitions (functions); the worker's client brings its own
  return { library, options: plain({ ...options, modules: undefined }) };
};
