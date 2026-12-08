import { plainData } from "../lease-renewal.js";

/** Settings for the lease renewal worker's own MongoClient. Plain data only. */
export type MongoLeaseRenewalConfig = {
  url: string;
  /** MongoClient options (e.g. `auth`, `tls`, `tlsCAFile`). */
  options?: Record<string, unknown>;
};

/**
 * Client options worth carrying over that the connection string may not hold. Topology options
 * (replicaSet, directConnection, loadBalanced, ...) come with the connection string.
 */
const carried = [
  "authSource",
  "authMechanism",
  "authMechanismProperties",
  "tls",
  "tlsCAFile",
  "tlsCertificateKeyFile",
  "tlsCertificateKeyFilePassword",
  "tlsAllowInvalidCertificates",
  "tlsAllowInvalidHostnames",
  "tlsInsecure",
  "ca",
  "cert",
  "key",
  "passphrase",
] as const;

/** Reads the connection string and options off a MongoClient. */
export const mongoConnection = (
  client: unknown,
): MongoLeaseRenewalConfig | string => {
  const c = client as {
    s?: { url?: string };
    options?: Record<string, any>;
  };
  const url = c?.s?.url;
  if (typeof url !== "string") {
    return "the MongoClient doesn't expose its connection string";
  }
  const options: Record<string, unknown> = {};
  for (const key of carried) {
    if (c.options?.[key] !== undefined) options[key] = c.options[key];
  }
  const credentials = c.options?.credentials;
  if (credentials?.username !== undefined && credentials.username !== "") {
    options.auth = {
      username: credentials.username,
      password: credentials.password,
    };
    options.authSource ??= credentials.source;
  }
  if (typeof c.options?.serverApi === "object") {
    options.serverApi = c.options.serverApi;
  }
  return { url, options: plainData(options) as Record<string, unknown> };
};
