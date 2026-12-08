import { plainData } from "../lease-renewal.js";

/** Settings for the lease renewal worker's own DynamoDB client. Plain data only. */
export type DynamoLeaseRenewalConfig = {
  region?: string;
  endpoint?: string;
  /**
   * Static credentials. Omit to use the SDK's default credential chain (environment, shared
   * config, SSO, container or instance role), as the main thread's client usually does.
   */
  credentials?: {
    accessKeyId: string;
    secretAccessKey: string;
    sessionToken?: string;
  };
};

type ClientConfig = {
  region?: () => Promise<string>;
  endpoint?: () => Promise<{
    protocol: string;
    hostname: string;
    port?: number;
    path?: string;
  }>;
  isCustomEndpoint?: boolean;
  credentials?: () => Promise<{
    accessKeyId: string;
    secretAccessKey: string;
    sessionToken?: string;
    expiration?: Date;
  }>;
};

/** Reads region, endpoint and static credentials off a DynamoDB (Document) client. */
export const dynamoConnection = async (
  client: unknown,
): Promise<DynamoLeaseRenewalConfig | string> => {
  const config = (client as { config?: ClientConfig })?.config;
  if (!config?.region) return "the DynamoDB client doesn't expose its config";
  const out: DynamoLeaseRenewalConfig = { region: await config.region() };
  if (config.isCustomEndpoint && config.endpoint) {
    const { protocol, hostname, port, path } = await config.endpoint();
    out.endpoint = `${protocol}//${hostname}${port ? `:${port}` : ""}${path ?? ""}`;
  }
  try {
    const credentials = await config.credentials?.();
    // Credentials that expire are refreshed by the default chain in the worker; static ones
    // (given to the client directly, e.g. for DynamoDB Local) are passed on
    if (credentials && !credentials.expiration) {
      out.credentials = {
        accessKeyId: credentials.accessKeyId,
        secretAccessKey: credentials.secretAccessKey,
        ...(credentials.sessionToken
          ? { sessionToken: credentials.sessionToken }
          : {}),
      };
    }
  } catch {
    // Resolved by the worker's default chain instead
  }
  return plainData(out) as DynamoLeaseRenewalConfig;
};
