/**
 * Loaded in the processor's lease renewal worker thread (see `TxOBStore.workerLeaseRenewal`):
 * creates its own DynamoDB client and renews leases with the store's own `extendLeases`.
 */
import { DynamoDBClient } from "@aws-sdk/client-dynamodb";
import { DynamoDBDocumentClient, GetCommand } from "@aws-sdk/lib-dynamodb";
import type { DynamoLeaseRenewalConfig } from "./connection.js";
import { defaultTableName } from "./schema.js";
import { createDynamoStore } from "./store.js";

type Options = { tableName?: string; connection: DynamoLeaseRenewalConfig };

export const createLeaseRenewer = async (options: Options) => {
  // Without explicit credentials the SDK's default chain applies, as in the main thread
  const client = new DynamoDBClient(options.connection);
  try {
    // Fail now, so the processor falls back to renewing on the main thread
    await DynamoDBDocumentClient.from(client).send(
      new GetCommand({
        TableName: options.tableName ?? defaultTableName,
        Key: { pk: "txob#lease-renewal-check" },
      }),
    );
  } catch (error) {
    client.destroy();
    throw error;
  }
  const store = createDynamoStore({
    client,
    tableName: options.tableName,
    leaseRenewal: false,
  });
  return {
    extendLeases: store.extendLeases,
    close: async () => client.destroy(),
  };
};
