import { DynamoDBClient } from "@aws-sdk/client-dynamodb";
import type { StandardSchemaV1 } from "@standard-schema/spec";

/** Minimal Standard Schema for tests; `check` returns an error message or undefined. */
export const schema = <T extends Record<string, unknown>>(
  check: (value: Record<string, unknown>) => string | undefined = () =>
    undefined,
): StandardSchemaV1<T, T> => ({
  "~standard": {
    version: 1,
    vendor: "test",
    validate: (value) => {
      if (typeof value !== "object" || value === null) {
        return { issues: [{ message: "expected object" }] };
      }
      const message = check(value as Record<string, unknown>);
      return message ? { issues: [{ message }] } : { value: value as T };
    },
  },
});

/** Standard Schema whose output differs from its input, like zod's `.transform()`. */
export const transformSchema = <TInput, TOutput>(
  parse: (value: Record<string, unknown>) => TOutput | string,
): StandardSchemaV1<TInput, TOutput> => ({
  "~standard": {
    version: 1,
    vendor: "test",
    validate: (value) => {
      if (typeof value !== "object" || value === null) {
        return { issues: [{ message: "expected object" }] };
      }
      const result = parse(value as Record<string, unknown>);
      return typeof result === "string"
        ? { issues: [{ message: result }] }
        : { value: result };
    },
  },
});

/** Like `z.object({ at: z.date() })`: only a `Date` passes. */
export const dateSchema = transformSchema<{ at: Date }, { at: Date }>((v) =>
  v.at instanceof Date ? { at: v.at } : "expected date",
);

/** Like `z.object({ at: z.coerce.date() })`: an ISO string or a `Date` becomes a `Date`. */
export const coercedDateSchema = transformSchema<
  { at: Date | string },
  { at: Date }
>((v) => {
  const at = new Date(v.at as string);
  return Number.isNaN(at.getTime()) ? "expected date" : { at };
});

/** Like `z.object({ name: z.string().transform((s) => `${s}!`) })`. */
export const shoutSchema = transformSchema<{ name: string }, { name: string }>(
  (v) =>
    typeof v.name === "string" ? { name: `${v.name}!` } : "expected name",
);

/** Like `z.object({ cents: z.string().transform(Number) })`: the output isn't valid input. */
export const centsSchema = transformSchema<
  { cents: string },
  { cents: number }
>((v) =>
  typeof v.cents === "string" ? { cents: Number(v.cents) } : "expected cents",
);

export const waitFor = async (
  predicate: () => boolean | Promise<boolean>,
  { timeoutMs = 5_000, intervalMs = 10 } = {},
): Promise<void> => {
  const deadline = Date.now() + timeoutMs;
  for (;;) {
    if (await predicate()) return;
    if (Date.now() > deadline) throw new Error("waitFor timed out");
    await new Promise((resolve) => setTimeout(resolve, intervalMs));
  }
};

export const delay = (ms: number) =>
  new Promise((resolve) => setTimeout(resolve, ms));

export const silentLogger = {
  debug: () => {},
  info: () => {},
  warn: () => {},
  error: () => {},
};

/** A client for DynamoDB Local at TXOB_TEST_DYNAMODB_URL. */
export const createDynamoTestClient = () =>
  new DynamoDBClient({
    endpoint: process.env.TXOB_TEST_DYNAMODB_URL,
    region: "local",
    credentials: { accessKeyId: "local", secretAccessKey: "local" },
  });

/** Blocks the event loop, like a long synchronous computation in a handler. */
export const busyWait = (ms: number) => {
  const until = Date.now() + ms;
  while (Date.now() < until) {
    // spin
  }
};
