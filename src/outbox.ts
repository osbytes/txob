import { randomUUID } from "node:crypto";
import type { StandardSchemaV1 } from "@standard-schema/spec";
import { normalizeDefer, resolveDefer } from "./defer.js";
import { TxOBValidationError } from "./error.js";
import type { TxOBStore } from "./store.js";
import type {
  TxOBDefer,
  TxOBEvent,
  TxOBEventData,
  TxOBEventSchemaMap,
  TxOBEventTypeOf,
  TxOBSchemaInput,
  TxOBSchemaOutput,
} from "./types.js";

export type TxOBPublishOpts = {
  /** Defaults to a random UUID. */
  id?: string;
  correlation_id?: string | null;
  /**
   * Delay every delivery of this event, overriding the handlers' `defer`. Resolved now into
   * `event.defer_until`; `delayMs` counts from publish time (`created_at`).
   */
  defer?: TxOBDefer | null;
};

export type TxOBPublish<TEventSchemas extends TxOBEventSchemaMap, TTx> = <
  TType extends TxOBEventTypeOf<TEventSchemas>,
>(
  tx: TTx,
  type: TType,
  data: TxOBSchemaInput<TEventSchemas[TType]>,
  opts?: TxOBPublishOpts,
) => Promise<TxOBEvent<TType, TxOBSchemaOutput<TEventSchemas[TType]>>>;

/** `publish` with the transaction already bound. */
export type TxOBBoundPublish<TEventSchemas extends TxOBEventSchemaMap> = <
  TType extends TxOBEventTypeOf<TEventSchemas>,
>(
  type: TType,
  data: TxOBSchemaInput<TEventSchemas[TType]>,
  opts?: TxOBPublishOpts,
) => Promise<TxOBEvent<TType, TxOBSchemaOutput<TEventSchemas[TType]>>>;

export type TxOBOutbox<TEventSchemas extends TxOBEventSchemaMap, TTx> = {
  publish: TxOBPublish<TEventSchemas, TTx>;
};

export const validateEventData = async <TSchema extends StandardSchemaV1>(
  eventType: string,
  schema: TSchema,
  data: unknown,
): Promise<StandardSchemaV1.InferOutput<TSchema>> => {
  let result = schema["~standard"].validate(data);
  if (result instanceof Promise) result = await result;
  if (result.issues) {
    throw new TxOBValidationError(eventType, result.issues);
  }
  return result.value;
};

/**
 * Validates data in the form the store will hand it back to the processor, so data that only
 * fails once stored is rejected at publish rather than dead-lettered at delivery.
 */
const validateStoredEventData = async <TSchema extends StandardSchemaV1>(
  eventType: string,
  schema: TSchema,
  data: unknown,
  stored: unknown,
): Promise<StandardSchemaV1.InferOutput<TSchema>> => {
  try {
    return await validateEventData(eventType, schema, stored);
  } catch (error) {
    if (stored !== data && error instanceof TxOBValidationError) {
      let asGiven = schema["~standard"].validate(data);
      if (asGiven instanceof Promise) asGiven = await asGiven;
      if (!asGiven.issues) {
        throw new TxOBValidationError(eventType, error.issues, {
          stored: true,
        });
      }
    }
    throw error;
  }
};

/**
 * Creates a typed outbox writer. `publish` validates the event data against its schema and
 * inserts the event using the caller's transaction so it commits atomically with business data.
 *
 * The data is stored as given (the schema's input) and parsed again at delivery, so handlers
 * get the schema's output and transforms run once per delivery. It is validated in the form the
 * store keeps it in: data that doesn't survive storage (e.g. a `Date` under `z.date()` in a JSON
 * store) is rejected here.
 *
 * @example
 * ```typescript
 * const outbox = createOutbox({ eventSchemas, store });
 * await withTransaction(async (tx) => {
 *   await createUser(tx, user);
 *   await outbox.publish(tx, "UserCreated", { userId: user.id });
 * });
 * ```
 */
export const createOutbox = <
  const TEventSchemas extends TxOBEventSchemaMap,
  TTx,
>(opts: {
  eventSchemas: TEventSchemas;
  store: Pick<TxOBStore<TTx>, "insertEvent" | "roundTripData">;
}): TxOBOutbox<TEventSchemas, TTx> => {
  const { eventSchemas, store } = opts;

  const publish: TxOBPublish<TEventSchemas, TTx> = async (
    tx,
    type,
    data,
    publishOpts,
  ) => {
    const schema = eventSchemas[type];
    if (!schema) {
      throw new Error(`unknown event type '${type}'`);
    }
    const created_at = new Date();
    const stored = store.roundTripData ? store.roundTripData(data) : data;
    const event: TxOBEvent<
      typeof type,
      TxOBSchemaOutput<TEventSchemas[typeof type]>
    > = {
      id: publishOpts?.id ?? randomUUID(),
      type,
      data: (await validateStoredEventData(
        type,
        schema,
        data,
        stored,
      )) as TxOBSchemaOutput<TEventSchemas[typeof type]>,
      correlation_id: publishOpts?.correlation_id ?? null,
      created_at,
      defer_until: resolveDefer(
        normalizeDefer(publishOpts?.defer ?? null, `publish('${type}')`),
        { created_at },
      ),
    };
    // The input is stored, not the output: the processor parses it again at delivery, and
    // parsing an output can fail (a transform's output needn't be valid input) or apply a
    // transform twice
    await store.insertEvent(tx, { ...event, data: stored as TxOBEventData });
    return event;
  };

  return { publish };
};
