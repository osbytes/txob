import type { StandardSchemaV1 } from "@standard-schema/spec";

/**
 * The package ships ESM and CommonJS builds. When both load in one process (an ESM app with a
 * CommonJS dependency that also imports txob), each has its own copy of these classes, and a
 * plain `instanceof` fails across them: a handler throwing the CommonJS
 * `ErrorUnprocessableEventHandler` would be retried by the ESM processor. Brand each class with a
 * registered symbol so `instanceof` recognizes instances from either copy. Subclasses keep the
 * default `instanceof`.
 */
const brand = (cls: abstract new (...args: never[]) => Error, name: string) => {
  const key = Symbol.for(`txob.${name}`);
  Object.defineProperty(cls.prototype, key, { value: true });
  Object.defineProperty(cls, Symbol.hasInstance, {
    value: function (this: unknown, value: unknown): boolean {
      if (this !== cls) {
        return Function.prototype[Symbol.hasInstance].call(this, value);
      }
      return (
        typeof value === "object" &&
        value !== null &&
        (value as Record<symbol, unknown>)[key] === true
      );
    },
  });
};

/**
 * TxOBError can be thrown by an event handler to indicate that the delivery should be retried.
 * It allows handlers to specify a custom backoff time via the `backoffUntil` property.
 *
 * The later of `backoffUntil` and the handler's configured backoff is used.
 *
 * @example
 * ```typescript
 * throw new TxOBError("Rate limit exceeded", {
 *   backoffUntil: new Date(Date.now() + 60000) // Retry after 1 minute
 * });
 * ```
 */
export class TxOBError extends Error {
  /**
   * Optional date indicating when the delivery should be retried.
   */
  backoffUntil?: Date;

  constructor(
    message: string,
    options: { cause?: unknown; backoffUntil?: Date } = {},
  ) {
    super(message, { cause: options.cause });
    this.name = "TxOBError";
    this.backoffUntil = options.backoffUntil;
  }
}

/**
 * ErrorUnprocessableEventHandler can be thrown by an event handler to indicate that retrying will not help.
 * The delivery is marked dead immediately and `onDeliveryDead` is called.
 */
export class ErrorUnprocessableEventHandler extends Error {
  error: Error;

  constructor(error: Error) {
    super(`unprocessable event handler: ${error.message}`, { cause: error });
    this.name = "ErrorUnprocessableEventHandler";
    this.error = error;
  }
}

/**
 * Thrown by `publish` when event data does not satisfy the event type's schema.
 */
export class TxOBValidationError extends Error {
  issues: ReadonlyArray<StandardSchemaV1.Issue>;

  constructor(
    eventType: string,
    issues: ReadonlyArray<StandardSchemaV1.Issue>,
    opts: {
      /** The data passes the schema as given, but not in the form the store keeps it in. */
      stored?: boolean;
    } = {},
  ) {
    const messages = issues.map((issue) => issue.message).join("; ");
    super(
      opts.stored
        ? `invalid data for event type '${eventType}' as stored: ${messages}. The data passes the schema as given but not once the store has serialized it (e.g. a Date read back from JSON is a string); use a schema that also accepts the stored form, such as z.coerce.date()`
        : `invalid data for event type '${eventType}': ${messages}`,
    );
    this.name = "TxOBValidationError";
    this.issues = issues;
  }
}

/**
 * Thrown (and recorded on the delivery) when a handler exceeds its `timeoutMs`.
 */
export class TxOBTimeoutError extends Error {
  constructor(timeoutMs: number) {
    super(`handler timed out after ${timeoutMs}ms`);
    this.name = "TxOBTimeoutError";
  }
}

/**
 * Recorded on a delivery whose attempt lost its lease while the handler ran, so its result was
 * discarded. Also the reason the handler's `signal` is aborted with when the lease is lost.
 *
 * The usual cause is a handler that blocks the event loop for longer than `leaseMs` (e.g. a long
 * synchronous computation), which keeps the processor's renewal timer from running. Renew leases
 * from a worker thread (the processor's `leaseRenewal`, on by default) or make the handler yield.
 */
export class TxOBLeaseLostError extends Error {
  /** How long the handler had been running when its result was discarded, if known. */
  handlerDurationMs?: number;

  constructor(opts: { handlerDurationMs?: number; leaseMs?: number } = {}) {
    const ran =
      opts.handlerDurationMs !== undefined
        ? ` after the handler ran for ${opts.handlerDurationMs}ms`
        : "";
    const lease =
      opts.leaseMs !== undefined ? ` (leaseMs: ${opts.leaseMs})` : "";
    super(
      `delivery lease lost${ran}${lease}; the attempt's result was discarded. If the handler blocks the event loop, keep the processor's leaseRenewal set to "worker" with a store that supports it`,
    );
    // The abort reason has been named this since before the class was exported
    this.name = "LeaseLostError";
    this.handlerDurationMs = opts.handlerDurationMs;
  }
}

brand(TxOBError, "TxOBError");
brand(TxOBLeaseLostError, "TxOBLeaseLostError");
brand(ErrorUnprocessableEventHandler, "ErrorUnprocessableEventHandler");
brand(TxOBValidationError, "TxOBValidationError");
brand(TxOBTimeoutError, "TxOBTimeoutError");
