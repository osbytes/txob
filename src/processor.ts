import { throttle } from "throttle-debounce";
import {
  ErrorUnprocessableEventHandler,
  TxOBError,
  TxOBLeaseLostError,
  TxOBTimeoutError,
  TxOBValidationError,
} from "./error.js";
import { normalizeDefer, resolveDefer } from "./defer.js";
import {
  compileHandlerMap,
  type CompiledHandler,
  type TxOBHandlerDefaults,
  type TxOBHandlerMap,
  type TxOBHandlerTuning,
  type TxOBHandlerTuningMap,
} from "./handlers.js";
import {
  createOutbox,
  validateEventData,
  type TxOBBoundPublish,
  type TxOBPublish,
} from "./outbox.js";
import { leaseKey, toLeaseRef, WorkerLeaseRenewer } from "./lease-renewal.js";
import { sleep } from "./sleep.js";
import {
  deliveryKey,
  eventMissingError,
  type TxOBHandlerSlot,
  type TxOBNewDelivery,
  type TxOBStore,
} from "./store.js";
import {
  createTelemetryInstruments,
  endTelemetrySpan,
  recordTelemetryCounter,
  recordTelemetryDuration,
  setTelemetrySpanAttributes,
  startTelemetrySpan,
  TxOBTelemetryAttributeKey,
  TxOBTelemetryDeliveryOutcome,
  TxOBTelemetryPollOutcome,
  TxOBTelemetrySpanName,
  type TxOBTelemetry,
  type TxOBTelemetryInstruments,
} from "./telemetry.js";
import type {
  Logger,
  TxOBDelivery,
  TxOBEvent,
  TxOBEventFromSchemas,
  TxOBEventSchemaMap,
  TxOBSerializedError,
  WakeupEmitter,
} from "./types.js";

export type TxOBDeliveryDeadContext<
  TEventSchemas extends TxOBEventSchemaMap,
  TTx,
> = {
  event: TxOBEventFromSchemas<TEventSchemas>;
  handler: string;
  attempts: number;
  error: unknown;
  /** Publish follow-up events in the same transaction that marks the delivery dead. */
  publish: TxOBBoundPublish<TEventSchemas>;
  /** The store transaction the delivery is being marked dead in. */
  tx: TTx;
};

export type CreateEventProcessorOpts<
  TEventSchemas extends TxOBEventSchemaMap,
  TTx,
  THandlerMap extends TxOBHandlerMap<TEventSchemas> =
    TxOBHandlerMap<TEventSchemas>,
> = {
  store: TxOBStore<TTx>;
  eventSchemas: TEventSchemas;
  handlerMap: THandlerMap;
  /** Defaults applied to every handler that doesn't override them. */
  handlerDefaults?: TxOBHandlerDefaults;
  /** Maximum deliveries running in this processor at once. Default: 20. */
  concurrency?: number;
  /** Lease duration for claimed events and deliveries. Leases are renewed while work is in progress. Default: 30s. */
  leaseMs?: number;
  /**
   * Where leases of running deliveries are renewed. Default: `"worker"`.
   *
   * - `"worker"`: from a worker thread with its own connection to the store, so leases stay
   *   renewed while a handler blocks the event loop (e.g. a long synchronous computation). The
   *   built-in stores recreate their connection in the worker from the client they were given
   *   (see each store's `leaseRenewal` option). Until the worker is ready, and if it can't
   *   start or exits, leases are renewed on the main thread; failures are logged. Stores that
   *   don't support it (the memory store, custom stores without `workerLeaseRenewal`) renew on
   *   the main thread.
   * - `"main-thread"`: on a timer on the main thread, which a blocked event loop delays.
   */
  leaseRenewal?: "worker" | "main-thread";
  /** Maximum events fanned out per poll. Default: 100. */
  fanoutBatchSize?: number;
  /** Poll interval. Wakeup signals trigger polls in between. Default: 5s. */
  pollingIntervalMs?: number;
  wakeupEmitter?: WakeupEmitter;
  /** Minimum time between wakeup-triggered polls. Default: 100ms. */
  wakeupThrottleMs?: number;
  logger?: Logger;
  telemetry?: TxOBTelemetry;
  /**
   * Called in the same transaction that marks a delivery dead (max attempts reached,
   * unprocessable error, or invalid event data). If it throws, the delivery is left as is and
   * retried once its lease expires.
   *
   * Not called for deliveries that are dead before they are ever claimed: ones created dead at
   * fan-out because their priority, concurrency key or defer couldn't be computed, and ones
   * whose event was deleted while they were pending. Those are logged as errors.
   */
  onDeliveryDead?: (
    ctx: TxOBDeliveryDeadContext<TEventSchemas, TTx>,
  ) => Promise<void>;
};

export interface TxOBProcessor {
  start(): void;
  stop(opts?: { timeoutMs?: number }): Promise<void>;
}

/** Runtime settings for `EventProcessor.configure`. */
export type TxOBProcessorTuning<THandlerMap> = {
  /** Max deliveries running in this processor at once. Omit to keep the current value. */
  concurrency?: number;
  /**
   * Overrides on top of the handler definitions. Replaces any previously configured overrides;
   * handlers not listed revert to their definitions. Omit to keep the current overrides.
   */
  handlers?: TxOBHandlerTuningMap<THandlerMap>;
};

export type TxOBEffectiveHandlerConfig = {
  concurrency: number | null;
  perKeyConcurrency: number | null;
  rateLimit: { max: number; durationMs: number } | null;
  maxAttempts: number;
  timeoutMs: number | null;
};

class ProcessorStoppingError extends Error {
  constructor() {
    super("processor stopping");
    this.name = "ProcessorStoppingError";
  }
}

type ActiveDelivery = {
  delivery: TxOBDelivery;
  handler: CompiledHandler;
  controller: AbortController;
  leaseLost: boolean;
  /** When the lease runs out unless renewed (ms, local clock). */
  leaseExpiresAt: number;
  /** When the attempt was claimed (ms, local clock). */
  claimedAt: number;
};

/** One attempt: a delivery under a specific lease. */
const activeKey = (delivery: TxOBDelivery) => leaseKey(delivery);

/** Bound on remembered lease losses (see `EventProcessor.lostLeases`). */
const maxLostLeases = 1_000;

const maxPriority = 2 ** 31 - 1;

const serializeError = (error: unknown): TxOBSerializedError => ({
  message: error instanceof Error ? error.message : String(error),
  name: error instanceof Error ? error.name : undefined,
  timestamp: new Date().toISOString(),
});

export class EventProcessor<
  TEventSchemas extends TxOBEventSchemaMap,
  TTx = unknown,
  THandlerMap extends TxOBHandlerMap<TEventSchemas> =
    TxOBHandlerMap<TEventSchemas>,
> implements TxOBProcessor {
  private readonly store: TxOBStore<TTx>;
  private readonly eventSchemas: TEventSchemas;
  private readonly handlerMap: THandlerMap;
  private readonly handlerDefaults?: TxOBHandlerDefaults;
  private tuning: TxOBHandlerTuningMap<THandlerMap> = {};
  private handlers!: Map<string, CompiledHandler[]>;
  private handlersByKey!: Map<string, CompiledHandler>;
  private readonly publish: TxOBPublish<TEventSchemas, TTx>;
  private readonly telemetry: TxOBTelemetryInstruments;
  private readonly opts: Required<
    Pick<
      CreateEventProcessorOpts<TEventSchemas, TTx>,
      | "concurrency"
      | "leaseMs"
      | "fanoutBatchSize"
      | "pollingIntervalMs"
      | "wakeupThrottleMs"
      | "leaseRenewal"
    >
  > &
    Pick<
      CreateEventProcessorOpts<TEventSchemas, TTx>,
      "logger" | "onDeliveryDead" | "wakeupEmitter"
    >;

  private state: "stopped" | "started" | "stopping" = "stopped";
  /** Aborted on stop: ends polling and signals handlers. */
  private abortController = new AbortController();
  private readonly active = new Map<string, ActiveDelivery>();
  private readonly timers = new Set<NodeJS.Timeout>();
  private heartbeat?: NodeJS.Timeout;
  private renewer?: WorkerLeaseRenewer;
  /**
   * Why the last attempt of a delivery lost its lease, by delivery key. A lease-lost attempt
   * usually can't record its error on the delivery (the next attempt holds the lease), so the
   * next attempt in this processor uses it to explain a "max attempts exceeded".
   */
  private readonly lostLeases = new Map<string, TxOBSerializedError>();
  private throttledTick?: throttle<() => void>;
  private wakeupListener?: () => void;
  private ticking?: Promise<void>;
  private tickAgain = false;
  private backlog = false;
  private drained?: () => void;

  constructor(opts: CreateEventProcessorOpts<TEventSchemas, TTx, THandlerMap>) {
    const {
      store,
      eventSchemas,
      handlerMap,
      handlerDefaults,
      telemetry,
      ...rest
    } = opts;
    this.store = store;
    this.eventSchemas = eventSchemas;
    this.handlerMap = handlerMap;
    this.handlerDefaults = handlerDefaults;
    this.applyHandlers(compileHandlerMap(handlerMap, handlerDefaults));
    this.publish = createOutbox({ eventSchemas, store }).publish;
    this.telemetry = createTelemetryInstruments(telemetry);
    this.opts = {
      concurrency: 20,
      leaseMs: 30_000,
      fanoutBatchSize: 100,
      pollingIntervalMs: 5_000,
      wakeupThrottleMs: 100,
      leaseRenewal: "worker",
      ...rest,
    };
    if (!Number.isInteger(this.opts.concurrency) || this.opts.concurrency < 1) {
      throw new Error("concurrency must be a positive integer");
    }
    if (!(this.opts.leaseMs > 0)) {
      throw new Error("leaseMs must be a positive number");
    }
    this.opts.leaseRenewal ??= "worker";
    if (
      this.opts.leaseRenewal !== "worker" &&
      this.opts.leaseRenewal !== "main-thread"
    ) {
      throw new Error(`leaseRenewal must be "worker" or "main-thread"`);
    }
  }

  /**
   * Changes how this processor runs without restarting it. Takes effect from the next claim:
   * queued deliveries are not tied to the settings they were created under. Attempts already
   * running keep the settings they started with.
   *
   * Declarative and idempotent: applying the same config again changes nothing. Invalid
   * config throws and leaves the current settings untouched.
   *
   * Applies to this processor only. Limits are enforced across processors by the store using
   * the claiming processor's settings, so apply the same config to every processor (e.g. from
   * shared config or a feature flag) to keep them consistent.
   *
   * @example
   * ```typescript
   * processor.configure({
   *   concurrency: 50,
   *   handlers: {
   *     UserCreated: { createStripeCustomer: { concurrency: 20, rateLimit: { max: 100, durationMs: 1_000 } } },
   *   },
   * });
   * ```
   */
  configure(config: TxOBProcessorTuning<THandlerMap>): void {
    const concurrency = config.concurrency ?? this.opts.concurrency;
    if (!Number.isInteger(concurrency) || concurrency < 1) {
      throw new Error("concurrency must be a positive integer");
    }
    const tuning = config.handlers ?? this.tuning;
    const handlers = compileHandlerMap(
      this.handlerMap,
      this.handlerDefaults,
      tuning as Record<string, Record<string, TxOBHandlerTuning>>,
    );

    this.applyHandlers(handlers);
    this.tuning = tuning;
    this.opts.concurrency = concurrency;
    this.opts.logger?.info(
      { concurrency, handlers: tuning },
      "processor reconfigured",
    );
    // Raised limits should pick up queued work now rather than on the next poll
    this.requestTick();
  }

  /** The settings currently in effect, per handler, after overrides. */
  getConfig(): {
    concurrency: number;
    handlers: Record<string, Record<string, TxOBEffectiveHandlerConfig>>;
  } {
    const handlers: Record<
      string,
      Record<string, TxOBEffectiveHandlerConfig>
    > = {};
    for (const handler of this.handlersByKey.values()) {
      handlers[handler.eventType] ??= {};
      handlers[handler.eventType][handler.name] = {
        concurrency: handler.concurrency ?? null,
        perKeyConcurrency: handler.perKey?.limit ?? null,
        rateLimit: handler.rateLimit ?? null,
        maxAttempts: handler.maxAttempts,
        timeoutMs: handler.timeoutMs ?? null,
      };
    }
    return { concurrency: this.opts.concurrency, handlers };
  }

  private applyHandlers(handlers: Map<string, CompiledHandler[]>): void {
    const byKey = new Map<string, CompiledHandler>();
    for (const list of handlers.values()) {
      for (const handler of list) {
        byKey.set(`${handler.eventType}:${handler.name}`, handler);
      }
    }
    this.handlers = handlers;
    this.handlersByKey = byKey;
  }

  start(): void {
    if (this.state !== "stopped") {
      this.opts.logger?.warn(`cannot start processor from '${this.state}'`);
      return;
    }
    this.state = "started";
    this.abortController = new AbortController();
    const signal = this.abortController.signal;

    this.startHeartbeat();
    if (this.opts.leaseRenewal === "worker") void this.startWorkerRenewer();

    this.throttledTick = throttle(this.opts.wakeupThrottleMs, () =>
      this.requestTick(),
    );
    if (this.opts.wakeupEmitter) {
      this.wakeupListener = () => this.throttledTick?.();
      this.opts.wakeupEmitter.on("wakeup", this.wakeupListener);
    }

    void (async () => {
      while (!signal.aborted) {
        this.requestTick();
        await sleep(this.opts.pollingIntervalMs, signal).catch(() => {});
      }
    })();

    this.opts.logger?.debug("processor started");
  }

  async stop(opts?: { timeoutMs?: number }): Promise<void> {
    if (this.state !== "started") {
      this.opts.logger?.warn(`cannot stop processor from '${this.state}'`);
      return;
    }
    this.state = "stopping";
    this.opts.logger?.debug("processor stopping");
    const timeoutMs = opts?.timeoutMs ?? 10_000;

    if (this.wakeupListener) {
      this.opts.wakeupEmitter?.off("wakeup", this.wakeupListener);
      this.wakeupListener = undefined;
    }
    this.throttledTick?.cancel();
    this.throttledTick = undefined;
    for (const timer of this.timers) clearTimeout(timer);
    this.timers.clear();

    this.abortController.abort(new ProcessorStoppingError());

    let caughtErr: unknown;
    const drained = (async () => {
      // A poll in flight may still claim deliveries; let it finish (it releases them) first
      await this.ticking;
      if (this.active.size > 0) {
        await new Promise<void>((resolve) => {
          this.drained = resolve;
        });
      }
    })();
    let timer: NodeJS.Timeout | undefined;
    const timeout = new Promise<never>((_, reject) => {
      timer = setTimeout(
        () => reject(new Error(`shutdown timeout ${timeoutMs}ms elapsed`)),
        timeoutMs,
      );
    });
    try {
      await Promise.race([drained, timeout]);
    } catch (error) {
      caughtErr = error;
    } finally {
      clearTimeout(timer);
    }

    this.stopHeartbeat();
    const renewer = this.renewer;
    this.renewer = undefined;
    await renewer?.stop();
    this.drained = undefined;
    this.state = "stopped";
    this.opts.logger?.debug("processor stopped");

    if (caughtErr) {
      this.opts.logger?.error({ error: caughtErr }, "shutdown error");
      throw caughtErr;
    }
  }

  /** Runs a tick now, or once the current tick finishes. */
  private requestTick(): void {
    if (this.state !== "started") return;
    if (this.ticking) {
      this.tickAgain = true;
      return;
    }
    this.ticking = this.tick().finally(() => {
      this.ticking = undefined;
      if (this.tickAgain) {
        this.tickAgain = false;
        this.requestTick();
      }
    });
  }

  private async tick(): Promise<void> {
    const signal = this.abortController.signal;
    const startedAt = Date.now();
    const span = startTelemetrySpan(
      this.telemetry,
      TxOBTelemetrySpanName.Poll,
      {
        [TxOBTelemetryAttributeKey.ActiveDeliveries]: this.active.size,
      },
    );
    let outcome: (typeof TxOBTelemetryPollOutcome)[keyof typeof TxOBTelemetryPollOutcome] =
      TxOBTelemetryPollOutcome.Success;
    let error: unknown;
    try {
      let fanoutFull = false;
      try {
        fanoutFull = await this.fanout(signal, span);
      } catch (err) {
        if (signal.aborted) return;
        // Deliveries already fanned out can still run
        outcome = TxOBTelemetryPollOutcome.Error;
        error = err;
        this.opts.logger?.error({ error: err }, "error fanning out events");
      }
      if (signal.aborted) return;
      await this.claimDeliveries(signal, span);
      if (fanoutFull) this.tickAgain = true;
    } catch (err) {
      if (signal.aborted) return;
      outcome = TxOBTelemetryPollOutcome.Error;
      error = err;
      this.opts.logger?.error({ error: err }, "error polling, will retry");
    } finally {
      const attributes = { [TxOBTelemetryAttributeKey.PollOutcome]: outcome };
      recordTelemetryCounter(
        this.telemetry.pollCounter,
        this.telemetry,
        attributes,
      );
      recordTelemetryDuration(
        this.telemetry.pollDuration,
        this.telemetry,
        startedAt,
        attributes,
      );
      endTelemetrySpan(span, error);
    }
  }

  /** Returns true if the batch was full and more events may be waiting. */
  private async fanout(
    signal: AbortSignal,
    span: ReturnType<typeof startTelemetrySpan>,
  ): Promise<boolean> {
    const events = await this.store.claimEventsForFanout({
      types: [...this.handlers.keys()],
      limit: this.opts.fanoutBatchSize,
      leaseMs: this.opts.leaseMs,
      signal,
    });
    if (events.length === 0) return false;

    const eventIds: string[] = [];
    const deliveries: TxOBNewDelivery[] = [];
    let firstDue: Date | null = null;
    for (const event of events) {
      try {
        // Priority, key and defer functions get the schema's output, like handlers do. If the
        // data doesn't pass the schema, the deliveries get default settings and are marked
        // dead when claimed, without running the handler.
        let parsed: TxOBEvent | undefined;
        try {
          parsed = {
            ...event,
            data: await validateEventData(
              event.type,
              this.eventSchemas[event.type],
              event.data,
            ),
          };
        } catch (error) {
          if (!(error instanceof TxOBValidationError)) throw error;
        }
        const failed: { handler: CompiledHandler; error: unknown }[] = [];
        const eventDeliveries = (this.handlers.get(event.type) ?? []).map(
          (handler): TxOBNewDelivery => {
            if (parsed === undefined) {
              return {
                event_id: event.id,
                event_type: event.type,
                handler: handler.name,
                priority: 0,
                concurrency_key: null,
                run_after: event.defer_until,
              };
            }
            try {
              return this.computeDelivery(parsed, handler);
            } catch (error) {
              failed.push({ handler, error });
              // Only created once the event's fan-out attempts are used up, see below
              return {
                event_id: event.id,
                event_type: event.type,
                handler: handler.name,
                priority: 0,
                concurrency_key: null,
                run_after: null,
                error: serializeError(error),
              };
            }
          },
        );
        if (failed.length > 0) {
          // Each fan-out attempt counts against the failing handlers' retry.maxAttempts. Until
          // they're used up the event is left unfanned and retried when its lease expires;
          // after that its other handlers get their deliveries and the failing ones are
          // created dead.
          const exhausted = failed.every(
            ({ handler }) => event.fanout_attempts >= handler.maxAttempts,
          );
          for (const { handler, error } of failed) {
            this.opts.logger?.error(
              {
                eventId: event.id,
                type: event.type,
                handler: handler.name,
                fanoutAttempts: event.fanout_attempts,
                error,
              },
              exhausted
                ? "error computing delivery (invalid priority, concurrency key or defer); delivery dead"
                : "error computing deliveries for event (invalid priority, concurrency key or defer)",
            );
          }
          if (!exhausted) continue;
        }
        for (const { run_after } of eventDeliveries) {
          if (
            run_after !== null &&
            (firstDue === null || run_after < firstDue)
          ) {
            firstDue = run_after;
          }
        }
        eventIds.push(event.id);
        deliveries.push(...eventDeliveries);
      } catch (error) {
        // Left unfanned; it is retried when its lease expires. Other events in the batch
        // are unaffected.
        this.opts.logger?.error(
          {
            eventId: event.id,
            type: event.type,
            fanoutAttempts: event.fanout_attempts,
            error,
          },
          "error fanning out event",
        );
      }
    }

    if (eventIds.length > 0) {
      await this.store.completeFanout({
        event_ids: eventIds,
        deliveries,
        signal,
      });
      recordTelemetryCounter(
        this.telemetry.fanoutCounter,
        this.telemetry,
        {},
        eventIds.length,
      );
      for (const delivery of deliveries) {
        if (delivery.error) {
          this.recordDelivery(delivery, TxOBTelemetryDeliveryOutcome.Dead);
        }
      }
      // Deferred deliveries don't trigger a wakeup when they become due
      if (firstDue !== null) this.scheduleTick(firstDue);
    }
    setTelemetrySpanAttributes(span, {
      [TxOBTelemetryAttributeKey.EventsFannedOut]: eventIds.length,
    });
    this.opts.logger?.debug(
      { events: eventIds.length, deliveries: deliveries.length },
      "fanned out events",
    );
    return events.length >= this.opts.fanoutBatchSize;
  }

  /** Resolves a handler's priority, concurrency key and defer for an event. */
  private computeDelivery(
    event: TxOBEvent,
    handler: CompiledHandler,
  ): TxOBNewDelivery {
    const priority = handler.priority(event);
    if (!Number.isInteger(priority) || Math.abs(priority) > maxPriority) {
      throw new Error(
        `${event.type}.${handler.name}: priority must be a 32-bit integer, got ${priority}`,
      );
    }
    // undefined means no key, like null (the key function's type allows both)
    const key = handler.perKey ? (handler.perKey.key(event) ?? null) : null;
    if (key !== null && typeof key !== "string") {
      throw new Error(
        `${event.type}.${handler.name}: concurrency key must be a string, null or undefined, got ${typeof key}`,
      );
    }
    // The handler's defer function sees event.defer_until and may override it; returning
    // nothing (and any static defer) leaves the publisher's request in place
    const run_after =
      resolveDefer(
        normalizeDefer(
          handler.defer(event),
          `${event.type}.${handler.name}.defer`,
        ),
        event,
      ) ?? event.defer_until;
    return {
      event_id: event.id,
      event_type: event.type,
      handler: handler.name,
      priority,
      concurrency_key: key,
      run_after,
    };
  }

  private async claimDeliveries(
    signal: AbortSignal,
    span: ReturnType<typeof startTelemetrySpan>,
  ): Promise<void> {
    const free = this.opts.concurrency - this.active.size;
    if (free <= 0) {
      this.backlog = true;
      return;
    }

    const slots = [...this.handlersByKey.values()].map(
      (handler): TxOBHandlerSlot => ({
        event_type: handler.eventType,
        handler: handler.name,
        limit: free,
        concurrency: handler.concurrency,
        concurrencyPerKey: handler.perKey?.limit,
        rateLimit: handler.rateLimit,
      }),
    );

    const claimedAt = Date.now();
    const deliveries = await this.store.claimDeliveries({
      slots,
      limit: free,
      leaseMs: this.opts.leaseMs,
      signal,
    });
    setTelemetrySpanAttributes(span, {
      [TxOBTelemetryAttributeKey.DeliveriesClaimed]: deliveries.length,
    });
    if (signal.aborted) {
      // Stopped while claiming: hand the deliveries straight back
      await this.store.releaseDeliveries(deliveries);
      return;
    }
    // A full claim means more may be waiting; claim again as capacity frees up
    this.backlog = deliveries.length >= free;

    for (const delivery of deliveries) {
      const handlerKey = `${delivery.event_type}:${delivery.handler}`;
      const handler = this.handlersByKey.get(handlerKey);
      if (!handler) {
        // Store returned a delivery outside of the requested slots
        this.opts.logger?.warn(
          { delivery: deliveryKey(delivery) },
          "unexpected delivery claimed",
        );
        continue;
      }
      if (!delivery.event) {
        // Its event was deleted while it was pending (the built-in stores mark these dead
        // themselves); there is nothing to run
        await this.markEventMissing(delivery);
        continue;
      }
      // Reclaiming a delivery this processor still runs means the old lease lapsed
      for (const previous of this.active.values()) {
        if (
          deliveryKey(previous.delivery) === deliveryKey(delivery) &&
          !previous.leaseLost
        ) {
          this.loseLease(previous);
        }
      }
      const active: ActiveDelivery = {
        delivery,
        handler,
        controller: new AbortController(),
        leaseLost: false,
        leaseExpiresAt: claimedAt + this.opts.leaseMs,
        claimedAt,
      };
      this.active.set(activeKey(delivery), active);
      this.renewer?.add([
        {
          key: activeKey(delivery),
          ref: toLeaseRef(delivery),
          expiresAt: active.leaseExpiresAt,
        },
      ]);
      void this.runDelivery(active)
        .catch((error) => {
          // Not expected: executeDelivery records every outcome. The lease expires and the
          // delivery is retried.
          this.opts.logger?.error(
            { eventId: delivery.event_id, handler: delivery.handler, error },
            "error running delivery",
          );
        })
        .finally(() => {
          this.active.delete(activeKey(delivery));
          this.renewer?.remove([activeKey(delivery)]);
          // Finishing frees capacity, and for a limited handler it can unblock queued work
          const limited =
            handler.concurrency !== undefined || handler.perKey !== undefined;
          if (this.state === "started" && (this.backlog || limited)) {
            this.requestTick();
          }
          if (this.active.size === 0) {
            this.drained?.();
          }
        });
    }
  }

  private async markEventMissing(delivery: TxOBDelivery): Promise<void> {
    const logContext = {
      eventId: delivery.event_id,
      type: delivery.event_type,
      handler: delivery.handler,
    };
    const error = eventMissingError(delivery.event_id);
    this.opts.logger?.error(
      { ...logContext, error },
      "event not found; delivery dead",
    );
    let outcome: (typeof TxOBTelemetryDeliveryOutcome)[keyof typeof TxOBTelemetryDeliveryOutcome];
    try {
      outcome = (await this.store.failDelivery(delivery, {
        error,
        run_after: null,
      }))
        ? TxOBTelemetryDeliveryOutcome.Dead
        : TxOBTelemetryDeliveryOutcome.LeaseLost;
    } catch (err) {
      outcome = TxOBTelemetryDeliveryOutcome.Retry;
      this.opts.logger?.error(
        { ...logContext, error: err },
        "error recording delivery result",
      );
    }
    this.recordDelivery(delivery, outcome);
  }

  private async runDelivery(active: ActiveDelivery): Promise<void> {
    const { delivery } = active;
    await this.executeDelivery(active, {
      eventId: delivery.event_id,
      type: delivery.event_type,
      handler: delivery.handler,
      attempt: delivery.attempts,
      correlationId: delivery.event.correlation_id,
    });
  }

  private async executeDelivery(
    active: ActiveDelivery,
    logContext: Record<string, unknown>,
  ): Promise<void> {
    const { delivery, handler } = active;
    const startedAt = Date.now();
    const span = startTelemetrySpan(
      this.telemetry,
      TxOBTelemetrySpanName.DeliveryProcess,
      {
        [TxOBTelemetryAttributeKey.EventId]: delivery.event_id,
        [TxOBTelemetryAttributeKey.EventType]: delivery.event_type,
        [TxOBTelemetryAttributeKey.EventCorrelationId]:
          delivery.event.correlation_id ?? "",
        [TxOBTelemetryAttributeKey.HandlerName]: delivery.handler,
        [TxOBTelemetryAttributeKey.DeliveryAttempt]: delivery.attempts,
      },
    );

    let handlerError: unknown;
    let event: TxOBEventFromSchemas<TEventSchemas> | undefined;
    let timer: NodeJS.Timeout | undefined;
    try {
      if (delivery.attempts > handler.maxAttempts) {
        // Previous attempts lost their lease (e.g. the processor crashed mid-handler, or a
        // handler blocked the event loop past leaseMs)
        const lost = this.lostLeases.get(deliveryKey(delivery));
        throw new ErrorUnprocessableEventHandler(
          new Error(
            `max attempts (${handler.maxAttempts}) exceeded` +
              (lost ? `; last attempt: ${lost.name}: ${lost.message}` : ""),
          ),
        );
      }

      // The stored data is the schema's input, as published, so parsing it gives handlers the
      // output with transforms applied once. (Events stored by 0.6.0 hold the output; those
      // parse the same way they did then.)
      const schema = this.eventSchemas[delivery.event_type];
      try {
        event = {
          ...delivery.event,
          data: await validateEventData(
            delivery.event_type,
            schema,
            delivery.event.data,
          ),
        } as TxOBEventFromSchemas<TEventSchemas>;
      } catch (error) {
        throw error instanceof TxOBValidationError
          ? new ErrorUnprocessableEventHandler(error)
          : error;
      }

      const signals = [this.abortController.signal, active.controller.signal];
      if (handler.timeoutMs !== undefined) {
        // Cancels the handler's context; the handler decides how to wind down and its own
        // result (resolve or throw) determines the outcome
        const timeoutController = new AbortController();
        signals.push(timeoutController.signal);
        const timeoutMs = handler.timeoutMs;
        timer = setTimeout(
          () => timeoutController.abort(new TxOBTimeoutError(timeoutMs)),
          timeoutMs,
        );
      }

      await handler.fn(event, {
        signal: AbortSignal.any(signals),
        attempt: delivery.attempts,
        handler: delivery.handler,
      });
    } catch (error) {
      handlerError = error;
    } finally {
      clearTimeout(timer);
    }
    // Apply what the worker renewer reported while the handler blocked the event loop (a lost
    // lease) before deciding what to record
    this.renewer?.sync();

    let outcome: (typeof TxOBTelemetryDeliveryOutcome)[keyof typeof TxOBTelemetryDeliveryOutcome];
    try {
      outcome = await this.finalizeDelivery(
        active,
        event,
        handlerError,
        logContext,
        startedAt,
      );
    } catch (error) {
      // The lease will expire and the delivery will be retried
      outcome = TxOBTelemetryDeliveryOutcome.Retry;
      this.opts.logger?.error(
        { ...logContext, error },
        "error recording delivery result",
      );
    }

    if (outcome !== TxOBTelemetryDeliveryOutcome.LeaseLost) {
      this.lostLeases.delete(deliveryKey(delivery));
    }
    this.recordDelivery(delivery, outcome, startedAt);
    setTelemetrySpanAttributes(span, {
      [TxOBTelemetryAttributeKey.DeliveryOutcome]: outcome,
    });
    endTelemetrySpan(span, handlerError);
  }

  private async finalizeDelivery(
    active: ActiveDelivery,
    event: TxOBEventFromSchemas<TEventSchemas> | undefined,
    handlerError: unknown,
    logContext: Record<string, unknown>,
    startedAt: number,
  ): Promise<
    (typeof TxOBTelemetryDeliveryOutcome)[keyof typeof TxOBTelemetryDeliveryOutcome]
  > {
    const { delivery, handler } = active;

    if (active.leaseLost) {
      const handlerDurationMs = Date.now() - startedAt;
      const leaseError = new TxOBLeaseLostError({
        handlerDurationMs,
        leaseMs: this.opts.leaseMs,
      });
      this.rememberLostLease(delivery, leaseError);
      const dead = delivery.attempts >= handler.maxAttempts;
      this.opts.logger?.warn(
        { ...logContext, handlerDurationMs, leaseMs: this.opts.leaseMs },
        "delivery lease lost; result discarded",
      );
      // Record why the attempt failed. Fenced by the lease token, so this only lands if no
      // other attempt has claimed the delivery since (e.g. the lease expired while this
      // processor's event loop was blocked); otherwise the next attempt owns the delivery.
      if (dead) {
        return (await this.markDead(delivery, event, leaseError))
          ? TxOBTelemetryDeliveryOutcome.Dead
          : TxOBTelemetryDeliveryOutcome.LeaseLost;
      }
      // Retried with the handler's backoff, like any failed attempt
      const runAfter = this.retryAt(delivery, handler, event, leaseError);
      if (
        await this.store.failDelivery(delivery, {
          error: serializeError(leaseError),
          run_after: runAfter,
        })
      ) {
        this.scheduleTick(runAfter);
      }
      return TxOBTelemetryDeliveryOutcome.LeaseLost;
    }

    if (handlerError !== undefined && this.abortController.signal.aborted) {
      // Failed while shutting down, most likely because the handler honored the abort signal.
      // Give the delivery back without counting the attempt.
      await this.store.releaseDeliveries([delivery]);
      this.opts.logger?.debug(logContext, "delivery released on shutdown");
      return TxOBTelemetryDeliveryOutcome.Released;
    }

    if (handlerError === undefined) {
      const ok = await this.store.completeDelivery(delivery);
      if (!ok) {
        this.opts.logger?.warn(
          logContext,
          "delivery lease lost before completion",
        );
        return TxOBTelemetryDeliveryOutcome.LeaseLost;
      }
      this.opts.logger?.debug(logContext, "handler succeeded");
      return TxOBTelemetryDeliveryOutcome.Success;
    }

    const dead =
      handlerError instanceof ErrorUnprocessableEventHandler ||
      delivery.attempts >= handler.maxAttempts;
    this.opts.logger?.error(
      { ...logContext, error: handlerError },
      dead ? "handler failed; delivery dead" : "handler failed; will retry",
    );

    if (dead) {
      const ok = await this.markDead(delivery, event, handlerError);
      return ok
        ? TxOBTelemetryDeliveryOutcome.Dead
        : TxOBTelemetryDeliveryOutcome.LeaseLost;
    }

    const runAfter = this.retryAt(delivery, handler, event, handlerError);
    const ok = await this.store.failDelivery(delivery, {
      error: serializeError(handlerError),
      run_after: runAfter,
    });
    if (ok) this.scheduleTick(runAfter);
    return ok
      ? TxOBTelemetryDeliveryOutcome.Retry
      : TxOBTelemetryDeliveryOutcome.LeaseLost;
  }

  /** When to retry a failed attempt: the handler's backoff, or the error's `backoffUntil` if later. */
  private retryAt(
    delivery: TxOBDelivery,
    handler: CompiledHandler,
    event: TxOBEventFromSchemas<TEventSchemas> | undefined,
    error: unknown,
  ): Date {
    const backoff = handler.backoff({
      attempt: delivery.attempts,
      error,
      event: event ?? delivery.event,
      handler: delivery.handler,
    });
    let runAfter =
      backoff instanceof Date ? backoff : new Date(Date.now() + backoff);
    if (
      error instanceof TxOBError &&
      error.backoffUntil &&
      error.backoffUntil > runAfter
    ) {
      runAfter = error.backoffUntil;
    }
    return runAfter;
  }

  /** Marks the delivery dead (fenced by its lease), calling `onDeliveryDead` in the same transaction. */
  private markDead(
    delivery: TxOBDelivery,
    event: TxOBEventFromSchemas<TEventSchemas> | undefined,
    error: unknown,
  ): Promise<boolean> {
    const onDeliveryDead = this.opts.onDeliveryDead;
    return this.store.failDelivery(
      delivery,
      { error: serializeError(error), run_after: null },
      {
        within: onDeliveryDead
          ? (tx) =>
              onDeliveryDead({
                event:
                  event ??
                  (delivery.event as TxOBEventFromSchemas<TEventSchemas>),
                handler: delivery.handler,
                attempts: delivery.attempts,
                error,
                tx,
                publish: (type, data, opts) =>
                  this.publish(tx, type, data, opts),
              })
          : undefined,
      },
    );
  }

  private rememberLostLease(
    delivery: TxOBDelivery,
    error: TxOBLeaseLostError,
  ): void {
    const key = deliveryKey(delivery);
    this.lostLeases.delete(key);
    this.lostLeases.set(key, serializeError(error));
    if (this.lostLeases.size > maxLostLeases) {
      this.lostLeases.delete(this.lostLeases.keys().next().value!);
    }
  }

  /** Poll when a deferred or backed-off delivery becomes due instead of waiting for the next interval. */
  private scheduleTick(at: Date): void {
    if (this.state !== "started") return;
    const delayMs = at.getTime() - Date.now();
    // A regular poll gets there first; also keeps clear of setTimeout's ~24.8 day limit
    if (delayMs > this.opts.pollingIntervalMs) return;
    const timer = setTimeout(
      () => {
        this.timers.delete(timer);
        // Timers run off libuv's cached monotonic clock and can fire a little before `at` by
        // Date.now(), which the stores compare run_after against: a poll then would find
        // nothing due and the delivery would wait for the next interval
        if (Date.now() < at.getTime()) {
          this.scheduleTick(at);
          return;
        }
        this.requestTick();
      },
      Math.max(delayMs, 0),
    );
    timer.unref?.();
    this.timers.add(timer);
  }

  private loseLease(active: ActiveDelivery): void {
    if (active.leaseLost) return;
    active.leaseLost = true;
    const error = new TxOBLeaseLostError({
      handlerDurationMs: Date.now() - active.claimedAt,
      leaseMs: this.opts.leaseMs,
    });
    // Before the next attempt starts, which may be claimed right after this
    this.rememberLostLease(active.delivery, error);
    this.renewer?.remove([activeKey(active.delivery)]);
    active.controller.abort(error);
    this.opts.logger?.warn(
      { eventId: active.delivery.event_id, handler: active.delivery.handler },
      "delivery lease lost",
    );
  }

  private startHeartbeat(): void {
    if (this.heartbeat) return;
    this.heartbeat = setInterval(
      () => void this.extendLeases(),
      Math.max(this.opts.leaseMs / 3, 10),
    );
  }

  private stopHeartbeat(): void {
    clearInterval(this.heartbeat);
    this.heartbeat = undefined;
  }

  /**
   * Hands lease renewal to a worker thread once it is ready. The main-thread heartbeat keeps
   * renewing until then, and takes over again if the worker fails.
   */
  private async startWorkerRenewer(): Promise<void> {
    const started = this.abortController.signal;
    let spec: Awaited<ReturnType<NonNullable<TxOBStore["workerLeaseRenewal"]>>>;
    try {
      spec = await this.store.workerLeaseRenewal?.();
    } catch (error) {
      spec = `error describing the store's connection: ${error instanceof Error ? error.message : String(error)}`;
    }
    // Stopped (or restarted) meanwhile
    if (started.aborted || this.state !== "started") return;
    if (spec === undefined) return;
    if (typeof spec === "string") {
      this.opts.logger?.warn(
        { reason: spec },
        "can't renew leases from a worker thread; renewing them on the main thread",
      );
      return;
    }
    const renewer: WorkerLeaseRenewer = new WorkerLeaseRenewer({
      spec,
      leaseMs: this.opts.leaseMs,
      intervalMs: Math.max(this.opts.leaseMs / 3, 10),
      logger: this.opts.logger,
      onReady: () => {
        if (this.renewer !== renewer) return;
        // Leases claimed before the worker was ready, with their current expiry (the
        // heartbeat may have renewed them since they were posted)
        renewer.add(
          [...this.active.values()]
            .filter((a) => !a.leaseLost)
            .map((a) => ({
              key: activeKey(a.delivery),
              ref: toLeaseRef(a.delivery),
              expiresAt: a.leaseExpiresAt,
            })),
        );
        this.stopHeartbeat();
      },
      onLost: (keys) => {
        for (const key of keys) {
          const active = this.active.get(key);
          if (active) this.loseLease(active);
        }
      },
      onRenewed: (keys, expiresAt) => {
        for (const key of keys) {
          const active = this.active.get(key);
          if (active) active.leaseExpiresAt = expiresAt;
        }
      },
      onFailed: (error) => {
        if (this.renewer !== renewer) return;
        this.renewer = undefined;
        this.opts.logger?.error(
          { error },
          "lease renewal worker failed; renewing leases on the main thread",
        );
        if (this.state !== "stopped") this.startHeartbeat();
      },
    });
    this.renewer = renewer;
    void renewer.start();
  }

  private async extendLeases(): Promise<void> {
    // A lease that couldn't be renewed in time may already belong to another processor
    for (const active of this.active.values()) {
      if (!active.leaseLost && Date.now() >= active.leaseExpiresAt) {
        this.loseLease(active);
      }
    }
    const actives = [...this.active.values()].filter((a) => !a.leaseLost);
    if (actives.length === 0) return;
    const renewedAt = Date.now();
    try {
      const lost = await this.store.extendLeases(
        actives.map((a) => a.delivery),
        { leaseMs: this.opts.leaseMs },
      );
      for (const delivery of lost) {
        const active = this.active.get(activeKey(delivery));
        if (active && !active.leaseLost) this.loseLease(active);
      }
      for (const active of actives) {
        active.leaseExpiresAt = renewedAt + this.opts.leaseMs;
      }
    } catch (error) {
      this.opts.logger?.error({ error }, "error extending delivery leases");
    }
  }

  private recordDelivery(
    delivery: Pick<TxOBDelivery, "event_type" | "handler">,
    outcome: (typeof TxOBTelemetryDeliveryOutcome)[keyof typeof TxOBTelemetryDeliveryOutcome],
    startedAt?: number,
  ): void {
    const attributes = {
      [TxOBTelemetryAttributeKey.EventType]: delivery.event_type,
      [TxOBTelemetryAttributeKey.HandlerName]: delivery.handler,
      [TxOBTelemetryAttributeKey.DeliveryOutcome]: outcome,
    };
    recordTelemetryCounter(
      this.telemetry.deliveryCounter,
      this.telemetry,
      attributes,
    );
    if (startedAt !== undefined) {
      recordTelemetryDuration(
        this.telemetry.deliveryDuration,
        this.telemetry,
        startedAt,
        attributes,
      );
    }
  }
}

export const createEventProcessor = <
  const TEventSchemas extends TxOBEventSchemaMap,
  TTx,
  const THandlerMap extends TxOBHandlerMap<TEventSchemas> =
    TxOBHandlerMap<TEventSchemas>,
>(
  opts: CreateEventProcessorOpts<TEventSchemas, TTx, THandlerMap>,
): EventProcessor<TEventSchemas, TTx, THandlerMap> => new EventProcessor(opts);

/**
 * Identity helper that types a handler map against event schemas, for defining handlers
 * separately from the processor.
 */
export const createEventHandlerMap = <
  const TEventSchemas extends TxOBEventSchemaMap,
  const THandlerMap extends TxOBHandlerMap<TEventSchemas>,
>(opts: {
  eventSchemas: TEventSchemas;
  handlerMap: THandlerMap;
}): THandlerMap => opts.handlerMap;
