import { afterEach, beforeEach, describe, expect, it } from "vitest";
import {
  createEventProcessor,
  createOutbox,
  ErrorUnprocessableEventHandler,
  TxOBError,
  type CreateEventProcessorOpts,
  type EventProcessor,
  type TxOBDelivery,
  type TxOBEvent,
  type TxOBStore,
  type WakeupEmitter,
} from "../src/index.js";
import {
  busyWait,
  centsSchema,
  coercedDateSchema,
  dateSchema,
  delay,
  schema,
  shoutSchema,
  silentLogger,
  waitFor,
} from "./helpers.js";

export type ContractDelivery = {
  event_id: string;
  event_type: string;
  handler: string;
  status: "pending" | "completed" | "dead";
  attempts: number;
};

export type ContractHarness<TTx> = {
  store: TxOBStore<TTx>;
  transaction<T>(fn: (tx: TTx) => Promise<T>): Promise<T>;
  getDeliveries(): Promise<ContractDelivery[]>;
  getEvents(): Promise<
    { id: string; type: string; fanned_out_at: Date | null }[]
  >;
  /** Deletes an event as a retention job would, if the store allows it. */
  deleteEvent?(id: string): Promise<void>;
  /** A wakeup source driven by the store's inserts, if the store has one. */
  createWakeupEmitter?(): Promise<WakeupEmitter>;
  teardown(): Promise<void>;
};

const eventSchemas = {
  UserCreated: schema<{ userId: string; email: string }>((v) =>
    typeof v.userId === "string" ? undefined : "userId must be a string",
  ),
  OrderPlaced: schema<{ orderId: string; accountId: string }>(),
  DeliveryDead: schema<{ eventId: string; handler: string }>(),
  Unhandled: schema<{ n: number }>(),
  // Schemas whose output differs from their input
  Reminder: dateSchema,
  Scheduled: coercedDateSchema,
  Greeted: shoutSchema,
  Charged: centsSchema,
};
type Schemas = typeof eventSchemas;

/**
 * Behavioral tests every store must pass, run through the public processor API plus direct
 * store calls for lease semantics.
 */
export const runStoreContract = <TTx>(
  name: string,
  setup: () => Promise<ContractHarness<TTx>>,
) => {
  describe(`store contract: ${name}`, () => {
    let h: ContractHarness<TTx>;
    let processors: EventProcessor<Schemas, TTx>[];
    let outbox: ReturnType<typeof createOutbox<Schemas, TTx>>;

    beforeEach(async () => {
      h = await setup();
      processors = [];
      outbox = createOutbox({ eventSchemas, store: h.store });
    });

    afterEach(async () => {
      await Promise.all(
        processors.map((p) => p.stop({ timeoutMs: 2_000 }).catch(() => {})),
      );
      await h.teardown();
    });

    const startProcessor = (
      opts: Partial<CreateEventProcessorOpts<Schemas, TTx>> &
        Pick<CreateEventProcessorOpts<Schemas, TTx>, "handlerMap">,
    ) => {
      const processor = createEventProcessor({
        store: h.store,
        eventSchemas,
        pollingIntervalMs: 20,
        logger: silentLogger,
        ...opts,
      });
      processors.push(processor);
      processor.start();
      return processor;
    };

    const noop = async () => {};
    const baseHandlers = {
      UserCreated: {},
      OrderPlaced: {},
      DeliveryDead: {},
      Unhandled: {},
      Reminder: {},
      Scheduled: {},
      Greeted: {},
      Charged: {},
    };

    const publishUsers = (count: number) =>
      h.transaction(async (tx) => {
        const events = [];
        for (let i = 0; i < count; i++) {
          events.push(
            await outbox.publish(tx, "UserCreated", {
              userId: `u${i}`,
              email: `u${i}@x.io`,
            }),
          );
        }
        return events;
      });

    const deliveriesBy = async (status: ContractDelivery["status"]) =>
      (await h.getDeliveries()).filter((d) => d.status === status);

    describe("outbox", () => {
      it("persists events only when the transaction commits", async () => {
        await expect(
          h.transaction(async (tx) => {
            await outbox.publish(tx, "UserCreated", {
              userId: "a",
              email: "a@x.io",
            });
            throw new Error("rollback");
          }),
        ).rejects.toThrow("rollback");
        expect(await h.getEvents()).toHaveLength(0);

        const [event] = await publishUsers(1);
        expect(await h.getEvents()).toMatchObject([
          { id: event.id, type: "UserCreated", fanned_out_at: null },
        ]);
      });

      it("rejects data that fails schema validation", async () => {
        await expect(
          h.transaction((tx) =>
            outbox.publish(tx, "UserCreated", {
              userId: 1 as any,
              email: "a@x.io",
            }),
          ),
        ).rejects.toThrow("userId must be a string");
      });
    });

    describe("event data", () => {
      it("gives handlers and fan-out functions the schema's output, with transforms applied once", async () => {
        const seen: Record<string, unknown[]> = {};
        const see = (name: string, value: unknown) =>
          void (seen[name] ??= []).push(value);
        const at = new Date(Date.now() - 1_000);
        startProcessor({
          handlerMap: {
            ...baseHandlers,
            Greeted: {
              greet: {
                priority: (event) => {
                  see("priority", event.data.name);
                  return 0;
                },
                concurrency: {
                  perKey: {
                    key: (event) => {
                      see("key", event.data.name);
                      return event.data.name;
                    },
                    limit: 1,
                  },
                },
                handler: async (event) => see("greet", event.data),
              },
            },
            Scheduled: {
              remind: {
                defer: (event) => {
                  see("defer", event.data.at);
                  return { until: event.data.at };
                },
                handler: async (event) => see("remind", event.data.at),
              },
            },
            Charged: { bill: async (event) => see("bill", event.data) },
          },
        });
        const published = await h.transaction(async (tx) => [
          await outbox.publish(tx, "Greeted", { name: "bob" }),
          await outbox.publish(tx, "Scheduled", { at }),
          await outbox.publish(tx, "Charged", { cents: "250" }),
        ]);
        expect(published.map((e) => e.data)).toEqual([
          { name: "bob!" },
          { at },
          { cents: 250 },
        ]);
        await waitFor(
          async () => (await deliveriesBy("completed")).length === 3,
        );
        expect(seen.greet).toEqual([{ name: "bob!" }]);
        expect(seen.priority).toEqual(["bob!"]);
        expect(seen.key).toEqual(["bob!"]);
        expect(seen.bill).toEqual([{ cents: 250 }]);
        expect(seen.defer).toEqual([at]);
        expect(seen.remind).toEqual([at]);
        expect(seen.defer[0]).toBeInstanceOf(Date);
        expect(seen.remind[0]).toBeInstanceOf(Date);
      });

      it("rejects at publish data the store can't hand back in a form the schema accepts", async () => {
        const at = new Date();
        const stored = h.store.roundTripData
          ? h.store.roundTripData({ at })
          : { at };
        const keepsDates = (stored as { at: unknown }).at instanceof Date;
        const seen: unknown[] = [];
        startProcessor({
          handlerMap: {
            ...baseHandlers,
            Reminder: {
              remind: async (event) => void seen.push(event.data.at),
            },
          },
        });
        const published = h.transaction((tx) =>
          outbox.publish(tx, "Reminder", { at }),
        );
        if (keepsDates) {
          await published;
          await waitFor(
            async () => (await deliveriesBy("completed")).length === 1,
          );
          expect(seen).toEqual([at]);
        } else {
          // A JSON store gives the date back as a string, which `z.date()` would reject at
          // delivery; failing the publish surfaces that in the caller's transaction instead
          await expect(published).rejects.toThrow(
            /'Reminder' as stored: expected date\..*z\.coerce\.date\(\)/,
          );
          expect(await h.getEvents()).toHaveLength(0);
        }
        expect(await deliveriesBy("dead")).toHaveLength(0);
      });

      it("delivers events stored by 0.6.0, which hold the schema's output", async () => {
        const at = new Date(Date.now() - 1_000);
        const seen: unknown[] = [];
        startProcessor({
          handlerMap: {
            ...baseHandlers,
            Scheduled: {
              remind: async (event) => void seen.push(event.data.at),
            },
          },
        });
        // 0.6.0 passed the output, { at: Date }, to insertEvent
        await h.transaction((tx) =>
          h.store.insertEvent(tx, {
            id: "stored-by-0.6.0",
            type: "Scheduled",
            data: { at },
            correlation_id: null,
            created_at: new Date(),
            defer_until: null,
          }),
        );
        await waitFor(
          async () => (await deliveriesBy("completed")).length === 1,
        );
        expect(seen).toEqual([at]);
      });
    });

    describe("leases", () => {
      it("stay renewed from a worker thread while a handler blocks the event loop", async (ctx) => {
        if (!h.store.workerLeaseRenewal) return ctx.skip();
        const logs: { level: string; msg: unknown; ctx: unknown }[] = [];
        const log =
          (level: string) =>
          (c: unknown, msg?: unknown): void => {
            logs.push({ level, ctx: c, msg: msg ?? c });
          };
        startProcessor({
          leaseMs: 600,
          logger: {
            debug: log("debug"),
            info: log("info"),
            warn: log("warn"),
            error: log("error"),
          },
          handlerMap: {
            ...baseHandlers,
            UserCreated: {
              block: {
                // Longer than the lease, then awaits like a database write would, which lets
                // a main-thread renewal timer find the lease expired
                handler: async () => {
                  busyWait(1_500);
                  await delay(20);
                },
                retry: { maxAttempts: 1 },
              },
            },
          },
        });
        await waitFor(
          () =>
            logs.some(
              (l) =>
                l.msg === "lease renewal worker started" ||
                l.level === "warn" ||
                l.level === "error",
            ),
          { timeoutMs: 15_000 },
        );
        expect(
          logs.filter((l) => l.level !== "debug" && l.level !== "info"),
        ).toEqual([]);
        await publishUsers(1);
        await waitFor(
          async () =>
            (await h.getDeliveries()).some((d) => d.status !== "pending"),
          { timeoutMs: 15_000 },
        );
        expect(await h.getDeliveries()).toMatchObject([
          { handler: "block", status: "completed", attempts: 1 },
        ]);
      }, 30_000);

      it("hides claimed events from other fan-out claims until the lease expires", async () => {
        await publishUsers(3);
        const types = ["UserCreated"];
        const first = await h.store.claimEventsForFanout({
          types,
          limit: 2,
          leaseMs: 1_000,
        });
        const second = await h.store.claimEventsForFanout({
          types,
          limit: 10,
          leaseMs: 1_000,
        });
        expect(first).toHaveLength(2);
        expect(second).toHaveLength(1);
        expect(
          await h.store.claimEventsForFanout({
            types,
            limit: 10,
            leaseMs: 1_000,
          }),
        ).toHaveLength(0);
        expect(
          await h.store.claimEventsForFanout({
            types: ["OrderPlaced"],
            limit: 10,
            leaseMs: 1_000,
          }),
        ).toHaveLength(0);

        await delay(1_100);
        const reclaimed = await h.store.claimEventsForFanout({
          types,
          limit: 10,
          leaseMs: 1_000,
        });
        expect(reclaimed).toHaveLength(3);
        expect(reclaimed.every((e) => e.fanout_attempts === 2)).toBe(true);
      });

      it("creates deliveries idempotently on fan-out", async () => {
        const [event] = await publishUsers(1);
        const delivery = {
          event_id: event.id,
          event_type: "UserCreated",
          handler: "email",
          priority: 0,
          concurrency_key: null,
          run_after: null,
        };
        await h.store.completeFanout({
          event_ids: [event.id],
          deliveries: [delivery],
        });
        await h.store.completeFanout({
          event_ids: [event.id],
          deliveries: [delivery],
        });
        expect(await h.getDeliveries()).toHaveLength(1);
        expect((await h.getEvents())[0].fanned_out_at).toBeInstanceOf(Date);
        expect(
          await h.store.claimEventsForFanout({
            types: ["UserCreated"],
            limit: 10,
            leaseMs: 1_000,
          }),
        ).toHaveLength(0);
      });

      it("claims deliveries within per-handler and overall limits, highest priority first", async () => {
        const events = await publishUsers(6);
        await h.store.completeFanout({
          event_ids: events.map((e) => e.id),
          deliveries: events.flatMap((e, i) => [
            {
              event_id: e.id,
              event_type: "UserCreated",
              handler: "a",
              priority: i,
              concurrency_key: null,
              run_after: null,
            },
            {
              event_id: e.id,
              event_type: "UserCreated",
              handler: "b",
              priority: 0,
              concurrency_key: null,
              run_after: null,
            },
          ]),
        });

        const claimed = await h.store.claimDeliveries({
          slots: [
            { event_type: "UserCreated", handler: "a", limit: 3 },
            { event_type: "UserCreated", handler: "b", limit: 10 },
          ],
          limit: 5,
          leaseMs: 1_000,
        });
        expect(claimed).toHaveLength(5);
        const a = claimed.filter((d) => d.handler === "a");
        expect(a).toHaveLength(3);
        expect(a.map((d) => d.priority).sort()).toEqual([3, 4, 5]);
        expect(claimed[0]).toMatchObject({
          handler: "a",
          priority: 5,
          attempts: 1,
          event: {
            id: events[5].id,
            type: "UserCreated",
            data: { userId: "u5" },
          },
        });
        expect(claimed[0].event.created_at).toBeInstanceOf(Date);
      });

      it("never exceeds limits when processors claim concurrently", async () => {
        const events = await h.transaction(async (tx) => {
          const published = [];
          for (let i = 0; i < 20; i++) {
            published.push(
              await outbox.publish(tx, "OrderPlaced", {
                orderId: `o${i}`,
                accountId: `acct${i % 2}`,
              }),
            );
          }
          return published;
        });
        await h.store.completeFanout({
          event_ids: events.map((e) => e.id),
          deliveries: events.flatMap((e) => [
            {
              event_id: e.id,
              event_type: "OrderPlaced",
              handler: "capped",
              priority: 0,
              concurrency_key: null,
              run_after: null,
            },
            {
              event_id: e.id,
              event_type: "OrderPlaced",
              handler: "keyed",
              priority: 0,
              concurrency_key: e.data.accountId,
              run_after: null,
            },
            {
              event_id: e.id,
              event_type: "OrderPlaced",
              handler: "rated",
              priority: 0,
              concurrency_key: null,
              run_after: null,
            },
          ]),
        });
        const slots = [
          {
            event_type: "OrderPlaced",
            handler: "capped",
            limit: 10,
            concurrency: 3,
          },
          {
            event_type: "OrderPlaced",
            handler: "keyed",
            limit: 10,
            concurrencyPerKey: 1,
          },
          {
            event_type: "OrderPlaced",
            handler: "rated",
            limit: 10,
            rateLimit: { max: 4, durationMs: 60_000 },
          },
        ];
        const claims = await Promise.all(
          Array.from({ length: 8 }, () =>
            h.store.claimDeliveries({ slots, limit: 30, leaseMs: 5_000 }),
          ),
        );
        const claimed = claims.flat();
        expect(claimed.filter((d) => d.handler === "capped")).toHaveLength(3);
        const keyed = claimed.filter((d) => d.handler === "keyed");
        expect(keyed.map((d) => d.concurrency_key).sort()).toEqual([
          "acct0",
          "acct1",
        ]);
        expect(claimed.filter((d) => d.handler === "rated")).toHaveLength(4);

        // Finishing frees capacity; the rate limit window does not
        await h.store.completeDelivery(
          claimed.find((d) => d.handler === "capped")!,
        );
        await h.store.completeDelivery(keyed[0]);
        const next = await h.store.claimDeliveries({
          slots,
          limit: 30,
          leaseMs: 5_000,
        });
        expect(next.filter((d) => d.handler === "capped")).toHaveLength(1);
        expect(next.filter((d) => d.handler === "keyed")).toMatchObject([
          { concurrency_key: keyed[0].concurrency_key },
        ]);
        expect(next.filter((d) => d.handler === "rated")).toHaveLength(0);
      });

      it("never exceeds concurrency under heavy concurrent claiming", async () => {
        const events = await h.transaction(async (tx) => {
          const published = [];
          for (let i = 0; i < 100; i++) {
            published.push(
              await outbox.publish(tx, "OrderPlaced", {
                orderId: `o${i}`,
                accountId: `acct${i % 4}`,
              }),
            );
          }
          return published;
        });
        for (let round = 0; round < 5; round++) {
          await h.store.completeFanout({
            event_ids: events.map((e) => e.id),
            deliveries: events.flatMap((e) => [
              {
                event_id: e.id,
                event_type: "OrderPlaced",
                handler: `capped${round}`,
                priority: 0,
                concurrency_key: null,
                run_after: null,
              },
              {
                event_id: e.id,
                event_type: "OrderPlaced",
                handler: `keyed${round}`,
                priority: 0,
                concurrency_key: e.data.accountId,
                run_after: null,
              },
            ]),
          });
          const slots = [
            {
              event_type: "OrderPlaced",
              handler: `capped${round}`,
              limit: 50,
              concurrency: 5,
            },
            {
              event_type: "OrderPlaced",
              handler: `keyed${round}`,
              limit: 50,
              concurrencyPerKey: 1,
            },
          ];
          const claimed = (
            await Promise.all(
              Array.from({ length: 30 }, () =>
                h.store.claimDeliveries({ slots, limit: 100, leaseMs: 60_000 }),
              ),
            )
          ).flat();
          expect(
            claimed.filter((d) => d.handler === `capped${round}`),
          ).toHaveLength(5);
          expect(
            claimed.filter((d) => d.handler === `keyed${round}`),
          ).toHaveLength(4);
        }
      }, 30_000);

      it("doesn't let one key's backlog starve other keys", async () => {
        // The hot key's deliveries are all older than the other keys' ones
        const hot = 2_500;
        const events = await h.transaction(async (tx) => {
          const published = [];
          for (let i = 0; i < hot + 5; i++) {
            published.push(
              await outbox.publish(tx, "OrderPlaced", {
                orderId: `o${i}`,
                accountId: i < hot ? "hot" : `cold${i - hot}`,
              }),
            );
          }
          return published;
        });
        await h.store.completeFanout({
          event_ids: events.map((e) => e.id),
          deliveries: events.map((e) => ({
            event_id: e.id,
            event_type: "OrderPlaced",
            handler: "keyed",
            priority: 0,
            concurrency_key: e.data.accountId,
            run_after: null,
          })),
        });
        const slots = [
          {
            event_type: "OrderPlaced",
            handler: "keyed",
            limit: 10,
            concurrencyPerKey: 1,
          },
        ];
        // Stores may need a few claims to look past the hot key once it is at its limit
        const first: TxOBDelivery[] = [];
        for (let i = 0; i < 4 && first.length < 6; i++) {
          first.push(
            ...(await h.store.claimDeliveries({
              slots,
              limit: 10,
              leaseMs: 60_000,
            })),
          );
        }
        expect(first.map((d) => d.concurrency_key).sort()).toEqual([
          "cold0",
          "cold1",
          "cold2",
          "cold3",
          "cold4",
          "hot",
        ]);
        // Every key is now at its limit
        expect(
          await h.store.claimDeliveries({ slots, limit: 10, leaseMs: 60_000 }),
        ).toHaveLength(0);
        await h.store.completeDelivery(
          first.find((d) => d.concurrency_key === "cold0")!,
        );
        expect(
          await h.store.claimDeliveries({ slots, limit: 10, leaseMs: 60_000 }),
        ).toHaveLength(0);
        await h.store.completeDelivery(
          first.find((d) => d.concurrency_key === "hot")!,
        );
        expect(
          await h.store.claimDeliveries({ slots, limit: 10, leaseMs: 60_000 }),
        ).toMatchObject([{ concurrency_key: "hot", attempts: 1 }]);
      }, 120_000);

      it("renews many leases of a limited handler at once", async () => {
        const events = await publishUsers(40);
        await h.store.completeFanout({
          event_ids: events.map((e) => e.id),
          deliveries: events.map((e) => ({
            event_id: e.id,
            event_type: "UserCreated",
            handler: "a",
            priority: 0,
            concurrency_key: null,
            run_after: null,
          })),
        });
        const slots = [
          {
            event_type: "UserCreated",
            handler: "a",
            limit: 50,
            concurrency: 50,
          },
        ];
        const claimed = await h.store.claimDeliveries({
          slots,
          limit: 50,
          leaseMs: 1_000,
        });
        expect(claimed).toHaveLength(40);
        for (let round = 0; round < 3; round++) {
          expect(
            await h.store.extendLeases(claimed, { leaseMs: 1_000 }),
          ).toEqual([]);
          await delay(400);
        }
        // Still held 1.2s after claiming with a 1s lease
        expect(
          await h.store.claimDeliveries({ slots, limit: 50, leaseMs: 1_000 }),
        ).toHaveLength(0);
      });

      it("doesn't run the dead-delivery hook for a lease that was lost", async () => {
        const [event] = await publishUsers(1);
        await h.store.completeFanout({
          event_ids: [event.id],
          deliveries: [
            {
              event_id: event.id,
              event_type: "UserCreated",
              handler: "a",
              priority: 0,
              concurrency_key: null,
              run_after: null,
            },
          ],
        });
        const slots = [{ event_type: "UserCreated", handler: "a", limit: 1 }];
        const [stale] = await h.store.claimDeliveries({
          slots,
          limit: 1,
          leaseMs: 50,
        });
        await delay(80);
        await h.store.claimDeliveries({ slots, limit: 1, leaseMs: 1_000 });
        let hookRan = false;
        expect(
          await h.store.failDelivery(
            stale,
            {
              error: { message: "x", timestamp: new Date().toISOString() },
              run_after: null,
            },
            {
              within: async () => {
                hookRan = true;
              },
            },
          ),
        ).toBe(false);
        expect(hookRan).toBe(false);
      });

      it("frees concurrency held by expired leases", async () => {
        const [event] = await publishUsers(2);
        const events = await h.getEvents();
        await h.store.completeFanout({
          event_ids: events.map((e) => e.id),
          deliveries: events.map((e) => ({
            event_id: e.id,
            event_type: "UserCreated",
            handler: "a",
            priority: 0,
            concurrency_key: null,
            run_after: null,
          })),
        });
        void event;
        const slots = [
          {
            event_type: "UserCreated",
            handler: "a",
            limit: 10,
            concurrency: 1,
          },
        ];
        expect(
          await h.store.claimDeliveries({ slots, limit: 10, leaseMs: 500 }),
        ).toHaveLength(1);
        expect(
          await h.store.claimDeliveries({ slots, limit: 10, leaseMs: 500 }),
        ).toHaveLength(0);
        // The holder "crashes": its lease lapses and the slot opens up
        await delay(600);
        expect(
          await h.store.claimDeliveries({ slots, limit: 10, leaseMs: 500 }),
        ).toHaveLength(1);
      });

      it("holds deliveries with a future run_after until it passes", async () => {
        const [event] = await publishUsers(1);
        const soon = new Date(Date.now() + 400);
        await h.store.completeFanout({
          event_ids: [event.id],
          deliveries: [
            {
              event_id: event.id,
              event_type: "UserCreated",
              handler: "later",
              priority: 0,
              concurrency_key: null,
              run_after: soon,
            },
            {
              event_id: event.id,
              event_type: "UserCreated",
              handler: "now",
              priority: 0,
              concurrency_key: null,
              run_after: null,
            },
          ],
        });
        const claim = () =>
          h.store.claimDeliveries({
            slots: ["later", "now"].map((handler) => ({
              event_type: "UserCreated",
              handler,
              limit: 10,
            })),
            limit: 10,
            leaseMs: 10_000,
          });
        expect((await claim()).map((d) => d.handler)).toEqual(["now"]);
        // The store's clock decides when it is due; allow for skew against this process
        let claimed: TxOBDelivery[] = [];
        await waitFor(
          async () => {
            claimed = await claim();
            return claimed.length > 0;
          },
          { intervalMs: 50 },
        );
        expect(Date.now()).toBeGreaterThanOrEqual(soon.getTime() - 100);
        expect(claimed.map((d) => d.handler)).toEqual(["later"]);
      });

      it("creates deliveries that carry an error dead, and never claims them", async () => {
        const [event] = await publishUsers(1);
        await h.store.claimEventsForFanout({
          types: ["UserCreated"],
          limit: 10,
          leaseMs: 5_000,
        });
        const delivery = (handler: string) => ({
          event_id: event.id,
          event_type: "UserCreated",
          handler,
          priority: 0,
          concurrency_key: null,
          run_after: null,
        });
        await h.store.completeFanout({
          event_ids: [event.id],
          deliveries: [
            delivery("ok"),
            {
              ...delivery("broken"),
              error: {
                message: "bad key",
                name: "Error",
                timestamp: new Date().toISOString(),
              },
            },
          ],
        });
        const claimed = await h.store.claimDeliveries({
          slots: ["ok", "broken"].map((handler) => ({
            event_type: "UserCreated",
            handler,
            limit: 10,
          })),
          limit: 10,
          leaseMs: 5_000,
        });
        expect(claimed.map((d) => d.handler)).toEqual(["ok"]);
        const broken = (await h.getDeliveries()).find(
          (d) => d.handler === "broken",
        );
        expect(broken?.status).toBe("dead");
        expect(JSON.stringify(broken)).toContain("bad key");
      });

      it("fences writes with the lease token", async () => {
        const [event] = await publishUsers(1);
        await h.store.completeFanout({
          event_ids: [event.id],
          deliveries: [
            {
              event_id: event.id,
              event_type: "UserCreated",
              handler: "a",
              priority: 0,
              concurrency_key: null,
              run_after: null,
            },
          ],
        });
        const slots = [{ event_type: "UserCreated", handler: "a", limit: 1 }];
        const [stale] = await h.store.claimDeliveries({
          slots,
          limit: 1,
          leaseMs: 100,
        });
        expect(await h.store.extendLeases([stale], { leaseMs: 100 })).toEqual(
          [],
        );
        await delay(150);
        const [fresh] = await h.store.claimDeliveries({
          slots,
          limit: 1,
          leaseMs: 1_000,
        });
        expect(fresh.attempts).toBe(2);

        expect(await h.store.completeDelivery(stale)).toBe(false);
        expect(
          await h.store.failDelivery(stale, {
            error: { message: "x", timestamp: new Date().toISOString() },
            run_after: null,
          }),
        ).toBe(false);
        expect(
          await h.store.extendLeases([stale, fresh], { leaseMs: 1_000 }),
        ).toEqual([stale]);

        await h.store.releaseDeliveries([fresh]);
        const [released] = await h.store.claimDeliveries({
          slots,
          limit: 1,
          leaseMs: 1_000,
        });
        expect(released.attempts).toBe(2);
        expect(await h.store.completeDelivery(released)).toBe(true);
        expect(await deliveriesBy("completed")).toHaveLength(1);
      });
    });

    describe("processor", () => {
      it("delivers every event to every handler exactly once", async () => {
        const calls = new Map<string, number>();
        const count = (key: string) =>
          calls.set(key, (calls.get(key) ?? 0) + 1);
        startProcessor({
          concurrency: 10,
          handlerMap: {
            ...baseHandlers,
            UserCreated: {
              email: async (e) => void count(`email:${e.id}`),
              crm: async (e) => void count(`crm:${e.id}`),
            },
          },
        });
        const events = await publishUsers(40);
        await waitFor(
          async () => (await deliveriesBy("completed")).length === 80,
        );
        expect(calls.size).toBe(80);
        expect([...calls.values()].every((n) => n === 1)).toBe(true);
        for (const e of events) expect(calls.get(`email:${e.id}`)).toBe(1);
      });

      it("does not run a delivery twice across competing processors", async () => {
        const calls = new Map<string, number>();
        const handlerMap = {
          ...baseHandlers,
          UserCreated: {
            email: async (e: TxOBEvent) => {
              calls.set(e.id, (calls.get(e.id) ?? 0) + 1);
              await delay(2);
            },
          },
        };
        for (let i = 0; i < 3; i++)
          startProcessor({ concurrency: 5, handlerMap });
        await publishUsers(60);
        await waitFor(
          async () => (await deliveriesBy("completed")).length === 60,
          {
            timeoutMs: 10_000,
          },
        );
        expect(calls.size).toBe(60);
        expect([...calls.values()].every((n) => n === 1)).toBe(true);
      });

      it("renews leases so long-running handlers aren't picked up by other processors", async () => {
        let calls = 0;
        const handlerMap = {
          ...baseHandlers,
          UserCreated: {
            slow: async () => {
              calls++;
              await delay(1_500);
            },
          },
        };
        // Renewed every ~170ms, so a busy CI runner doesn't lose it
        startProcessor({ leaseMs: 500, handlerMap });
        startProcessor({ leaseMs: 500, handlerMap });
        await publishUsers(1);
        await waitFor(
          async () => (await deliveriesBy("completed")).length === 1,
          { timeoutMs: 10_000 },
        );
        expect(calls).toBe(1);
      });

      it("passes validated event data and attempt context to handlers", async () => {
        const seen: unknown[] = [];
        startProcessor({
          handlerMap: {
            ...baseHandlers,
            UserCreated: {
              email: async (event, ctx) => {
                seen.push({
                  event,
                  attempt: ctx.attempt,
                  handler: ctx.handler,
                  aborted: ctx.signal.aborted,
                });
              },
            },
          },
        });
        const [event] = await h.transaction(async (tx) => [
          await outbox.publish(
            tx,
            "UserCreated",
            { userId: "u1", email: "e" },
            { correlation_id: "c-1" },
          ),
        ]);
        await waitFor(() => seen.length === 1);
        expect(seen[0]).toMatchObject({
          event: {
            id: event.id,
            type: "UserCreated",
            data: { userId: "u1", email: "e" },
            correlation_id: "c-1",
          },
          attempt: 1,
          handler: "email",
          aborted: false,
        });
      });

      it("retries failed handlers independently with backoff", async () => {
        let crmAttempts = 0;
        let emailCalls = 0;
        startProcessor({
          handlerMap: {
            ...baseHandlers,
            UserCreated: {
              email: async () => void emailCalls++,
              crm: {
                retry: { maxAttempts: 5, backoff: () => 10 },
                handler: async (_, { attempt }) => {
                  crmAttempts = attempt;
                  if (attempt < 3) throw new Error(`fail ${attempt}`);
                },
              },
            },
          },
        });
        await publishUsers(1);
        await waitFor(
          async () => (await deliveriesBy("completed")).length === 2,
        );
        expect(crmAttempts).toBe(3);
        expect(emailCalls).toBe(1);
        expect(
          (await h.getDeliveries()).find((d) => d.handler === "crm")?.attempts,
        ).toBe(3);
      });

      it("honors TxOBError.backoffUntil", async () => {
        const attemptsAt: number[] = [];
        startProcessor({
          handlerMap: {
            ...baseHandlers,
            UserCreated: {
              crm: {
                retry: { backoff: () => 1 },
                handler: async () => {
                  attemptsAt.push(Date.now());
                  if (attemptsAt.length === 1) {
                    throw new TxOBError("later", {
                      backoffUntil: new Date(Date.now() + 300),
                    });
                  }
                },
              },
            },
          },
        });
        await publishUsers(1);
        await waitFor(() => attemptsAt.length === 2);
        expect(attemptsAt[1] - attemptsAt[0]).toBeGreaterThanOrEqual(250);
      });

      it("marks deliveries dead after max attempts and runs onDeliveryDead in the same transaction", async () => {
        const deadEvents: TxOBEvent[] = [];
        startProcessor({
          handlerMap: {
            ...baseHandlers,
            UserCreated: {
              crm: {
                retry: { maxAttempts: 2, backoff: () => 5 },
                handler: async () => {
                  throw new Error("down");
                },
              },
            },
            DeliveryDead: { record: async (e) => void deadEvents.push(e) },
          },
          onDeliveryDead: async ({ event, handler, attempts, publish }) => {
            expect(attempts).toBe(2);
            await publish("DeliveryDead", { eventId: event.id, handler });
          },
        });
        const [event] = await publishUsers(1);
        await waitFor(() => deadEvents.length === 1);
        expect(deadEvents[0].data).toEqual({
          eventId: event.id,
          handler: "crm",
        });
        expect(
          (await h.getDeliveries()).find((d) => d.handler === "crm"),
        ).toMatchObject({
          status: "dead",
          attempts: 2,
        });
      });

      it("leaves the delivery for retry when onDeliveryDead throws", async () => {
        let hookCalls = 0;
        startProcessor({
          leaseMs: 100,
          handlerMap: {
            ...baseHandlers,
            UserCreated: {
              crm: {
                retry: { maxAttempts: 1 },
                handler: async () => {
                  throw new Error("down");
                },
              },
            },
          },
          onDeliveryDead: async ({ publish }) => {
            hookCalls++;
            await publish("DeliveryDead", { eventId: "x", handler: "y" });
            if (hookCalls === 1) throw new Error("hook failed");
          },
        });
        await publishUsers(1);
        await waitFor(() => hookCalls === 2, { timeoutMs: 3_000 });
        await waitFor(async () => (await deliveriesBy("dead")).length === 1);
        // The first hook's publish was rolled back with it
        expect(
          (await h.getEvents()).filter((e) => e.type === "DeliveryDead"),
        ).toHaveLength(1);
      });

      it("marks unprocessable deliveries dead without retrying", async () => {
        let calls = 0;
        startProcessor({
          handlerMap: {
            ...baseHandlers,
            UserCreated: {
              crm: async () => {
                calls++;
                throw new ErrorUnprocessableEventHandler(
                  new Error("bad input"),
                );
              },
            },
          },
        });
        await publishUsers(1);
        await waitFor(async () => (await deliveriesBy("dead")).length === 1);
        await delay(50);
        expect(calls).toBe(1);
      });

      it("marks deliveries dead when stored data fails validation", async () => {
        let calls = 0;
        startProcessor({
          handlerMap: {
            ...baseHandlers,
            UserCreated: { crm: async () => void calls++ },
          },
        });
        await h.transaction((tx) =>
          h.store.insertEvent(tx, {
            id: "invalid-1",
            type: "UserCreated",
            data: { userId: 42 },
            correlation_id: null,
            created_at: new Date(),
            defer_until: null,
          }),
        );
        await waitFor(async () => (await deliveriesBy("dead")).length === 1);
        expect(calls).toBe(0);
      });

      it("marks deliveries whose event was deleted dead, and keeps processing", async (ctx) => {
        if (!h.deleteEvent) return ctx.skip();
        const [gone, kept] = await publishUsers(2);
        // Fan out without a processor, so both deliveries are pending when the event goes
        const fanned = await h.store.claimEventsForFanout({
          types: ["UserCreated"],
          limit: 10,
          leaseMs: 5_000,
        });
        await h.store.completeFanout({
          event_ids: fanned.map((e) => e.id),
          deliveries: fanned.map((e) => ({
            event_id: e.id,
            event_type: "UserCreated",
            handler: "email",
            priority: 0,
            concurrency_key: String(e.data.userId),
            run_after: null,
          })),
        });
        // A retention job that deletes events doesn't cascade outside Postgres
        await h.deleteEvent(gone.id);
        const ran: string[] = [];
        startProcessor({
          handlerMap: {
            ...baseHandlers,
            UserCreated: {
              email: {
                concurrency: {
                  limit: 5,
                  perKey: { key: (event) => event.data.userId, limit: 1 },
                },
                handler: async (event) => void ran.push(event.id),
              },
            },
          },
        });
        await waitFor(
          async () => (await deliveriesBy("completed")).length === 1,
        );
        // Postgres deletes the delivery along with its event; the other stores mark it dead
        await waitFor(async () =>
          (await h.getDeliveries())
            .filter((d) => d.event_id === gone.id)
            .every((d) => d.status === "dead"),
        );
        for (const d of (await h.getDeliveries()).filter(
          (d) => d.event_id === gone.id,
        )) {
          expect(JSON.stringify(d)).toContain("not found");
        }
        // Still processing
        const [later] = await publishUsers(1);
        await waitFor(
          async () => (await deliveriesBy("completed")).length === 2,
        );
        expect(ran).toEqual([kept.id, later.id]);
      });

      it("creates a delivery dead once its concurrency key has failed for all its attempts, without holding up the other handlers", async () => {
        const ran: string[] = [];
        startProcessor({
          handlerMap: {
            ...baseHandlers,
            OrderPlaced: {
              email: async () => void ran.push("email"),
              // undefined is no key, like null
              optional: {
                concurrency: { perKey: { key: () => undefined, limit: 1 } },
                handler: async () => void ran.push("optional"),
              },
              broken: {
                retry: { maxAttempts: 1 },
                concurrency: {
                  perKey: {
                    key: () => {
                      throw new Error("bad key");
                    },
                    limit: 1,
                  },
                },
                handler: async () => void ran.push("broken"),
              },
            },
          },
        });
        await h.transaction((tx) =>
          outbox.publish(tx, "OrderPlaced", { orderId: "o1", accountId: "a1" }),
        );
        await waitFor(
          async () => (await deliveriesBy("completed")).length === 2,
        );
        const dead = await deliveriesBy("dead");
        expect(dead.map((d) => d.handler)).toEqual(["broken"]);
        expect(JSON.stringify(dead[0])).toContain("bad key");
        await delay(50);
        expect(ran.sort()).toEqual(["email", "optional"]);
      });

      it("cancels the handler's signal after timeoutMs and lets the handler decide the outcome", async () => {
        const reasons: unknown[] = [];
        startProcessor({
          handlerMap: {
            ...baseHandlers,
            UserCreated: {
              // Honors the signal: the attempt fails and is retried
              respectful: {
                timeoutMs: 30,
                retry: { maxAttempts: 2, backoff: () => 5 },
                handler: async (_, { signal, attempt }) => {
                  if (attempt === 2) return;
                  await new Promise((_, reject) => {
                    signal.addEventListener("abort", () => {
                      reasons.push(signal.reason);
                      reject(signal.reason);
                    });
                  });
                },
              },
              // Ignores the signal and finishes successfully: its result stands
              stubborn: {
                timeoutMs: 30,
                handler: async (_, { signal }) => {
                  await delay(80);
                  expect(signal.aborted).toBe(true);
                },
              },
            },
          },
        });
        await publishUsers(1);
        await waitFor(
          async () => (await deliveriesBy("completed")).length === 2,
        );
        expect(reasons).toHaveLength(1);
        expect((reasons[0] as Error).name).toBe("TxOBTimeoutError");
        const deliveries = await h.getDeliveries();
        expect(
          deliveries.find((d) => d.handler === "respectful")?.attempts,
        ).toBe(2);
        expect(deliveries.find((d) => d.handler === "stubborn")?.attempts).toBe(
          1,
        );
      });

      it("enforces handler concurrency across processors", async () => {
        let running = 0;
        let maxRunning = 0;
        const handlerMap = {
          ...baseHandlers,
          UserCreated: {
            limited: {
              concurrency: 2,
              handler: async () => {
                maxRunning = Math.max(maxRunning, ++running);
                // Long enough to overlap even when claims are slow (DynamoDB Local on CI)
                await delay(100);
                running--;
              },
            },
          },
        };
        for (let i = 0; i < 3; i++)
          startProcessor({ concurrency: 20, handlerMap });
        await publishUsers(12);
        await waitFor(
          async () => (await deliveriesBy("completed")).length === 12,
          { timeoutMs: 10_000 },
        );
        expect(maxRunning).toBe(2);
      });

      it("enforces per-key concurrency across processors without blocking other keys", async () => {
        const running = new Map<string, number>();
        let maxPerKey = 0;
        let maxTotal = 0;
        const handlerMap = {
          ...baseHandlers,
          OrderPlaced: {
            sync: {
              concurrency: {
                perKey: {
                  key: (e: { data: { accountId: string } }) => e.data.accountId,
                  limit: 1,
                },
              },
              handler: async (e: { data: { accountId: string } }) => {
                const n = (running.get(e.data.accountId) ?? 0) + 1;
                running.set(e.data.accountId, n);
                maxPerKey = Math.max(maxPerKey, n);
                maxTotal = Math.max(
                  maxTotal,
                  [...running.values()].reduce((a, b) => a + b, 0),
                );
                await delay(15);
                running.set(
                  e.data.accountId,
                  running.get(e.data.accountId)! - 1,
                );
              },
            },
          },
        };
        for (let i = 0; i < 3; i++)
          startProcessor({ concurrency: 20, handlerMap });
        await h.transaction(async (tx) => {
          for (let i = 0; i < 12; i++) {
            await outbox.publish(tx, "OrderPlaced", {
              orderId: `o${i}`,
              accountId: `acct${i % 3}`,
            });
          }
        });
        await waitFor(
          async () => (await deliveriesBy("completed")).length === 12,
          { timeoutMs: 10_000 },
        );
        expect(maxPerKey).toBe(1);
        expect(maxTotal).toBeGreaterThan(1);
      });

      it("enforces rate limits across processors", async () => {
        const startedAt: number[] = [];
        const handlerMap = {
          ...baseHandlers,
          UserCreated: {
            limited: {
              rateLimit: { max: 2, durationMs: 1_000 },
              handler: async () => void startedAt.push(Date.now()),
            },
          },
        };
        for (let i = 0; i < 3; i++) startProcessor({ handlerMap });
        await publishUsers(6);
        await waitFor(
          async () => (await deliveriesBy("completed")).length === 6,
          { timeoutMs: 10_000 },
        );
        startedAt.sort((a, b) => a - b);
        for (let i = 2; i < startedAt.length; i++) {
          // The store limits claims; a handler can start a little after its claim
          expect(startedAt[i] - startedAt[i - 2]).toBeGreaterThanOrEqual(800);
        }
      }, 15_000);

      it("runs higher priority deliveries first", async () => {
        const order: string[] = [];
        await h.transaction(async (tx) => {
          for (let i = 0; i < 5; i++) {
            await outbox.publish(tx, "OrderPlaced", {
              orderId: `o${i}`,
              accountId: i === 3 ? "vip" : "std",
            });
          }
        });
        startProcessor({
          concurrency: 1,
          handlerMap: {
            ...baseHandlers,
            OrderPlaced: {
              sync: {
                priority: (e) => (e.data.accountId === "vip" ? 10 : 0),
                handler: async (e) => void order.push(e.data.orderId),
              },
            },
          },
        });
        await waitFor(() => order.length === 5);
        expect(order[0]).toBe("o3");
      });

      it("defers deliveries, with the publish-time defer overriding the handler's", async () => {
        const ran: Record<string, { at: number; defer_until: Date | null }[]> =
          {};
        const record =
          (name: string) =>
          async (event: TxOBEvent): Promise<void> => {
            (ran[name] ??= []).push({
              at: Date.now(),
              defer_until: event.defer_until,
            });
          };
        startProcessor({
          handlerMap: {
            ...baseHandlers,
            UserCreated: {
              immediate: record("immediate"),
              delayed: { defer: { delayMs: 500 }, handler: record("delayed") },
            },
          },
        });
        const publishedAt = Date.now();
        const [plain] = await publishUsers(1);
        // Overrides the handler default, so `delayed` runs right away for this one
        const [rushed] = await h.transaction(async (tx) => [
          await outbox.publish(
            tx,
            "UserCreated",
            { userId: "rush", email: "r@x.io" },
            { defer: { delayMs: 0 } },
          ),
        ]);
        await waitFor(
          async () => (await deliveriesBy("completed")).length === 3,
          { timeoutMs: 2_000 },
        );
        // Only plain.delayed is still waiting
        expect(ran.immediate).toHaveLength(2);
        expect(ran.delayed).toHaveLength(1);
        expect(ran.delayed[0].defer_until).toEqual(rushed.created_at);
        await waitFor(
          async () => (await deliveriesBy("completed")).length === 4,
          { timeoutMs: 5_000 },
        );
        expect(ran.delayed).toHaveLength(2);
        expect(ran.delayed[1].at - publishedAt).toBeGreaterThanOrEqual(490);
        expect(ran.delayed[1].defer_until).toBeNull();
        expect((await h.getEvents()).map((e) => e.id).sort()).toEqual(
          [plain.id, rushed.id].sort(),
        );
      });

      it("lets a handler's defer function override the publish-time defer", async () => {
        const seen: (Date | null)[] = [];
        startProcessor({
          handlerMap: {
            ...baseHandlers,
            UserCreated: {
              waits: { defer: { delayMs: 1 }, handler: noop },
              follows: { defer: () => null, handler: noop },
              optsOut: {
                defer: (event) => {
                  seen.push(event.defer_until);
                  return event.defer_until ? { delayMs: 0 } : null;
                },
                handler: noop,
              },
            },
          },
        });
        const [event] = await h.transaction(async (tx) => [
          await outbox.publish(
            tx,
            "UserCreated",
            { userId: "u", email: "e" },
            { defer: { delayMs: 60_000 } },
          ),
        ]);
        await waitFor(
          async () => (await deliveriesBy("completed")).length === 1,
        );
        await delay(100);
        expect((await deliveriesBy("completed")).map((d) => d.handler)).toEqual(
          ["optsOut"],
        );
        expect(
          (await deliveriesBy("pending")).map((d) => d.handler).sort(),
        ).toEqual(["follows", "waits"]);
        expect(seen).toEqual([event.defer_until]);
      });

      it("leaves events of types the processor doesn't handle unfanned", async () => {
        const { Unhandled: _, ...withoutUnhandled } = baseHandlers;
        startProcessor({
          handlerMap: {
            ...withoutUnhandled,
            UserCreated: { email: noop },
          } as any,
        });
        await h.transaction(async (tx) => {
          await outbox.publish(tx, "Unhandled", { n: 1 });
          await outbox.publish(tx, "UserCreated", { userId: "u", email: "e" });
        });
        await waitFor(
          async () => (await deliveriesBy("completed")).length === 1,
        );
        const events = await h.getEvents();
        expect(
          events.find((e) => e.type === "Unhandled")?.fanned_out_at,
        ).toBeNull();
      });

      it("marks events with no handlers fanned out", async () => {
        startProcessor({ handlerMap: baseHandlers });
        await h.transaction((tx) => outbox.publish(tx, "Unhandled", { n: 1 }));
        await waitFor(
          async () => (await h.getEvents())[0].fanned_out_at !== null,
        );
        expect(await h.getDeliveries()).toHaveLength(0);
      });

      it("releases deliveries aborted by shutdown without consuming attempts", async () => {
        let started = 0;
        const processor = startProcessor({
          concurrency: 5,
          handlerMap: {
            ...baseHandlers,
            OrderPlaced: {
              sync: {
                concurrency: {
                  perKey: { key: (e) => e.data.accountId, limit: 1 },
                },
                handler: async (_, { signal }) => {
                  started++;
                  await new Promise((resolve) =>
                    signal.addEventListener("abort", resolve),
                  );
                  throw new Error("aborted");
                },
              },
            },
          },
        });
        await h.transaction(async (tx) => {
          for (let i = 0; i < 3; i++) {
            await outbox.publish(tx, "OrderPlaced", {
              orderId: `o${i}`,
              accountId: "same",
            });
          }
        });
        await waitFor(() => started === 1);
        await delay(50);
        await processor.stop();
        const deliveries = await h.getDeliveries();
        expect(deliveries).toHaveLength(3);
        // The running handler honored the abort signal and was released too
        expect(
          deliveries.every((d) => d.status === "pending" && d.attempts === 0),
        ).toBe(true);
      });

      it("picks up new events immediately on wakeup", async () => {
        if (!h.createWakeupEmitter) return;
        const wakeupEmitter = await h.createWakeupEmitter();
        const processed: number[] = [];
        startProcessor({
          pollingIntervalMs: 60_000,
          wakeupEmitter,
          wakeupThrottleMs: 10,
          handlerMap: {
            ...baseHandlers,
            UserCreated: { email: async () => void processed.push(Date.now()) },
          },
        });
        await delay(100);
        const publishedAt = Date.now();
        await publishUsers(1);
        await waitFor(() => processed.length === 1, { timeoutMs: 2_000 });
        expect(processed[0] - publishedAt).toBeLessThan(1_000);
        await wakeupEmitter.close();
      });
    });
  });
};
