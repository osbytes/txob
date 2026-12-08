import { describe, expect, it } from "vitest";
import {
  createEventProcessor,
  type TxOBBackoffContext,
  type TxOBHandlerDefaults,
  type TxOBWorkerLeaseRenewal,
} from "../src/index.js";
import { createMemoryStore } from "../src/memory/index.js";
import { createOutbox } from "../src/outbox.js";
import { busyWait, delay, schema, waitFor } from "./helpers.js";

const fixture = new URL("./fixtures/lease-renewal.mjs", import.meta.url).href;

describe("worker lease renewer", () => {
  const eventSchemas = { E: schema<{ k: string }>() };

  const setup = async (
    handler: () => Promise<void>,
    opts: {
      /** What the store's `workerLeaseRenewal` returns. */
      renewal?: TxOBWorkerLeaseRenewal | string;
      leaseRenewal?: "worker" | "main-thread";
      leaseMs?: number;
      handlerDefaults?: TxOBHandlerDefaults;
      maxAttempts?: number;
    } = {},
  ) => {
    const store = createMemoryStore();
    let described = 0;
    // The memory store can't be shared with a worker; stand in for a store that can
    const workerLeaseRenewal = () => {
      described++;
      return opts.renewal;
    };
    const logs: { level: string; msg: unknown; ctx: unknown }[] = [];
    const log =
      (level: string) =>
      (ctx: unknown, msg?: unknown): void => {
        logs.push({ level, ctx, msg: msg ?? ctx });
      };
    const processor = createEventProcessor({
      store: { ...store, workerLeaseRenewal },
      eventSchemas,
      handlerMap: {
        E: {
          h: opts.handlerDefaults
            ? handler
            : { handler, retry: { maxAttempts: opts.maxAttempts ?? 1 } },
        },
      },
      handlerDefaults: opts.handlerDefaults,
      pollingIntervalMs: 10,
      leaseMs: opts.leaseMs ?? 300,
      leaseRenewal: opts.leaseRenewal,
      logger: {
        debug: log("debug"),
        info: log("info"),
        warn: log("warn"),
        error: log("error"),
      },
    });
    processor.start();
    const publish = () =>
      store.transaction((tx) =>
        createOutbox({ eventSchemas, store }).publish(tx, "E", { k: "a" }),
      );
    return { store, processor, logs, publish, described: () => described };
  };

  it("renews from the worker while a handler blocks the event loop", async () => {
    const renewals = new SharedArrayBuffer(8);
    const count = new Int32Array(renewals);
    let renewedWhileBlocked = 0;
    const { store, processor, logs, publish } = await setup(
      async () => {
        const before = Atomics.load(count, 0);
        busyWait(600);
        renewedWhileBlocked = Atomics.load(count, 0) - before;
      },
      {
        leaseMs: 300,
        renewal: { module: fixture, options: { renewals } },
      },
    );
    await waitFor(() =>
      logs.some((l) => l.msg === "lease renewal worker started"),
    );
    await publish();
    await waitFor(() =>
      store.getDeliveries().some((d) => d.status !== "pending"),
    );
    await processor.stop();
    // Renewed every leaseMs / 3 while the main thread spun
    expect(renewedWhileBlocked).toBeGreaterThanOrEqual(2);
    expect(store.getDeliveries()).toMatchObject([
      { status: "completed", attempts: 1 },
    ]);
    // stop() closed the renewer
    expect(Atomics.load(count, 1)).toBe(1);
  });

  it("detects a lease lost while the handler blocked the event loop and records why", async () => {
    const renewals = new SharedArrayBuffer(8);
    const { store, processor, logs, publish } = await setup(
      async () => {
        // Synchronous through to the end: nothing else runs on the main thread before the
        // result is recorded, so only the worker can know the lease was lost
        busyWait(600);
      },
      {
        leaseMs: 300,
        renewal: { module: fixture, options: { renewals, lose: true } },
      },
    );
    await waitFor(() =>
      logs.some((l) => l.msg === "lease renewal worker started"),
    );
    await publish();
    await waitFor(() =>
      store.getDeliveries().some((d) => d.status !== "pending"),
    );
    await processor.stop();
    const [delivery] = store.getDeliveries();
    expect(delivery).toMatchObject({ status: "dead", attempts: 1 });
    expect(delivery.last_error).toMatchObject({
      name: "LeaseLostError",
      message: expect.stringMatching(
        /^delivery lease lost after the handler ran for \d+ms \(leaseMs: 300\)/,
      ),
    });
    expect(logs).toContainEqual(
      expect.objectContaining({
        level: "warn",
        msg: "delivery lease lost; result discarded",
      }),
    );
  });

  const fellBack = (logs: { msg: unknown }[]) =>
    logs.some(
      (l) =>
        l.msg ===
        "lease renewal worker failed; renewing leases on the main thread",
    );

  it("falls back to renewing on the main thread when the worker module is missing", async () => {
    const { store, processor, logs, publish } = await setup(async () => {}, {
      renewal: {
        module: new URL("./fixtures/missing.mjs", import.meta.url).href,
        options: {},
      },
    });
    await waitFor(() => fellBack(logs));
    await publish();
    await waitFor(() =>
      store.getDeliveries().some((d) => d.status === "completed"),
    );
    await processor.stop();
  });

  it("falls back when the module has no createLeaseRenewer", async () => {
    const { processor, logs } = await setup(async () => {}, {
      renewal: {
        module: new URL("./fixtures/no-renewer.mjs", import.meta.url).href,
        options: {},
      },
    });
    await waitFor(() => fellBack(logs));
    await processor.stop();
    const failure = logs.find((l) => l.level === "error")!;
    expect((failure.ctx as { error: Error }).error.message).toContain(
      "has no createLeaseRenewer export",
    );
  });

  it("falls back when the worker can't connect", async () => {
    const { processor, logs } = await setup(async () => {}, {
      renewal: {
        module: fixture,
        options: { renewals: new SharedArrayBuffer(8), fail: true },
      },
    });
    await waitFor(() => fellBack(logs));
    await processor.stop();
    const failure = logs.find((l) => l.level === "error")!;
    expect((failure.ctx as { error: Error }).error.message).toBe(
      "connection refused",
    );
  });

  it("warns and renews on the main thread when the store can't be recreated in a worker", async () => {
    const { store, processor, logs, publish } = await setup(async () => {}, {
      renewal: "the client doesn't expose its settings",
    });
    await waitFor(() =>
      logs.some(
        (l) =>
          l.level === "warn" &&
          l.msg ===
            "can't renew leases from a worker thread; renewing them on the main thread",
      ),
    );
    expect(logs.find((l) => l.level === "warn")!.ctx).toEqual({
      reason: "the client doesn't expose its settings",
    });
    await publish();
    await waitFor(() =>
      store.getDeliveries().some((d) => d.status === "completed"),
    );
    await processor.stop();
  });

  it('doesn\'t start a worker with leaseRenewal: "main-thread"', async () => {
    const { processor, described } = await setup(async () => {}, {
      renewal: { module: fixture, options: {} },
      leaseRenewal: "main-thread",
    });
    await delay(50);
    await processor.stop();
    expect(described()).toBe(0);
  });

  it("records why an attempt was discarded when the main-thread timer lets the lease lapse", async () => {
    // The bug the worker renewer fixes: the handler blocks past leaseMs, then awaits (e.g. a
    // database write), which lets the overdue renewal timer find the lease expired
    const { store, processor, publish } = await setup(async () => {
      busyWait(600);
      await delay(20);
    });
    await publish();
    await waitFor(() => store.getDeliveries().some((d) => d.status === "dead"));
    await processor.stop();
    const [delivery] = store.getDeliveries();
    // Recorded by the lease-lost attempt itself, or, if the delivery was reclaimed first, by
    // the next attempt's "max attempts exceeded", which says why the last attempt failed
    expect(delivery.last_error?.message).toMatch(
      /lease lost after the handler ran for \d+ms/,
    );
  });
  it("counts lease-lost attempts against handlerDefaults.retry and retries them with its backoff", async () => {
    const backoffs: { attempt: number; error?: string }[] = [];
    let attempts = 0;
    const { store, processor, publish } = await setup(
      async () => {
        attempts++;
        // Every attempt is lost: the renewer reports the lease gone while the handler blocks
        busyWait(300);
      },
      {
        leaseMs: 150,
        renewal: {
          module: fixture,
          options: { renewals: new SharedArrayBuffer(8), lose: true },
        },
        handlerDefaults: {
          retry: {
            maxAttempts: 3,
            backoff: ({ attempt, error }: TxOBBackoffContext<unknown>) => {
              backoffs.push({ attempt, error: (error as Error).name });
              return 1;
            },
          },
        },
      },
    );
    await publish();
    await waitFor(
      () => store.getDeliveries().some((d) => d.status === "dead"),
      {
        timeoutMs: 10_000,
      },
    );
    await processor.stop();
    expect(attempts).toBe(3);
    expect(store.getDeliveries()).toMatchObject([
      { status: "dead", attempts: 3, last_error: { name: "LeaseLostError" } },
    ]);
    expect(backoffs).toEqual([
      { attempt: 1, error: "LeaseLostError" },
      { attempt: 2, error: "LeaseLostError" },
    ]);
  });
});
