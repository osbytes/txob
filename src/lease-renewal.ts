import { existsSync } from "node:fs";
import { fileURLToPath, pathToFileURL } from "node:url";
import type { MessagePort, Worker as WorkerThread } from "node:worker_threads";
import type { TxOBWorkerLeaseRenewal } from "./store.js";
import type { Logger, TxOBDelivery } from "./types.js";

/** A delivery's lease, as the renewal worker sees it: the delivery without its event. */
export type LeaseRef = Omit<TxOBDelivery, "event">;

export type LeaseEntry = {
  key: string;
  ref: LeaseRef;
  /** When the lease runs out unless renewed (ms, local clock). */
  expiresAt: number;
};

type SerializedWorkerError = { message: string; name?: string; stack?: string };

type WorkerMessage =
  | { type: "ready" }
  | { type: "init-error"; error: SerializedWorkerError }
  | { type: "error"; error: SerializedWorkerError }
  | { type: "lost"; keys: string[]; reason: "expired" | "renewal" }
  | { type: "renewed"; keys: string[]; expiresAt: number }
  | { type: "closed" };

/** Key of one attempt: a delivery under a specific lease. */
export const leaseKey = (
  lease: Pick<TxOBDelivery, "event_id" | "handler" | "lease_token">,
): string => `${lease.event_id}:${lease.handler}|${lease.lease_token}`;

export const toLeaseRef = ({ event: _, ...ref }: TxOBDelivery): LeaseRef => ref;

/**
 * The file of the function that called the caller of `callerFileUrl`, as a `file:` URL. Works in
 * the ESM and CommonJS builds alike (`import.meta.url` doesn't compile to CommonJS).
 */
const callerFileUrl = (): string | undefined => {
  const original = Error.prepareStackTrace;
  try {
    Error.prepareStackTrace = (_, callSites) => callSites;
    const callSites = new Error().stack as unknown as NodeJS.CallSite[];
    const file = callSites[2]?.getFileName();
    if (!file) return undefined;
    return file.startsWith("file:") ? file : pathToFileURL(file).href;
  } catch {
    return undefined;
  } finally {
    Error.prepareStackTrace = original;
  }
};

/**
 * URL of a module next to the calling module, for a store's `workerLeaseRenewal`: e.g.
 * `siblingModule("./lease-worker.js")` from `pg/store.ts` gives `.../pg/lease-worker.js`. When
 * running from TypeScript source (tests), gives the `.ts` file. `undefined` if it can't be found,
 * e.g. when the app is bundled.
 */
export const siblingModule = (relative: string): string | undefined => {
  const base = callerFileUrl();
  if (!base) return undefined;
  const url = new URL(relative, base);
  if (existsSync(fileURLToPath(url))) return url.href;
  const ts = new URL(relative.replace(/\.js$/, ".ts"), base);
  return existsSync(fileURLToPath(ts)) ? ts.href : undefined;
};

/**
 * A copy of `value` that survives the structured clone into a worker: plain objects, arrays,
 * primitives, Dates and byte arrays. Functions, symbols and other class instances are dropped.
 */
export const plainData = (value: unknown, depth = 0): unknown => {
  if (value === null || typeof value !== "object") {
    return typeof value === "function" || typeof value === "symbol"
      ? undefined
      : value;
  }
  if (depth > 8) return undefined;
  if (value instanceof Date || ArrayBuffer.isView(value)) return value;
  if (Array.isArray(value)) return value.map((v) => plainData(v, depth + 1));
  const proto = Object.getPrototypeOf(value);
  if (proto !== Object.prototype && proto !== null) return undefined;
  const out: Record<string, unknown> = {};
  for (const [key, v] of Object.entries(value)) {
    const copied = plainData(v, depth + 1);
    if (copied !== undefined) out[key] = copied;
  }
  return out;
};

/**
 * Runs in the worker as a CommonJS script (`eval: true`), so the package doesn't need to know
 * where its own files are. It imports the renewer module, keeps the set of leases the main
 * thread posts to it, and renews them on its own timer, which keeps running while the main
 * thread is blocked. Results go back on a dedicated port that the main thread can also read
 * synchronously (`receiveMessageOnPort`) when a handler returns.
 */
const workerSource = String.raw`
const { parentPort, workerData } = require("node:worker_threads");
const { spec, leaseMs, intervalMs, port } = workerData;
const leases = new Map();
const keyOf = (l) => l.event_id + ":" + l.handler + "|" + l.lease_token;
const errorInfo = (e) => ({
  message: e && e.message !== undefined ? String(e.message) : String(e),
  name: e && e.name,
  stack: e && e.stack,
});
const post = (msg) => port.postMessage(msg);
let renewer;
let timer;
let renewing;
let stopping = false;

const renew = async () => {
  const now = Date.now();
  const expired = [];
  for (const [key, lease] of leases) {
    if (now >= lease.expiresAt) {
      leases.delete(key);
      expired.push(key);
    }
  }
  if (expired.length > 0) post({ type: "lost", keys: expired, reason: "expired" });
  const batch = [...leases];
  if (batch.length === 0) return;
  const renewedAt = Date.now();
  try {
    const lost = await renewer.extendLeases(batch.map(([, l]) => l.ref), { leaseMs });
    const lostKeys = new Set((lost || []).map(keyOf));
    const gone = [];
    const kept = [];
    for (const [key, lease] of batch) {
      if (!leases.has(key)) continue; // settled while renewing
      if (lostKeys.has(key)) {
        leases.delete(key);
        gone.push(key);
      } else {
        lease.expiresAt = renewedAt + leaseMs;
        kept.push(key);
      }
    }
    if (gone.length > 0) post({ type: "lost", keys: gone, reason: "renewal" });
    if (kept.length > 0) post({ type: "renewed", keys: kept, expiresAt: renewedAt + leaseMs });
  } catch (error) {
    post({ type: "error", error: errorInfo(error) });
  }
};

const tick = () => {
  if (renewing || stopping) return;
  renewing = renew().finally(() => { renewing = undefined; });
};

const stop = async () => {
  if (stopping) return;
  stopping = true;
  clearInterval(timer);
  await renewing;
  try {
    if (renewer && typeof renewer.close === "function") await renewer.close();
  } catch (error) {
    post({ type: "error", error: errorInfo(error) });
  }
  post({ type: "closed" });
  port.close();
  parentPort.close();
};

parentPort.on("message", (msg) => {
  if (msg.type === "add") {
    for (const l of msg.leases) leases.set(l.key, { ref: l.ref, expiresAt: l.expiresAt });
  } else if (msg.type === "remove") {
    for (const key of msg.keys) leases.delete(key);
  } else if (msg.type === "stop") {
    void stop();
  }
});

(async () => {
  if (spec.module.endsWith(".ts")) {
    // Running from TypeScript source (txob's own tests): resolve its ".js" imports to ".ts"
    const hook = "export async function resolve(s, c, next) { try { return await next(s, c); } catch (e) { if (e && e.code === 'ERR_MODULE_NOT_FOUND' && /^(\\.|file:)/.test(s) && s.endsWith('.js')) return next(s.slice(0, -3) + '.ts', c); throw e; } }";
    require("node:module").register("data:text/javascript," + encodeURIComponent(hook));
  }
  const mod = await import(spec.module);
  const factory = mod.createLeaseRenewer;
  if (typeof factory !== "function") {
    throw new Error("lease renewal module " + spec.module + " has no createLeaseRenewer export");
  }
  renewer = await factory(spec.options);
  if (!renewer || typeof renewer.extendLeases !== "function") {
    throw new Error("createLeaseRenewer in " + spec.module + " did not return an object with extendLeases");
  }
  if (stopping) {
    // Stopped while loading: stop() found no renewer to close
    if (typeof renewer.close === "function") await renewer.close();
    return;
  }
  timer = setInterval(tick, intervalMs);
  post({ type: "ready" });
})().catch((error) => {
  post({ type: "init-error", error: errorInfo(error) });
  stopping = true;
  port.close();
  parentPort.close();
});
`;

export type WorkerLeaseRenewerOpts = {
  spec: TxOBWorkerLeaseRenewal;
  leaseMs: number;
  intervalMs: number;
  logger?: Logger;
  /** The worker renews the leases from now on. */
  onReady(): void;
  /** Leases the worker could not renew in time, or that the store reported lost. */
  onLost(keys: string[]): void;
  onRenewed(keys: string[], expiresAt: number): void;
  /** The worker is gone (failed to start, crashed or exited); renew on the main thread. */
  onFailed(error: unknown): void;
};

const toError = (info: SerializedWorkerError): Error => {
  const error = new Error(info.message);
  if (info.name) error.name = info.name;
  if (info.stack) error.stack = info.stack;
  return error;
};

/**
 * Main-thread side of the worker lease renewer: starts the worker, posts it leases as they are
 * claimed and settled, and relays what it reports.
 */
export class WorkerLeaseRenewer {
  private worker?: WorkerThread;
  private port?: MessagePort;
  private receive?: (port: MessagePort) => { message: unknown } | undefined;
  /** Posted before the worker existed. */
  private pending: (
    | { type: "add"; leases: LeaseEntry[] }
    | { type: "remove"; keys: string[] }
  )[] = [];
  private state: "starting" | "running" | "failed" | "stopping" | "stopped" =
    "starting";
  private closed?: () => void;

  private readonly opts: WorkerLeaseRenewerOpts;

  constructor(opts: WorkerLeaseRenewerOpts) {
    this.opts = opts;
  }

  /** Starts the worker. Never throws: failures are reported through `onFailed`. */
  async start(): Promise<void> {
    let workerThreads: typeof import("node:worker_threads");
    try {
      workerThreads = await import("node:worker_threads");
    } catch (error) {
      this.fail(error);
      return;
    }
    if (this.state !== "starting") return; // stopped while importing
    try {
      const { port1, port2 } = new workerThreads.MessageChannel();
      this.port = port1;
      this.receive = workerThreads.receiveMessageOnPort;
      port1.on("message", (msg: WorkerMessage) => this.handle(msg));
      const worker = new workerThreads.Worker(workerSource, {
        eval: true,
        name: "txob-lease-renewer",
        workerData: {
          spec: {
            module: this.opts.spec.module,
            options: this.opts.spec.options,
          },
          leaseMs: this.opts.leaseMs,
          intervalMs: this.opts.intervalMs,
          port: port2,
        },
        transferList: [port2],
      });
      this.worker = worker;
      // Never what keeps the process alive: the processor's polling loop does that while it runs
      worker.unref();
      port1.unref();
      worker.on("error", (error) => this.fail(error));
      worker.on("exit", (code) => {
        // Drain what it said before exiting (e.g. its init error)
        this.sync();
        if (this.state === "stopping" || this.state === "stopped") {
          this.closed?.();
          return;
        }
        this.fail(new Error(`lease renewal worker exited with code ${code}`));
      });
      for (const msg of this.pending) worker.postMessage(msg);
      this.pending = [];
    } catch (error) {
      this.fail(error);
    }
  }

  get running(): boolean {
    return this.state === "running";
  }

  add(leases: LeaseEntry[]): void {
    if (leases.length === 0) return;
    this.post({ type: "add", leases });
  }

  remove(keys: string[]): void {
    if (keys.length === 0) return;
    this.post({ type: "remove", keys });
  }

  /**
   * Applies what the worker has reported but the main thread hasn't seen yet, e.g. a lease lost
   * while a handler blocked the event loop. Synchronous.
   */
  sync(): void {
    if (!this.port || !this.receive) return;
    for (;;) {
      const received = this.receive(this.port);
      if (!received) return;
      this.handle(received.message as WorkerMessage);
    }
  }

  /** Stops the worker, closing the renewer. Resolves once it has exited. */
  async stop(timeoutMs = 5_000): Promise<void> {
    if (this.state === "stopped" || this.state === "stopping") return;
    const worker = this.worker;
    const alive = this.state !== "failed" && worker !== undefined;
    this.state = "stopping";
    this.pending = [];
    if (alive) {
      let timer: NodeJS.Timeout | undefined;
      await Promise.race([
        new Promise<void>((resolve) => {
          this.closed = resolve;
          worker.postMessage({ type: "stop" });
        }),
        new Promise<void>((resolve) => {
          timer = setTimeout(resolve, timeoutMs);
        }),
      ]);
      clearTimeout(timer);
    }
    await worker?.terminate().catch(() => {});
    this.port?.close();
    this.state = "stopped";
  }

  private post(
    msg:
      | { type: "add"; leases: LeaseEntry[] }
      | { type: "remove"; keys: string[] },
  ): void {
    if (
      this.state === "failed" ||
      this.state === "stopping" ||
      this.state === "stopped"
    ) {
      return;
    }
    if (this.worker) this.worker.postMessage(msg);
    else this.pending.push(msg);
  }

  private handle(msg: WorkerMessage): void {
    switch (msg.type) {
      case "ready":
        if (this.state !== "starting") return;
        this.state = "running";
        this.opts.logger?.debug("lease renewal worker started");
        this.opts.onReady();
        return;
      case "init-error":
        this.fail(toError(msg.error));
        return;
      case "error":
        this.opts.logger?.error(
          { error: toError(msg.error) },
          "error extending delivery leases (worker)",
        );
        return;
      case "lost":
        this.opts.onLost(msg.keys);
        return;
      case "renewed":
        this.opts.onRenewed(msg.keys, msg.expiresAt);
        return;
      case "closed":
        this.closed?.();
        return;
    }
  }

  private fail(error: unknown): void {
    if (
      this.state === "failed" ||
      this.state === "stopping" ||
      this.state === "stopped"
    ) {
      return;
    }
    this.state = "failed";
    this.pending = [];
    void this.worker?.terminate().catch(() => {});
    this.port?.close();
    this.opts.onFailed(error);
  }
}
