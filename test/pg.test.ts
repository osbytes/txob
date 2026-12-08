import { randomBytes } from "node:crypto";
import pg from "pg";
import { describe, expect, it } from "vitest";
import {
  createPgStore,
  createPgWakeupEmitter,
  getMigrationSql,
  migrate,
  pgLeaseRenewer,
} from "../src/pg/index.js";
import { createEventProcessor, createOutbox } from "../src/index.js";
import { runStoreContract } from "./contract.js";
import { busyWait, delay, schema, waitFor } from "./helpers.js";

/**
 * Integration tests against a real Postgres. Skipped unless TXOB_TEST_PG_URL is set, e.g.
 *   docker run --rm -e POSTGRES_PASSWORD=txob -p 54329:5432 postgres:17-alpine
 *   TXOB_TEST_PG_URL=postgres://postgres:txob@localhost:54329/postgres pnpm test
 */
const connectionString = process.env.TXOB_TEST_PG_URL;

describe.skipIf(!connectionString)("postgres", () => {
  const createIsolated = async () => {
    // Unique names per test so tests don't share tables or NOTIFY channels
    const tablePrefix = `t${randomBytes(4).toString("hex")}_`;
    const channel = `${tablePrefix}wakeup`;
    const pool = new pg.Pool({ connectionString, max: 20 });
    await migrate(pool, { tablePrefix, channel });
    return { pool, tablePrefix, channel };
  };

  runStoreContract("postgres", async () => {
    const { pool, tablePrefix, channel } = await createIsolated();
    const store = createPgStore({ pool, tablePrefix });
    return {
      store,
      transaction: async (fn) => {
        const client = await pool.connect();
        try {
          await client.query("BEGIN");
          const result = await fn(client);
          await client.query("COMMIT");
          return result;
        } catch (error) {
          await client.query("ROLLBACK");
          throw error;
        } finally {
          client.release();
        }
      },
      getDeliveries: async () =>
        (await pool.query(`SELECT * FROM ${tablePrefix}deliveries`)).rows,
      getEvents: async () =>
        (
          await pool.query(
            `SELECT id, type, fanned_out_at FROM ${tablePrefix}events`,
          )
        ).rows,
      createWakeupEmitter: () =>
        createPgWakeupEmitter({
          listenClientConfig: { connectionString },
          channel,
        }),
      deleteEvent: async (id) => {
        await pool.query(`DELETE FROM ${tablePrefix}events WHERE id = $1`, [
          id,
        ]);
      },
      teardown: async () => {
        await pool.query(
          `DROP TABLE ${tablePrefix}deliveries, ${tablePrefix}events, ${tablePrefix}rate_limit_claims; DROP FUNCTION ${tablePrefix}notify`,
        );
        await pool.end();
      },
    };
  });

  describe("wakeup emitter", () => {
    it("survives losing its connection and reports it to error listeners", async () => {
      const channel = `w${randomBytes(4).toString("hex")}`;
      const pool = new pg.Pool({ connectionString });
      const quiet = await createPgWakeupEmitter({
        listenClientConfig: { connectionString },
        channel,
      });
      const watched = await createPgWakeupEmitter({
        listenClientConfig: { connectionString },
        channel,
      });
      const errors: Error[] = [];
      watched.on("error", (err) => errors.push(err));
      try {
        await pool.query(
          `SELECT pg_terminate_backend(pid) FROM pg_stat_activity WHERE query = $1`,
          [`LISTEN "${channel}"`],
        );
        await new Promise((resolve) => setTimeout(resolve, 200));
        expect(errors.length).toBeGreaterThan(0);
      } finally {
        await pool.end();
      }
      void quiet;
    });
  });

  describe("tables created before 0.6", () => {
    it("explains the missing defer_until column instead of failing with a bare SQL error", async () => {
      const { pool, tablePrefix } = await createIsolated();
      try {
        await pool.query(
          `ALTER TABLE ${tablePrefix}events DROP COLUMN defer_until`,
        );
        const store = createPgStore({ pool, tablePrefix });
        const outbox = createOutbox({
          eventSchemas: { E: schema<{ n: number }>() },
          store,
        });
        const expected =
          /events" has no defer_until column\..*ADD COLUMN IF NOT EXISTS defer_until TIMESTAMPTZ \(see MIGRATING\.md\)/;
        await expect(outbox.publish(pool, "E", { n: 1 })).rejects.toThrow(
          expected,
        );
        await expect(
          store.claimEventsForFanout({
            types: ["E"],
            limit: 1,
            leaseMs: 1_000,
          }),
        ).rejects.toThrow(expected);
        await expect(
          store.claimDeliveries({
            slots: [{ event_type: "E", handler: "h", limit: 1 }],
            limit: 1,
            leaseMs: 1_000,
          }),
        ).rejects.toThrow(expected);
      } finally {
        await pool.query(
          `DROP TABLE ${tablePrefix}deliveries, ${tablePrefix}events, ${tablePrefix}rate_limit_claims; DROP FUNCTION ${tablePrefix}notify`,
        );
        await pool.end();
      }
    });
  });

  describe("migrate", () => {
    it("is idempotent and safe to run concurrently", async () => {
      const { pool, tablePrefix } = await createIsolated();
      try {
        await Promise.all([
          migrate(pool, { tablePrefix }),
          migrate(pool, { tablePrefix }),
          migrate(pool, { tablePrefix }),
        ]);
        const tables = await pool.query(
          `SELECT tablename FROM pg_tables WHERE tablename LIKE $1 ORDER BY tablename`,
          [`${tablePrefix}%`],
        );
        expect(tables.rows.map((r) => r.tablename)).toEqual([
          `${tablePrefix}deliveries`,
          `${tablePrefix}events`,
          `${tablePrefix}rate_limit_claims`,
        ]);
      } finally {
        await pool.query(
          `DROP TABLE ${tablePrefix}deliveries, ${tablePrefix}events, ${tablePrefix}rate_limit_claims; DROP FUNCTION ${tablePrefix}notify`,
        );
        await pool.end();
      }
    });

    it("supports a custom schema", async () => {
      const pool = new pg.Pool({ connectionString });
      const schemaName = `s${randomBytes(4).toString("hex")}`;
      try {
        await pool.query(`CREATE SCHEMA ${schemaName}`);
        await migrate(pool, { schema: schemaName });
        const tables = await pool.query(
          `SELECT tablename FROM pg_tables WHERE schemaname = $1 ORDER BY tablename`,
          [schemaName],
        );
        expect(tables.rows.map((r) => r.tablename)).toEqual([
          "txob_deliveries",
          "txob_events",
          "txob_rate_limit_claims",
        ]);
      } finally {
        await pool.query(`DROP SCHEMA ${schemaName} CASCADE`);
        await pool.end();
      }
    });

    it("escapes identifiers in generated SQL", () => {
      const sql = getMigrationSql({
        schema: 'we"ird',
        tablePrefix: "p_",
        channel: "c'h",
      });
      expect(sql).toContain('"we""ird"."p_events"');
      expect(sql).toContain("pg_notify('c''h'");
    });
  });
  describe("handlers that block the event loop past leaseMs", () => {
    // Blocks for longer than the lease, then awaits like a database write would
    const handler = async () => {
      busyWait(2_500);
      await delay(20);
    };

    const run = async (opts: { worker: boolean }) => {
      const { pool, tablePrefix } = await createIsolated();
      const eventSchemas = { E: schema<{ k: string }>() };
      const store = createPgStore({ pool, tablePrefix });
      const logs: unknown[] = [];
      const processor = createEventProcessor({
        store,
        eventSchemas,
        handlerMap: { E: { h: { handler, retry: { maxAttempts: 1 } } } },
        leaseMs: 1_000,
        pollingIntervalMs: 20,
        leaseRenewer: opts.worker
          ? pgLeaseRenewer({
              connectionString,
              tablePrefix,
              // The source module (run with Node's type stripping); apps use the default,
              // txob/pg/lease-renewer
              module: new URL("../src/pg/lease-renewer.ts", import.meta.url),
            })
          : undefined,
        logger: {
          debug: (ctx: unknown, msg?: unknown) => logs.push(msg ?? ctx),
          info: () => {},
          warn: () => {},
          error: (ctx: unknown, msg?: unknown) => logs.push(msg ?? ctx),
        },
      });
      try {
        processor.start();
        if (opts.worker) {
          await waitFor(() => logs.includes("lease renewer worker started"), {
            timeoutMs: 10_000,
          });
        }
        await createOutbox({ eventSchemas, store }).publish(pool, "E", {
          k: "a",
        });
        const settled = async () =>
          (
            await pool.query(
              `SELECT status, attempts, last_error FROM ${tablePrefix}deliveries WHERE status <> 'pending'`,
            )
          ).rows;
        await waitFor(async () => (await settled()).length > 0, {
          timeoutMs: 15_000,
        });
        await processor.stop();
        return { rows: await settled(), logs };
      } finally {
        await pool.query(
          `DROP TABLE ${tablePrefix}deliveries, ${tablePrefix}events, ${tablePrefix}rate_limit_claims; DROP FUNCTION ${tablePrefix}notify`,
        );
        await pool.end();
      }
    };

    it("lose their lease with the main-thread renewal timer, and the dead delivery says why", async () => {
      const { rows } = await run({ worker: false });
      expect(rows).toMatchObject([{ status: "dead" }]);
      expect(rows[0].last_error.message).toMatch(
        /lease lost after the handler ran for \d+ms \(leaseMs: 1000\)/,
      );
    }, 30_000);

    it("complete on their first attempt with the worker lease renewer", async () => {
      const { rows, logs } = await run({ worker: true });
      expect(rows).toMatchObject([
        { status: "completed", attempts: 1, last_error: null },
      ]);
      expect(logs).not.toContain(
        "lease renewer worker failed; renewing leases on the main thread",
      );
    }, 30_000);
  });
});
