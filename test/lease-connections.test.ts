import { describe, expect, it } from "vitest";
import { dynamoConnection } from "../src/dynamodb/connection.js";
import { plainData } from "../src/lease-renewal.js";
import { mongoConnection } from "../src/mongodb/connection.js";
import {
  drizzleConnection,
  knexConnection,
  pgPoolConnection,
  postgresJsConnection,
  prismaConnection,
  sequelizeConnection,
  typeormConnection,
} from "../src/pg/connection.js";
import { redisConnection } from "../src/redis/connection.js";

// The readers for clients built by real drivers are covered end to end by each store's
// contract test; these cover the shapes the test databases don't produce.

describe("plainData", () => {
  it("keeps what survives a structured clone and drops the rest", () => {
    class Custom {}
    const bytes = new Uint8Array([1]);
    const at = new Date(0);
    expect(
      plainData({
        a: 1,
        fn: () => {},
        sym: Symbol("x"),
        nested: { custom: new Custom(), list: [1, () => {}], bytes, at },
      }),
    ).toEqual({ a: 1, nested: { list: [1, undefined], bytes, at } });
  });
});

describe("Postgres connection readers", () => {
  it("reads a pg.Client's connection parameters", () => {
    expect(
      pgPoolConnection({ connectionParameters: { host: "h", port: 1 } }),
    ).toEqual({ driver: "pg", config: { host: "h", port: 1 } });
  });

  it.each([
    [undefined, "expected a pg.Pool"],
    [{ options: { password: () => "x" } }, "password is a function"],
    [{ options: {} }, "doesn't expose"],
  ])("explains pools it can't read %#", (pool, reason) => {
    expect(pgPoolConnection(pool)).toContain(reason);
  });

  it("reads postgres.js options and refuses a password function", () => {
    expect(postgresJsConnection({})).toContain("doesn't expose");
    expect(postgresJsConnection({ options: { pass: () => "x" } })).toContain(
      "password is a function",
    );
    expect(
      postgresJsConnection({
        options: { host: ["h"], port: [5], user: "u", onnotice: () => {} },
      }),
    ).toEqual({
      driver: "postgres",
      options: { host: ["h"], port: [5], user: "u" },
    });
  });

  it("explains Drizzle databases without a client", () => {
    expect(drizzleConnection({})).toContain("$client");
  });

  it("reads Prisma's driver adapter in each of its forms", () => {
    expect(prismaConnection({})).toContain("no driver adapter");
    expect(
      prismaConnection({
        _engineConfig: { adapter: { config: "postgres://x" } },
      }),
    ).toEqual({ driver: "pg", config: { connectionString: "postgres://x" } });
    expect(
      prismaConnection({
        _engineConfig: {
          adapter: { externalPool: { options: { host: "h" } } },
        },
      }),
    ).toEqual({ driver: "pg", config: { host: "h" } });
    expect(
      prismaConnection({
        _engineConfig: {
          adapter: { config: { options: { host: "p" }, query: () => {} } },
        },
      }),
    ).toEqual({ driver: "pg", config: { host: "p" } });
    expect(prismaConnection({ _engineConfig: { adapter: {} } })).toContain(
      "doesn't expose",
    );
  });

  it("explains Sequelize, Knex and TypeORM instances it can't read", () => {
    expect(sequelizeConnection({})).toContain("doesn't expose");
    expect(
      knexConnection({ client: { config: { connection: () => ({}) } } }),
    ).toContain("is a function");
    expect(knexConnection({ client: {} })).toContain("doesn't expose");
    expect(
      knexConnection({ client: { config: { connection: "postgres://k" } } }),
    ).toEqual({ driver: "pg", config: { connectionString: "postgres://k" } });
    expect(typeormConnection({})).toContain("doesn't expose");
    expect(typeormConnection({ options: { password: () => "x" } })).toContain(
      "password is a function",
    );
  });
});

describe("MongoDB connection reader", () => {
  it("carries auth and TLS options the connection string may not hold", () => {
    expect(mongoConnection({})).toContain("connection string");
    expect(
      mongoConnection({
        s: { url: "mongodb://h" },
        options: {
          tls: true,
          credentials: { username: "u", password: "p", source: "admin" },
          serverApi: { version: "1" },
          replicaSet: "rs0",
        },
      }),
    ).toEqual({
      url: "mongodb://h",
      options: {
        tls: true,
        auth: { username: "u", password: "p" },
        authSource: "admin",
        serverApi: { version: "1" },
      },
    });
  });
});

describe("Redis connection reader", () => {
  const ioredis = (extra: object) => ({ call: () => {}, ...extra });
  const nodeRedis = (options: object) => ({
    sendCommand: () => {},
    options,
  });

  it("uses an override with the client's library", () => {
    expect(
      redisConnection(ioredis({}), { url: "redis://o", options: { db: 1 } }),
    ).toEqual({ library: "ioredis", url: "redis://o", options: { db: 1 } });
  });

  it("reads ioredis clusters and refuses a password function", () => {
    expect(redisConnection({})).toBe("unrecognized Redis client");
    expect(
      redisConnection(
        ioredis({
          isCluster: true,
          startupNodes: [{ host: "a", port: 1 }],
          options: { scaleReads: "master" },
        }),
      ),
    ).toEqual({
      library: "ioredis",
      cluster: [{ host: "a", port: 1 }],
      options: { scaleReads: "master" },
    });
    expect(redisConnection(ioredis({}))).toContain("doesn't expose");
    expect(
      redisConnection(ioredis({ options: { password: () => "x" } })),
    ).toContain("password is a function");
  });

  it("reads node-redis clusters and refuses a credentials provider", () => {
    expect(redisConnection({ sendCommand: () => {} })).toContain(
      "doesn't expose",
    );
    expect(
      redisConnection(
        nodeRedis({ rootNodes: [{ url: "redis://a" }], modules: { x: {} } }),
      ),
    ).toEqual({
      library: "node-redis",
      cluster: [{ url: "redis://a" }],
      options: {},
    });
    expect(
      redisConnection(nodeRedis({ credentialsProvider: { type: "x" } })),
    ).toContain("credentials provider");
  });
});

describe("DynamoDB connection reader", () => {
  const config = (extra: object) => ({
    config: { region: async () => "eu-west-1", ...extra },
  });

  it("leaves expiring credentials to the worker's default chain", async () => {
    expect(await dynamoConnection({})).toContain("doesn't expose");
    expect(
      await dynamoConnection(
        config({
          credentials: async () => ({
            accessKeyId: "a",
            secretAccessKey: "s",
            expiration: new Date(),
          }),
        }),
      ),
    ).toEqual({ region: "eu-west-1" });
    expect(
      await dynamoConnection(
        config({
          credentials: async () => {
            throw new Error("no credentials");
          },
        }),
      ),
    ).toEqual({ region: "eu-west-1" });
    expect(
      await dynamoConnection(
        config({
          isCustomEndpoint: true,
          endpoint: async () => ({
            protocol: "https:",
            hostname: "d",
            path: "/",
          }),
          credentials: async () => ({
            accessKeyId: "a",
            secretAccessKey: "s",
            sessionToken: "t",
          }),
        }),
      ),
    ).toEqual({
      region: "eu-west-1",
      endpoint: "https://d/",
      credentials: {
        accessKeyId: "a",
        secretAccessKey: "s",
        sessionToken: "t",
      },
    });
  });
});
