import { describe, it, expect } from "vitest";
import { TxOBError, ErrorUnprocessableEventHandler } from "./error.js";

describe("TxOBError", () => {
  it("sets message and optional backoffUntil", () => {
    const until = new Date("2030-01-01");
    const err = new TxOBError("rate limited", { backoffUntil: until });
    expect(err.message).toBe("rate limited");
    expect(err.backoffUntil).toBe(until);
  });

  it("preserves cause when provided", () => {
    const cause = new Error("upstream");
    const err = new TxOBError("wrapped", { cause });
    expect(err.cause).toBe(cause);
  });
});

describe("ErrorUnprocessableEventHandler", () => {
  it("wraps the original error and exposes it", () => {
    const inner = new Error("bad payload");
    const err = new ErrorUnprocessableEventHandler(inner);
    expect(err.message).toBe("unprocessable event handler: bad payload");
    expect(err.error).toBe(inner);
  });
});

describe("instanceof across copies of the package", () => {
  it("recognizes errors from another copy of the module, as with the ESM and CommonJS builds", async () => {
    // A query string makes the bundler load a second, separate instance of the module
    const other = (await import(
      // @ts-expect-error a module id with a query string has no types
      "./error.js?copy"
    )) as typeof import("./error.js");
    expect(other.ErrorUnprocessableEventHandler).not.toBe(
      ErrorUnprocessableEventHandler,
    );
    expect(
      new other.ErrorUnprocessableEventHandler(new Error("x")),
    ).toBeInstanceOf(ErrorUnprocessableEventHandler);
    expect(new other.TxOBError("x")).toBeInstanceOf(TxOBError);
    expect(new other.TxOBError("x")).not.toBeInstanceOf(
      ErrorUnprocessableEventHandler,
    );
    expect(new Error("x")).not.toBeInstanceOf(TxOBError);
  });

  it("keeps the default instanceof for subclasses", () => {
    class RateLimited extends TxOBError {}
    expect(new RateLimited("x")).toBeInstanceOf(TxOBError);
    expect(new RateLimited("x")).toBeInstanceOf(RateLimited);
    expect(new TxOBError("x")).not.toBeInstanceOf(RateLimited);
  });
});
