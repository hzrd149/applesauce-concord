import type { Debugger } from "applesauce-core";
import { expect } from "@std/expect";
import { it } from "@std/testing/bdd";
import { startupFailure, type StartupRecord, StartupTrace } from "@/client/sync/startup-trace.ts";

function capture(enabled = true) {
  const records: StartupRecord[] = [];
  const log = Object.assign((_format: string, record: StartupRecord) => records.push(record), {
    enabled,
    extend: () => log,
  }) as unknown as Debugger;
  return { log, records };
}

it("timestamps diagnostic phases independently of protocol time and clamps numeric counters", () => {
  const { log, records } = capture();
  let monotonic = 10;
  let wall = 1_000;
  const trace = new StartupTrace(log, { wall: () => wall, monotonic: () => monotonic });
  trace.mark("replay", "started");
  monotonic += 25;
  wall -= 100;
  trace.mark("replay", "finished", { count: 99_999, relay: -1 });
  expect(records[0].elapsedMs).toBe(0);
  expect(records[1]).toEqual({
    run: records[0].run,
    scope: "stream",
    atMs: 900,
    elapsedMs: 25,
    phase: "replay",
    outcome: "finished",
    count: 65_535,
  });
});

it("copies only safe scalar diagnostic fields and never serializes errors or arbitrary caller properties", async () => {
  const { log, records } = capture();
  const trace = new StartupTrace(log);
  const secret = "secret-key-or-raw-event";
  trace.mark(
    "dependencies",
    "started",
    {
      count: 2,
      reason: secret,
      error: new Error(secret),
      event: { content: secret },
      key: secret,
      url: `wss://${secret}`,
    } as unknown as Parameters<StartupTrace["mark"]>[2],
  );
  const failure = Promise.reject(new Error(secret));
  expect(trace.watch("auth-handler", () => failure)).toBe(failure);
  await failure.catch(() => {});
  expect(JSON.stringify(records)).not.toContain(secret);
  expect(records.at(-1)?.outcome).toBe("error");
});

it("bounds diagnostic output without keeping a growing event log", () => {
  const { log, records } = capture();
  const trace = new StartupTrace(log);
  for (let i = 0; i < 1_000; i++) trace.mark("request", "started");
  expect(records).toHaveLength(257);
  expect(records.filter(({ outcome }) => outcome === "limited")).toHaveLength(1);
  expect(records.at(-1)?.outcome).toBe("limited");
});

it("does not replace return values, exceptions or rejected promises and ignores logger failures", async () => {
  const { log } = capture();
  const trace = new StartupTrace(log);
  const value = {};
  expect(trace.watch("capability", () => value)).toBe(value);
  const failure = new Error("do not render");
  expect(() =>
    trace.watch("capability", () => {
      throw failure;
    })
  ).toThrow("do not render");
  const throwing = Object.assign(() => {
    throw failure;
  }, { enabled: true, extend: () => throwing }) as unknown as Debugger;
  const broken = new StartupTrace(throwing);
  expect(() => broken.mark("usable", "accepted")).not.toThrow();
  const original = Promise.resolve(value);
  expect(broken.watch("capability", () => original)).toBe(original);
  await original;
});

it("disabled diagnostics leave the original operation alone and emit nothing", () => {
  const { log, records } = capture(false);
  const trace = new StartupTrace(log);
  const value = {};
  expect(trace.watch("capability", () => value)).toBe(value);
  trace.mark("startup", "started");
  expect(records).toHaveLength(0);
});

it("classifies installed AUTH and stall failures without publishing their names or messages", () => {
  const auth = new Error("secret payload");
  auth.name = "AuthTimeoutError";
  expect(startupFailure(auth)).toBe("auth");
  expect(startupFailure(new Error("Sync loader timed out waiting for progress from wss://secret"))).toBe("timeout");
  expect(startupFailure(new Error("secret arbitrary failure"))).toBe("other");
  expect(startupFailure({ message: "timeout" })).toBe("other");
});

for (const failure of ["extend", "enabled"] as const) {
  it(`a throwing logger ${failure} cannot stop or repeat an observed operation`, () => {
    const log: Debugger = Object.assign(() => {}, {
      namespace: "throwing",
      enabled: true,
      extend: (): Debugger => {
        if (failure === "extend") throw new Error("secret logger failure");
        return log;
      },
    });
    // Object.assign evaluates getters; build the dynamic enabled getter on the final debugger instead.
    if (failure === "enabled") {
      Object.defineProperty(log, "enabled", {
        get: () => {
          throw new Error("secret logger failure");
        },
      });
    }
    const trace = new StartupTrace(log);
    let calls = 0;
    const result = {};
    expect(trace.watch("capability", () => {
      calls++;
      return result;
    })).toBe(result);
    expect(calls).toBe(1);
    expect(() => trace.mark("usable", "accepted")).not.toThrow();
  });
}
