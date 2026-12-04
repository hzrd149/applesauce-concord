import { expect } from "@std/expect";
import { it } from "@std/testing/bdd";
import { deferred } from "@/client/__tests__/test-utils.ts";
import { WriteOperation } from "@/client/runtime/write-operation.ts";
import { trackedAbort } from "@/client/__tests__/abort-tracking.ts";

it("cancels only this caller's preparation wait, leaving shared readiness usable", async () => {
  const ready = deferred();
  const caller = new AbortController();
  const operation = new WriteOperation(caller.signal);
  const failure = operation.wait(ready.promise).catch((error: unknown) => error);
  caller.abort();
  expect(await failure).toBe(caller.signal.reason);
  ready.resolve();
  await ready.promise;
  await expect(new WriteOperation().wait(ready.promise)).resolves.toBeUndefined();
});

it("keeps multi-step completion owned after the first durable invocation", async () => {
  const durable = deferred();
  const caller = new AbortController();
  const operation = new WriteOperation(caller.signal);
  operation.commit();
  const settled = operation.wait(durable.promise);
  caller.abort();
  operation.check();
  operation.commit();
  durable.resolve();
  await settled;
});

it("refuses an already aborted operation before committing any effect", () => {
  const caller = new AbortController();
  caller.abort();
  const operation = new WriteOperation(caller.signal);
  expect(() => operation.commit()).toThrow(DOMException);
});

it("releases caller listeners after settled preparation, cancellation and commitment", async () => {
  const caller = trackedAbort();
  const operation = new WriteOperation(caller.signal);
  await operation.wait(Promise.resolve("ready"));
  expect(caller.listeners()).toBe(0);
  await expect(operation.wait(Promise.reject(new Error("prepare failed")))).rejects.toThrow("prepare failed");
  expect(caller.listeners()).toBe(0);
  const remove = operation.onAbort(() => {
    throw new Error("committed work must not observe caller cancellation");
  });
  expect(caller.listeners()).toBe(1);
  operation.commit();
  expect(caller.listeners()).toBe(0);
  remove();
  caller.controller.abort();
  operation.check();

  const cancelled = trackedAbort();
  const ready = deferred();
  const pending = new WriteOperation(cancelled.signal).wait(ready.promise).catch((error: unknown) => error);
  expect(cancelled.listeners()).toBe(1);
  cancelled.controller.abort();
  expect(await pending).toBe(cancelled.signal.reason);
  expect(cancelled.listeners()).toBe(0);
  ready.resolve();
});
