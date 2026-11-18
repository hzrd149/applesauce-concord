import { expect } from "@std/expect";
import { it } from "@std/testing/bdd";
import { FakeTime } from "@std/testing/time";
import { settle, waitFor } from "./settle.ts";

it("settle drains deep runnable promise chains, including chains they enqueue", async () => {
  let completed = false;
  let chain = Promise.resolve();
  for (let i = 0; i < 100; i++) chain = chain.then(() => {});
  void chain.then(() => {
    void Promise.resolve().then(() => completed = true);
  });
  await settle();
  expect(completed).toBe(true);
});

it("waitFor yields to timers and waits for an asynchronous condition", async () => {
  let ready = false;
  setTimeout(() => ready = true, 0);
  await waitFor(() => Promise.resolve(ready));
  expect(ready).toBe(true);
});

it("waitFor fails with a bounded timeout instead of leaving a timer running", async () => {
  await expect(waitFor(() => false, 0)).rejects.toThrow("Test condition did not become ready");
});

it("settle works under fake time without firing scheduled timers or advancing time", async () => {
  using time = new FakeTime(1_000);
  let fired = false;
  const timer = setTimeout(() => fired = true, 200);
  try {
    await settle();
    expect(fired).toBe(false);
    expect(time.now).toBe(1_000);
    time.tick(200);
    expect(fired).toBe(true);
  } finally {
    clearTimeout(timer);
  }
});
