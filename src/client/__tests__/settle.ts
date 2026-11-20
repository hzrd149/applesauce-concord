// Deno exposes setImmediate after the npm compatibility layer loads. Like the
// model runner, type only the API we use rather than depending on Node typings.
import "rxjs";

const { setImmediate } = globalThis as unknown as { setImmediate(callback: () => void): unknown };

/**
 * Drain runnable promise chains through an event-loop turn, without sleeping.
 * This does not wait for timers, I/O, parked signers, or scheduled retries:
 * await their completion explicitly, or advance the test clock instead.
 */
export function settle(): Promise<void> {
  return new Promise((resolve) => setImmediate(resolve));
}

/** Poll an explicit condition, returning false at the deadline so callers can assert on the outcome. */
export async function pollUntil(ready: () => boolean | Promise<boolean>, timeoutMs = 3_000): Promise<boolean> {
  const deadline = performance.now() + timeoutMs;
  while (!await ready()) {
    if (performance.now() >= deadline) return false;
    await new Promise<void>((resolve) => setTimeout(resolve, 0));
  }
  return true;
}

/** Wait for an explicit condition, yielding to timers between checks; fail rather than hang. */
export async function waitFor(ready: () => boolean | Promise<boolean>, timeoutMs = 3_000): Promise<void> {
  if (!await pollUntil(ready, timeoutMs)) throw new Error(`Test condition did not become ready within ${timeoutMs} ms`);
}
