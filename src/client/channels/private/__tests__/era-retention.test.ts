import { expect } from "@std/expect";
import { describe, it } from "@std/testing/bdd";
import { BehaviorSubject } from "rxjs";
import type { CommunityState, JoinMaterial, VerifiedControlHead } from "@/types.ts";
import { PrivateEraRetention } from "@/client/channels/private/era-retention.ts";

const id = "12".repeat(32);

function harness(options: { private: boolean; restored?: boolean; head?: boolean; live?: boolean }) {
  const changes = new BehaviorSubject<void>(undefined);
  let live = options.live ?? true;
  let held = true;
  let channelPrivate = options.private;
  let head = options.head ?? true;
  const calls: Array<{ resolve(): void }> = [];
  const retention = new PrivateEraRetention({
    restored: options.restored ? [id] : [],
    changes$: changes,
    state: () =>
      ({
        everyone: {},
        channels: [{ channel_id: id, name: "x", private: channelPrivate }],
        controlVerification: { heads: head ? new Map([[id, { hash: "aa" } as VerifiedControlHead]]) : new Map() },
      }) as unknown as CommunityState,
    material: () => ({ channels: held ? [{ id, key: "34".repeat(32), epoch: 1, name: "x" }] : [] }) as JoinMaterial,
    live: () => live,
    active: () => true,
    convert: () => new Promise<void>((resolve) => calls.push({ resolve })),
  });
  return {
    retention,
    calls,
    emit: () => changes.next(),
    setLive: (value: boolean) => (live = value, changes.next()),
    setPrivate: (value: boolean) => (channelPrivate = value, changes.next()),
    setHead: (value: boolean) => (head = value, changes.next()),
    drop: () => (held = false, changes.next()),
    settle: async (index: number) => {
      calls[index]!.resolve();
      await new Promise((resolve) => setTimeout(resolve, 0));
    },
  };
}

describe("PrivateEraRetention", () => {
  it("retries an attempt when authority went pending and live again while it was in flight", async () => {
    const h = harness({ private: true });
    h.setPrivate(false);
    expect(h.calls.length).toBe(1);
    expect(h.retention.converting(id)).toBe(true);
    // Same head; only liveness moved. The stale attempt must not swallow the re-announced live evidence.
    h.setLive(false);
    h.setLive(true);
    expect(h.calls.length).toBe(1);
    await h.settle(0);
    expect(h.calls.length).toBe(2);
    await h.settle(1);
    expect(h.retention.converting(id)).toBe(false);
    h.retention.dispose();
  });

  it("does not retry an attempt nothing re-announced while it ran", async () => {
    const h = harness({ private: true });
    h.setPrivate(false);
    await h.settle(0);
    expect(h.calls.length).toBe(1);
    h.emit();
    expect(h.calls.length).toBe(2);
    h.retention.dispose();
  });

  it("trusts a restored key's era for the first live pass only", () => {
    const h = harness({ private: false, restored: true, head: false });
    // First live pass: no accepted head yet, so nothing to commit, and the restored seed is spent.
    expect(h.calls.length).toBe(0);
    h.setHead(true);
    expect(h.calls.length).toBe(0);
    h.retention.dispose();
  });

  it("keeps a restored key's era until authority is first live", () => {
    const h = harness({ private: false, restored: true, live: false });
    expect(h.calls.length).toBe(0);
    h.setLive(true);
    expect(h.calls.length).toBe(1);
    h.retention.dispose();
  });

  it("forgets an era once its key is no longer held", () => {
    const h = harness({ private: true });
    h.drop();
    h.setPrivate(false);
    expect(h.calls.length).toBe(0);
    h.retention.dispose();
  });
});
