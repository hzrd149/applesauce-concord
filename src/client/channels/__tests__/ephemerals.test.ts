import { expect } from "@std/expect";
import { it } from "@std/testing/bdd";
import { getEventHash, type Rumor } from "applesauce-core/helpers/event";
import { ChannelEphemerals } from "@/client/channels/ephemerals.ts";

const now = 1_700_000_000_000;
const channel = "a".repeat(64);
const other = "b".repeat(64);

function signal(kind: number, at = now, id = channel, body = "typing"): Rumor {
  const event = {
    kind,
    pubkey: "c".repeat(64),
    created_at: Math.floor(at / 1000),
    tags: [["channel", id], ["ms", String(at % 1000)]],
    content: body,
  };
  return { ...event, id: getEventHash(event) };
}

it("forwards only fresh current signals and never leaks, replays or persists input", () => {
  const live = new ChannelEphemerals(() => now);
  const first: string[] = [];
  const second: string[] = [];
  const foreign: string[] = [];
  const complete: string[] = [];
  const a = live.observe(channel).subscribe({
    next: (rumor) => {
      first.push(rumor.content);
      rumor.content = "changed by another consumer";
      expect(live.offer(channel, signal(23311, now, channel, "reentrant"), () => true)).toBe(false);
    },
    complete: () => complete.push("a"),
  });
  const b = live.observe(channel).subscribe({
    next: (rumor) => second.push(rumor.content),
    complete: () => complete.push("b"),
  });
  const unrelated = live.observe(other).subscribe((rumor) => foreign.push(rumor.content));
  try {
    expect(live.offer(channel, signal(9), () => true)).toBe(false);
    expect(live.offer(channel, signal(23311, now, other), () => true)).toBe(false);
    expect(live.offer(channel, signal(23311, now - 61_000), () => true)).toBe(false);
    expect(live.offer(channel, signal(23313, now - 301_000), () => true)).toBe(false);
    expect(live.offer(channel, signal(23314, now + 61_000), () => true)).toBe(false);
    const current = signal(23311);
    expect(live.offer(channel, current, () => false)).toBe(false);
    expect(live.offer(channel, current, () => true)).toBe(true);
    expect(live.offer(channel, current, () => true)).toBe(false);
    expect(first).toEqual(["typing"]);
    expect(second).toEqual(["typing"]);
    expect(foreign).toEqual([]);
    const late: Rumor[] = [];
    const c = live.observe(channel).subscribe((rumor) => late.push(rumor));
    expect(late).toEqual([]);
    c.unsubscribe();
    live.dispose();
    expect(complete).toEqual(["a", "b"]);
    expect(live.offer(channel, signal(23314), () => true)).toBe(false);
  } finally {
    a.unsubscribe();
    b.unsubscribe();
    unrelated.unsubscribe();
    live.dispose();
  }
});

it("bounds active channels and releases their budget on last unsubscribe", () => {
  const live = new ChannelEphemerals(() => now);
  const subscriptions = Array.from({ length: 128 }, (_, index) => live.observe(String(index)).subscribe());
  let rejection: unknown;
  const overflow = live.observe("additional").subscribe({ error: (error) => rejection = error });
  expect(rejection).toBeInstanceOf(RangeError);
  expect(overflow.closed).toBe(true);
  subscriptions[0].unsubscribe();
  const added = live.observe("additional").subscribe();
  expect(added.closed).toBe(false);
  added.unsubscribe();
  live.dispose();
  expect(subscriptions.every(({ closed }) => closed)).toBe(true);
});
