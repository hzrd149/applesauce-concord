import { expect } from "@std/expect";
import type { ConcordChannel, ConcordCommunity } from "@applesauce/concord/client";
import { BehaviorSubject, of } from "rxjs";
import type { ConcordChannelMessage } from "@applesauce/concord/client";
import { isThreadMessage, resolveMessage, showMessage, syncChannel } from "../channel.ts";

const old = { id: "a".repeat(64), kind: 9, pubkey: "b".repeat(64), created_at: 1, content: "old", tags: [] };

/** A channel whose recent window holds nothing, but whose local store still has `old`. */
const channel = {
  id: "ch",
  messageWindow$: () => of({ rows: [], provisional: false, complete: true }),
  findRumor: (id: string) => Promise.resolve(id === old.id ? old : undefined),
} as unknown as ConcordChannel;

Deno.test("resolveMessage finds a full id by exact lookup, however old", async () => {
  expect(await resolveMessage(channel, old.id.toUpperCase())).toBe(old);
  await expect(resolveMessage(channel, "c".repeat(64))).rejects.toThrow("No visible message has id cccccccc");
  // A prefix is still matched among recent messages only.
  await expect(resolveMessage(channel, "aaaaaaaa")).rejects.toThrow('No visible message matches "aaaaaaaa"');
});

Deno.test("isThreadMessage flags threaded replies, legacy threads, titled posts and forum posts", async () => {
  const community = (view: string) =>
    ({ channelViews$: new BehaviorSubject([{ channel_id: "ch", view }]) }) as unknown as ConcordCommunity;
  const chat = community("chat"), forum = community("forum");
  const rumor = (kind: number, tags: string[][] = []) => ({ ...old, kind, tags });
  expect(await isThreadMessage(chat, "ch", rumor(1111))).toBe(true);
  expect(await isThreadMessage(chat, "ch", rumor(11))).toBe(true);
  expect(await isThreadMessage(chat, "ch", rumor(9, [["subject", "Plan"]]))).toBe(true);
  expect(await isThreadMessage(chat, "ch", rumor(9))).toBe(false);
  expect(await isThreadMessage(forum, "ch", rumor(9))).toBe(true);
  // An inline quote is chat, even in a forum.
  expect(await isThreadMessage(forum, "ch", rumor(9, [["q", "x"]]))).toBe(false);
});

/** A channel holding `rows` newest first, served in pages that honour `limit` and `before` like the library. */
function paged(rows: ConcordChannelMessage[], held: typeof old[] = []) {
  return {
    id: "ch",
    messageWindow$: ({ limit = 50, before }: { limit?: number; before?: { ms: number; id: string } } = {}) => {
      const start = before ? before.ms : 0;
      const page = rows.slice(start, start + limit);
      const end = start + page.length;
      return of({ rows: page, provisional: false, complete: end >= rows.length, next: { ms: end, id: "x" } });
    },
    findRumor: (id: string) => Promise.resolve([...held, ...rows.map((r) => r.rumor)].find((r) => r.id === id)),
  } as unknown as ConcordChannel;
}

const row = (i: number): ConcordChannelMessage => {
  const id = i.toString(16).padStart(8, "0") + "f".repeat(56);
  return { rumor: { ...old, id, created_at: 10_000 - i, content: `m${i}` }, content: `m${i}` };
};

Deno.test("a prefix resolves among the latest 2000 messages, as far back as thread list reads", async () => {
  const rows = Array.from({ length: 1_500 }, (_, i) => row(i));
  expect((await resolveMessage(paged(rows), "000005d0")).id).toBe(rows[1_488].rumor.id);
});

Deno.test("showMessage returns the projected message, with its edit, by prefix or full id", async () => {
  const edited = { ...row(3), content: "edited text", edit: { ...old, id: "e".repeat(64), content: "edited text" } };
  const channel = paged([row(1), row(2), edited, row(4)]);
  const warnings: string[] = [];
  expect((await showMessage(channel, "00000003", (w) => warnings.push(w))).content).toBe("edited text");
  expect((await showMessage(channel, edited.rumor.id, (w) => warnings.push(w))).edit).toBeDefined();
  expect(warnings).toEqual([]);
});

Deno.test("showMessage reaches a full id beyond the scan and says its edit and reactions are not loaded", async () => {
  const warnings: string[] = [];
  const shown = await showMessage(paged([row(1)], [old]), old.id, (w) => warnings.push(w));
  expect(shown).toEqual({ rumor: old, content: "old" });
  expect(warnings).toEqual([
    "message aaaaaaaa is not among the latest 2000 loaded messages; its edit and reactions are not shown",
  ]);
});

Deno.test("syncChannel resets, then merges the given overrides, and returns the channel's sync status", async () => {
  const calls: string[] = [];
  const status = {
    policy: { current: true, live: true, history: false, priority: "foreground" as const },
    current: "running" as const,
    live: "opened" as const,
    history: "disabled" as const,
    gaps: false,
  };
  const synced = {
    resetSync: () => calls.push("reset"),
    setSync: (policy: object) => calls.push(`set ${JSON.stringify(policy)}`),
    syncStatus$: of(status),
  } as unknown as Parameters<typeof syncChannel>[0];
  const result = await syncChannel(synced, { reset: true, set: { priority: "foreground" } });
  expect(calls).toEqual(["reset", 'set {"priority":"foreground"}']);
  expect(result).toEqual(status);
});
