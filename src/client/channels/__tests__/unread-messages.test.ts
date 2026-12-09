import { it } from "@std/testing/bdd";
import { expect } from "@std/expect";
import { BehaviorSubject, defer, finalize, map } from "rxjs";
import { unreadList } from "@/client/channels/unread-messages.ts";
import type { ConcordChannelMessage } from "@/client/channels/messages.ts";

it("unread lists share local snapshots for the same limit and read fresh after the last unsubscribe", () => {
  const snapshots = new BehaviorSubject<ConcordChannelMessage[] | undefined>(undefined);
  let subscriptions = 0;
  let teardowns = 0;
  const unread = unreadList(
    (limit) =>
      defer(() => {
        subscriptions++;
        return snapshots.pipe(map((rows) => rows?.slice(0, limit)), finalize(() => teardowns++));
      }),
  );
  const seen: (readonly ConcordChannelMessage[])[] = [];
  const first = unread().subscribe((rows) => seen.push(rows));
  expect(seen).toEqual([]);
  const message = (id: number, kind: number, pubkey = "author"): ConcordChannelMessage => ({
    rumor: { id: String(id), kind, pubkey, created_at: id, content: "", tags: [] },
    content: String(id),
  });
  const posts = Array.from({ length: 110 }, (_, i) => message(110 - i, i % 2 ? 11 : 9));
  posts[0].rumor.tags.push(["subject", "Forum post"]);
  snapshots.next(posts);
  expect(seen).toEqual([posts.slice(0, 100)]);
  const second = unread({ limit: 100 }).subscribe((rows) => seen.push(rows));
  expect(seen[1]).toBe(seen[0]);
  expect(subscriptions).toBe(1);
  unread({ limit: 1 }).subscribe((rows) => expect(rows).toEqual(posts.slice(0, 1))).unsubscribe();
  expect(subscriptions).toBe(2);
  expect(() => unread({ limit: Infinity })).toThrow(RangeError);
  snapshots.next(undefined);
  expect(seen.slice(-2)).toEqual([[], []]);
  first.unsubscribe();
  second.unsubscribe();
  expect(teardowns).toBe(2);
  snapshots.next([posts[0]]);
  unread().subscribe((rows) => seen.push(rows)).unsubscribe();
  expect(seen.at(-1)).toEqual([posts[0]]);
  expect(subscriptions).toBe(3);
});
