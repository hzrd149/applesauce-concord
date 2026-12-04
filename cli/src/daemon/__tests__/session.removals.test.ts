import { expect } from "@std/expect";
import { BehaviorSubject } from "rxjs";
import { logRemovals } from "../session.ts";

Deno.test("logRemovals writes one line when a Refounding excludes this account, and nothing otherwise", () => {
  const status = (phase: string) => new BehaviorSubject({ phase });
  const a = status("live"), b = status("live");
  const communities$ = new BehaviorSubject([
    { material: { community_id: "a".repeat(64) }, metadata: { name: "Team" } },
    { material: { community_id: "b".repeat(64) } },
  ]);
  const client = {
    communities$,
    getCommunity: (id: string) => ({ status$: id.startsWith("a") ? a : b }),
  } as unknown as Parameters<typeof logRemovals>[0];
  const lines: string[] = [];
  const sub = logRemovals(client, (line) => lines.push(line));
  a.next({ phase: "removed" });
  a.next({ phase: "removed" });
  b.next({ phase: "syncing" });
  communities$.next([communities$.value[1]]); // the client then drops it: no second line
  expect(lines).toEqual([
    `removed from community ${
      "a".repeat(12)
    } (Team): a Refounding excluded this account, so the community and its local history were dropped`,
  ]);
  sub.unsubscribe();
});
