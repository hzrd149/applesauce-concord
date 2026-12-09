import { expect } from "@std/expect";
import { BehaviorSubject } from "rxjs";
import type { HandlerContext } from "../../server.ts";
import type { SessionAccess } from "../../session.ts";
import { metadataHandlers } from "../metadata.ts";

const communityId = "c".repeat(64);

/** One authoritative community whose media server edits land in `mediaServers$` at once. */
function world() {
  const calls: (readonly string[] | null)[] = [];
  const mediaServers$ = new BehaviorSubject<string[]>([]);
  const community = {
    communityId,
    authoritative$: new BehaviorSubject(true),
    mediaServers$,
    admin: {
      setMediaServers: (servers: readonly string[] | null) => {
        calls.push(servers);
        mediaServers$.next(servers ? [...servers] : []);
        return Promise.resolve();
      },
    },
  };
  const client = {
    communities$: new BehaviorSubject([{ material: { community_id: communityId }, metadata: { name: "Test" } }]),
    getCommunity: () => community,
  };
  const session = { client: () => Promise.resolve(client) } as unknown as SessionAccess;
  return { calls, handlers: metadataHandlers(session) };
}

const ctx = { signal: new AbortController().signal, progress: () => {} } as unknown as HandlerContext;

Deno.test("community.setMediaServers validates, publishes and reads back the community's media servers", async () => {
  const { calls, handlers } = world();
  expect(await handlers["community.mediaServers"]!({ community: "Test" }, ctx)).toEqual({
    community: communityId,
    servers: [],
  });
  expect(
    await handlers["community.setMediaServers"]!(
      { community: "Test", servers: ["https://a.example", "http://b.onion/", "https://a.example/"] },
      ctx,
    ),
  ).toEqual({ community: communityId, servers: ["https://a.example/", "http://b.onion/"] });
  expect(await handlers["community.mediaServers"]!({ community: "Test" }, ctx)).toMatchObject({
    servers: ["https://a.example/", "http://b.onion/"],
  });
  // An empty list clears them.
  expect(await handlers["community.setMediaServers"]!({ community: "Test", servers: [] }, ctx)).toMatchObject({
    servers: [],
  });
  expect(calls).toEqual([["https://a.example/", "http://b.onion/"], null]);

  await expect(handlers["community.setMediaServers"]!({ community: "Test", servers: ["ftp://x.example"] }, ctx))
    .rejects.toMatchObject({ code: "BAD_REQUEST" });
  expect(calls).toHaveLength(2);
});
