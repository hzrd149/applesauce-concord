import { expect } from "@std/expect";
import { EventStore } from "applesauce-core";
import type { NostrEvent } from "applesauce-core/helpers/event";
import { PrivateKeySigner } from "applesauce-signers";
import type { ProfileAccess, SessionAccess } from "../session.ts";
import { profileHandlers } from "../methods/profile.ts";

const ctx = { emit: () => {}, warn: () => {}, progress: () => {}, signal: new AbortController().signal };

async function setup() {
  const signer = new PrivateKeySigner();
  const pubkey = await signer.getPublicKey();
  const store = new EventStore();
  const published: { event: NostrEvent; relays?: string[] }[] = [];
  const access: ProfileAccess = {
    pubkey,
    store,
    signer,
    relays: ["wss://fallback.example"],
    publish: (event, relays) => {
      published.push({ event, relays });
      return Promise.resolve(relays ?? ["wss://fallback.example"]);
    },
  };
  const session = { profiles: () => Promise.resolve(access) } as unknown as SessionAccess;
  const handlers = profileHandlers(session, 20);
  const now = Math.floor(Date.now() / 1000);
  const seed = async (kind: number, content: string, tags: string[][]) =>
    store.add(await signer.signEvent({ kind, content, tags, created_at: now - 100 }));
  return { pubkey, store, published, handlers, seed, [Symbol.dispose]: () => store.dispose() };
}

Deno.test("profile.set merges into the existing profile and publishes to the user's outboxes", async () => {
  using fixture = await setup();
  const { published, handlers, seed } = fixture;
  await seed(0, JSON.stringify({ name: "old", about: "bio", lud06: "lnurl1keep" }), [["alt", "keep"]]);
  await seed(10002, "", [["r", "wss://relay.damus.io", "write"], ["r", "wss://nos.lol", "read"]]);

  const result = await handlers["profile.set"]!({ fields: { name: "new" }, unset: ["about"] }, ctx);

  expect(published).toHaveLength(1);
  expect(published[0].relays).toEqual(["wss://relay.damus.io/"]);
  expect(JSON.parse(published[0].event.content)).toEqual({ name: "new", lud06: "lnurl1keep" });
  expect(published[0].event.tags).toContainEqual(["alt", "keep"]);
  expect(result.profile).toEqual({ name: "new", lud06: "lnurl1keep" });
  expect(result.publishedTo).toEqual(["wss://relay.damus.io/"]);
});

Deno.test("profile.set refuses to overwrite an unseen profile unless asked to create one", async () => {
  using fixture = await setup();
  const { published, handlers } = fixture;
  await expect(handlers["profile.set"]!({ fields: { name: "me" } }, ctx)).rejects.toMatchObject({ code: "NOT_FOUND" });
  expect(published).toHaveLength(0);

  const result = await handlers["profile.set"]!({ fields: { name: "me" }, create: true }, ctx);
  expect(published).toHaveLength(1);
  expect(result).toMatchObject({ found: true, profile: { name: "me" }, publishedTo: ["wss://fallback.example"] });
});

Deno.test("profile.set rejects empty or contradictory changes; profile.get reads another member", async () => {
  using fixture = await setup();
  const { handlers, pubkey } = fixture;
  await expect(handlers["profile.set"]!({}, ctx)).rejects.toMatchObject({ code: "BAD_REQUEST" });
  await expect(handlers["profile.set"]!({ fields: { name: "x" }, unset: ["name"] }, ctx)).rejects.toMatchObject({
    code: "BAD_REQUEST",
  });
  const other = await handlers["profile.get"]!({ member: pubkey }, ctx);
  expect(other).toMatchObject({ pubkey, found: false, profile: {}, outboxes: [] });
});

Deno.test("profile.setBlossomServers replaces the list, keeps other tags, publishes to outboxes and relays", async () => {
  using fixture = await setup();
  const { published, handlers, seed, pubkey } = fixture;
  await seed(10063, "", [["server", "https://old.example/"], ["alt", "keep"]]);
  await seed(10002, "", [["r", "wss://relay.damus.io", "write"]]);

  const result = await handlers["profile.setBlossomServers"]!(
    { servers: ["https://a.example", "http://b.onion", "https://a.example/"] },
    ctx,
  );
  expect(published).toHaveLength(1);
  expect(published[0].relays).toEqual(["wss://relay.damus.io/", "wss://fallback.example"]);
  expect(published[0].event.kind).toBe(10063);
  expect(published[0].event.tags).toContainEqual(["alt", "keep"]);
  expect(published[0].event.tags.filter((t) => t[0] === "server").map((t) => t[1])).toEqual([
    "https://a.example/",
    "http://b.onion/",
  ]);
  expect(result).toMatchObject({ found: true, servers: ["https://a.example/", "http://b.onion/"] });
  expect(await handlers["profile.blossomServers"]!({}, ctx)).toMatchObject({
    pubkey,
    servers: ["https://a.example/", "http://b.onion/"],
  });
});

Deno.test("profile.setBlossomServers refuses an empty list or a URL that is not http(s)", async () => {
  using fixture = await setup();
  const { published, handlers } = fixture;
  await expect(handlers["profile.setBlossomServers"]!({ servers: [] }, ctx)).rejects.toMatchObject({
    code: "BAD_REQUEST",
  });
  await expect(handlers["profile.setBlossomServers"]!({ servers: ["ftp://x.example"] }, ctx)).rejects
    .toMatchObject({ code: "BAD_REQUEST" });
  expect(published).toHaveLength(0);
  expect(await handlers["profile.blossomServers"]!({}, ctx)).toMatchObject({ found: false, servers: [] });
});
