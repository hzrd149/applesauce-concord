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
