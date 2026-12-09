// The client's network policy on joins: relays from an invite link and its bundle are filtered with the app's
// `networkPolicy`, so local-network relays are dropped by default and kept when the app allows their hosts.

import { describe, it } from "@std/testing/bdd";
import { expect } from "@std/expect";
import { EventStore } from "applesauce-core";
import { finalizeEvent, type NostrEvent } from "applesauce-core/helpers/event";
import { generateSecretKey, getPublicKey } from "applesauce-core/helpers/keys";
import { unixNow } from "applesauce-core/helpers/time";
import type { RelayPool } from "applesauce-relay";
import { PrivateKeySigner } from "applesauce-signers";
import { BehaviorSubject, delay, EMPTY, from, NEVER, Subject } from "rxjs";

import { ConcordClient } from "@/client/client.ts";
import { memoryStorage } from "@/client/storage/key-value/memory.ts";
import { InviteBundleFactory } from "@/factories/invite-bundle.ts";
import { anchoredLegacyCommunity } from "@/helpers/__tests__/test-utils.ts";
import { buildInviteBundle, buildInviteLink, newInviteToken } from "@/helpers/invite-bundle.ts";
import { defaultNetworkPolicy, type NetworkPolicy } from "@/helpers/network-policy.ts";

const LAN = "ws://192.168.1.20:7777";
const PUBLIC = "wss://relay.example.com";
const LAN_POLICY: NetworkPolicy = (url, use) => url.hostname === "192.168.1.20" || defaultNetworkPolicy(url, use);

/** A pool serving `events` by kind and author, recording the relays every request targets. */
function servingPool(events: NostrEvent[]): { pool: RelayPool; requested: string[][] } {
  const requested: string[][] = [];
  const serve = (filters: unknown) => {
    const fs = (Array.isArray(filters) ? filters : [filters]) as Array<{ kinds?: number[]; authors?: string[] }>;
    return from(
      events.filter((e) =>
        fs.some((f) => (!f.kinds || f.kinds.includes(e.kind)) && (!f.authors || f.authors.includes(e.pubkey)))
      ),
    ).pipe(delay(0));
  };
  const relay = (url: string) => ({
    url,
    challenge: null,
    challenge$: new BehaviorSubject<string | null>(null),
    isAuthenticated: () => false,
    authenticate: async () => ({ ok: true, from: url }),
    getSupported: async () => null,
    sync: () => EMPTY,
    request: (filters: unknown) => serve(filters),
  });
  const pool = {
    status$: new Subject(),
    relay,
    subscription: () => NEVER,
    request: (relays: string[], filters: unknown) => {
      requested.push([...relays]);
      return serve(filters);
    },
    publish: async (relays: string[]) => relays.map((from) => ({ from, ok: true })),
  } as unknown as RelayPool;
  return { pool, requested };
}

async function invite() {
  const owner = new PrivateKeySigner(generateSecretKey());
  const genesis = await anchoredLegacyCommunity(owner, { name: "Lan", relays: [LAN, PUBLIC] });
  const token = newInviteToken();
  const linkSk = generateSecretKey();
  const bundle = buildInviteBundle(genesis.material, { name: "Lan" });
  const live = finalizeEvent(await InviteBundleFactory.create(bundle, token).created(unixNow() - 10), linkSk);
  const link = buildInviteLink("https://app.example", getPublicKey(linkSk), token, [LAN, PUBLIC]);
  return { genesis, bundle, link, events: [live as NostrEvent, ...genesis.anchor] };
}

async function join(networkPolicy: NetworkPolicy | undefined, via: "link" | "bundle") {
  const { bundle, link, events, genesis } = await invite();
  const { pool, requested } = servingPool(events);
  const store = new EventStore();
  if (via === "bundle") { for (const wrap of genesis.anchor) store.add(wrap); }
  const client = new ConcordClient({
    signer: new PrivateKeySigner(generateSecretKey()),
    pool,
    eventStore: store,
    storage: memoryStorage(),
    relays: ["wss://fallback.example.com"],
    networkPolicy,
  });
  try {
    await client.start();
    const community = via === "link" ? await client.joinByLink(link) : await client.joinByBundle(bundle);
    return { relays: [...community.material.relays], requested };
  } finally {
    client.stop();
    client.dispose();
    store.dispose();
  }
}

describe("network policy on joins", () => {
  it("joinByLink drops a LAN bootstrap and bundle relay by default", async () => {
    const { relays, requested } = await join(undefined, "link");
    expect(relays).toEqual([`${PUBLIC}/`]);
    expect(requested.flat().some((relay) => relay.includes("192.168.1.20"))).toBe(false);
  });

  it("joinByLink keeps the LAN relay an app policy allows, for the bundle fetch and the joined community", async () => {
    const { relays, requested } = await join(LAN_POLICY, "link");
    expect(relays).toEqual([`${LAN}/`, `${PUBLIC}/`]);
    expect(requested.some((targets) => targets.includes(`${LAN}/`) && targets.includes(`${PUBLIC}/`))).toBe(true);
  });

  it("joinByBundle filters the bundle's relays with the client's policy", async () => {
    expect((await join(undefined, "bundle")).relays).toEqual([`${PUBLIC}/`]);
    expect((await join(LAN_POLICY, "bundle")).relays).toEqual([`${LAN}/`, `${PUBLIC}/`]);
  });
});
