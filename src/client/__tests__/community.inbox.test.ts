import { expect } from "@std/expect";
import { describe, it } from "@std/testing/bdd";
import { finalizeEvent, type NostrEvent, verifyWrappedEvent } from "applesauce-core/helpers/event";
import { generateSecretKey, getPublicKey } from "applesauce-core/helpers/keys";
import { mergeRelaySets } from "applesauce-core/helpers/relays";
import { PrivateKeySigner } from "applesauce-signers";
import { concat, from, NEVER, of, throwError } from "rxjs";
import { FakeTime } from "@std/testing/time";

import { createLegacyCommunity } from "@/helpers/__tests__/test-utils.ts";
import { foldControl } from "@/helpers/control.ts";
import { STOCK_RELAYS } from "@/helpers/invite-bundle.ts";
import { InviteService } from "@/client/invites/invite-service.ts";
import { MaterialLedger } from "@/client/runtime/material-ledger.ts";
import { defaultNetworkPolicy, type NetworkPolicy } from "@/helpers/network-policy.ts";
import { deferred } from "./test-utils.ts";

const secret = generateSecretKey();
const member = getPublicKey(secret);
const transport = ["wss://community.example", "wss://extra.example"];
const inbox = "wss://inbox.example";
const attacker = "wss://attacker.example";

function list(kind = 10050, tags = [["relay", inbox]], created_at = 10, key = secret): NostrEvent {
  return finalizeEvent({ kind, tags, created_at, content: "" }, key);
}

// Exercise routing through the real service, with unrelated authority and delivery effects injected.
async function lookup(
  events: unknown[],
  fail = false,
  silent?: FakeTime,
  networkPolicy?: NetworkPolicy,
): Promise<string[]> {
  const signer = new PrivateKeySigner();
  const actor = await signer.getPublicKey();
  const { material } = await createLegacyCommunity({ ownerPubkey: actor, name: "Inbox lookup", relays: transport });
  const channel = { id: "ab".repeat(32), name: "private", epoch: 1, key: "cd".repeat(32) };
  const ledger = new MaterialLedger({ ...material, channels: [channel] }, { save: () => {} });
  const sent: string[][] = [];
  let requested = false;
  const requestStarted = deferred<void>();
  // The relay API is typed, but the inbound wire can contain malformed values.
  const wire: NostrEvent[] = events as NostrEvent[];
  const service = new InviteService({
    networkPolicy,
    actor,
    signer,
    signers: { addSecretKey: getPublicKey },
    ledger,
    refreshReady$: of(true),
    refreshView$: ledger.committed$,
    authority: {
      ready: () => Promise.resolve(),
      assertEffect: () => {},
      assertActive: () => {},
      current: () => foldControl([], material),
    },
    registry: {
      canDo: () => true,
      registerInviteLink: () => Promise.resolve(),
      unregisterInviteLink: () => Promise.resolve(),
    },
    channels: {
      assertPrivateWrite: () => {},
      rotateChannel: () => Promise.reject(new Error("unexpected rotation")),
      deliverRead: () => Promise.reject(new Error("unexpected read delivery")),
    },
    transport: () => transport,
    protocolRelays: () => transport,
    userOnAuthRequired: undefined,
    store: { add: () => {} },
    relay: {
      request: (relays, filters) => {
        requested = true;
        requestStarted.resolve();
        expect(relays).toEqual(mergeRelaySets(transport, STOCK_RELAYS));
        expect(filters).toEqual([
          { kinds: [10050], authors: [member], limit: 1 },
          { kinds: [10002], authors: [member], limit: 1 },
        ]);
        if (fail) return throwError(() => new Error("offline"));
        return silent ? concat(from(wire), NEVER) : from(wire);
      },
    },
    publisher: {
      sendUnchanged: (relays, _wire, check) => {
        check?.();
        sent.push(relays);
        return Promise.resolve([{ ok: true, from: relays[0] }]);
      },
    },
  });
  try {
    const delivery = service.grantChannelAccess(channel.id, member);
    if (silent) {
      await requestStarted.promise;
      await silent.tickAsync(6000);
    }
    await delivery;
    expect(requested).toBe(true);
    expect(sent).toHaveLength(1);
    expect(sent[0].slice(-transport.length)).toEqual(transport);
    return sent[0].filter((relay) => !transport.includes(relay));
  } finally {
    ledger.dispose();
  }
}

describe("recipient inbox lookup", () => {
  it("drops another person's local-network inbox relays unless the network policy allows them", async () => {
    const lan = "ws://192.168.1.20:7777";
    const lists = () => [list(10050, [["relay", lan], ["relay", inbox]])];
    expect(await lookup(lists())).toEqual([inbox]);
    // Nothing left after filtering falls back to the stock relays, like no list at all.
    expect(await lookup([list(10050, [["relay", lan]])])).toEqual([...STOCK_RELAYS]);
    const allowLan: NetworkPolicy = (url, use) => url.hostname === "192.168.1.20" || defaultNetworkPolicy(url, use);
    const allowed = await lookup(lists(), false, undefined, allowLan);
    expect(allowed.some((relay) => relay.includes("192.168.1.20"))).toBe(true);
    expect(allowed).toContain(inbox);
  });

  it("keeps lists already received when a relay never finishes", async () => {
    using time = new FakeTime();
    expect(await lookup([list(10050, [["relay", inbox]])], false, time)).toEqual([inbox]);
  });

  it("rejects another author's signed DM and NIP-65 lists even if the relay ignores filters", async () => {
    const other = generateSecretKey();
    expect(
      await lookup([
        list(10050, [["relay", attacker]], 20, other),
        list(10002, [["r", attacker, "read"]], 20, other),
        list(10002, [["r", inbox, "read"]]),
      ]),
    ).toEqual([inbox]);
  });

  it("rejects invalid signatures and changed IDs despite stale successful verification caches", async () => {
    const signature = list(10050, [["relay", attacker]], 20);
    expect(verifyWrappedEvent(signature)).toBe(true);
    signature.sig = "0".repeat(128);
    const id = list(10050, [["relay", attacker]], 30);
    expect(verifyWrappedEvent(id)).toBe(true);
    id.id = "0".repeat(64);
    const mutated = list(10050, [["relay", inbox]], 40);
    expect(verifyWrappedEvent(mutated)).toBe(true);
    mutated.tags = [["relay", attacker]];
    expect(await lookup([signature, id, mutated, list(10002, [["r", inbox]])])).toEqual([inbox]);
  });

  it("ignores unsupported kinds and malformed responses without losing a valid list", async () => {
    expect(
      await lookup([
        list(1, [["relay", attacker]], 30),
        list(10051, [["relay", attacker]], 40),
        null,
        {},
        { ...list(), tags: null },
        { ...list(), sig: "broken" },
        list(),
      ]),
    ).toEqual([inbox]);
  });

  it("prefers authenticated kind 10050 over newer NIP-65 lists", async () => {
    expect(await lookup([list(10002, [["r", attacker, "read"]], 20), list()])).toEqual([inbox]);
  });

  it("falls back to NIP-65 reads, then stock relays, including failed lookups", async () => {
    expect(
      await lookup([
        list(10050, [["relay", "https://not-a-relay.example"]]),
        list(10002, [["r", attacker, "write"], ["r", inbox], ["r", inbox, "read"]]),
      ]),
    ).toEqual([inbox]);
    expect(await lookup([list(10002, [["r", attacker, "write"]])])).toEqual(STOCK_RELAYS);
    expect(await lookup([], true)).toEqual(STOCK_RELAYS);
  });

  for (const kind of [10050, 10002]) {
    it(`selects the lower ID for tied kind ${kind} lists regardless of response order`, async () => {
      const tag = kind === 10050 ? "relay" : "r";
      const a = list(kind, [[tag, inbox]]);
      const b = list(kind, [[tag, attacker]]);
      const winner = a.id < b.id ? inbox : attacker;
      expect(await lookup([a, b])).toEqual([winner]);
      expect(await lookup([b, a])).toEqual([winner]);
    });
  }
});
