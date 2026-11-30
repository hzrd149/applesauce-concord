import { expect } from "@std/expect";
import { describe, it } from "@std/testing/bdd";
import { hexToBytes } from "@noble/hashes/utils.js";
import { PrivateKeySigner } from "applesauce-signers";
import type { SyncAuthContext } from "applesauce-loaders/loaders";
import { deferred, testAuthority } from "@/client/__tests__/test-utils.ts";
import { StreamSigners } from "@/client/runtime/auth.ts";
import { PrivateWriterCapability } from "@/client/channels/private/writer-capability.ts";
import { channelAccessGroupKey, controlGroupKey, writerGroupKey } from "@/helpers/crypto.ts";
import { decodeWrap } from "@/helpers/gift-wrap.ts";
import { buildWritersAppend, foldWritersLedger, parseWritersEdition } from "@/helpers/writers.ts";
import { giftWrap } from "@/operations/gift-wrap.ts";
import type { JoinMaterial } from "@/types.ts";

const channelId = "01".repeat(32);
const url = "wss://testing.invalid";

async function fixture() {
  const owner = new PrivateKeySigner(new Uint8Array(32).fill(2));
  const ownerKey = await owner.getPublicKey();
  const material: JoinMaterial = {
    community_id: "03".repeat(32),
    community_root: "04".repeat(32),
    owner: ownerKey,
    owner_salt: "05".repeat(32),
    root_epoch: 0,
    relays: [],
    channels: [],
    name: "AUTH test",
  };
  const writerSecret = new Uint8Array(32).fill(6);
  const writer = writerGroupKey(writerSecret, hexToBytes(channelId), 1);
  const control = controlGroupKey(hexToBytes(material.community_root), hexToBytes(material.community_id), 0);
  const draft = buildWritersAppend(material.community_id, channelId, ownerKey, 1000, {
    at: 1000,
    writer: writer.pk,
    by: ownerKey,
    certifier: ownerKey,
    epoch: 1,
    root: 0,
  });
  const wrap = await giftWrap(control.sk, control.convKey, owner, { plaintext: true })(draft);
  const edition = parseWritersEdition(decodeWrap(wrap, control.convKey)!, material.community_id)!;
  const ledger = foldWritersLedger([edition], { nowMs: 2000, authorize: () => true })!;
  const engine = new StreamSigners();
  const scoped = new StreamSigners();
  const engineKey = engine.addSecretKey(new Uint8Array(32).fill(7));
  const readKey = scoped.addSecretKey(new Uint8Array(32).fill(8));
  const rekey = scoped.addSecretKey(new Uint8Array(32).fill(9));
  const access = channelAccessGroupKey(hexToBytes(material.community_root), hexToBytes(channelId), 0);
  scoped.register([access]);
  const state = {
    disposed: false,
    historical: false,
    removalPending: false,
    leaseOpen: true,
    readable: () => !state.removalPending,
  };
  let member = true;
  let banned = false;
  let currentLedger = ledger;
  const capability = new PrivateWriterCapability({
    channelId,
    pubkey: "0a".repeat(32),
    authority: testAuthority(() => ({ material, authorityMaterial: material, isAuthorized: () => false })),
    signers: () => engine,
    ledger: { material: () => material },
    state,
    reads: {
      plane: (address) => address === rekey ? { type: "rekey", convKey: new Uint8Array(32) } : undefined,
    },
    writerChat: {
      policy: () => ({
        ledger: currentLedger,
        judgment: {
          communityId: material.community_id,
          owner: ownerKey,
          nowMs: 2000,
          rootEpoch: 0,
          ledger,
          isMember: () => member,
          isBanned: () => banned,
          manages: () => false,
          canSend: () => member,
          departures: () => [],
        },
      }),
      postingMaterial: () => ({ secret: writerSecret, certificate: "unused-for-auth" }),
    },
  });
  return {
    engine,
    scoped,
    engineKey,
    readKey,
    rekey,
    access,
    writer,
    state,
    capability,
    revokeMember: () => member = false,
    ban: () => banned = true,
    retire: () => currentLedger = { ...ledger, activeWriter: undefined },
    rotateRoot: () => material.root_epoch++,
  };
}

function recorder(after?: (pubkey: string) => void | Promise<void>) {
  const authenticated: string[] = [];
  const relay: SyncAuthContext["relay"] = {
    url,
    auth: () => {
      throw new Error("unexpected raw AUTH");
    },
    authenticate: async (signer) => {
      const event = await signer.signEvent({ kind: 22242, content: "", tags: [], created_at: 1 });
      authenticated.push(event.pubkey);
      await after?.(event.pubkey);
      return { ok: true };
    },
  };
  return {
    authenticated,
    relay,
    challenge: "challenge",
    requirement: true as const,
    reason: "auth-required: restricted",
  };
}

describe("PrivateWriterCapability scoped AUTH", () => {
  it("uses the supplied holder for registration, lookup and AUTH without leaking engine keys", async () => {
    const f = await fixture();
    let held = f.scoped;
    const view = f.capability.signersOver(() => held);
    const extra = writerGroupKey(new Uint8Array(32).fill(11), hexToBytes(channelId), 2);
    expect(view.register([extra])).toEqual([extra.pk]);
    expect(view.get(extra.pk)).toBe(f.scoped.get(extra.pk));
    expect(f.engine.get(extra.pk)).toBeUndefined();
    const r = recorder();
    await view.onAuthRequired({ ...r, url, missingPubkeys: [f.engineKey, f.readKey, extra.pk, f.writer.pk] });
    expect(r.authenticated).toEqual([f.readKey, extra.pk, f.writer.pk]);
    expect(f.scoped.get(f.writer.pk)).toBeUndefined();
    expect(f.engine.get(f.writer.pk)).toBeUndefined();

    held = new StreamSigners();
    const replacement = held.addSecretKey(new Uint8Array(32).fill(12));
    const next = recorder();
    await view.onAuthRequired({ ...next, url, missingPubkeys: [f.readKey, replacement] });
    expect(next.authenticated).toEqual([replacement]);
    const engine = recorder();
    await f.capability.onWriterAuthRequired({ ...engine, url, missingPubkeys: [f.readKey, f.engineKey] });
    expect(engine.authenticated).toEqual([f.engineKey]);
  });

  for (
    const change of [
      "revoke",
      "dispose",
      "historical",
      "close lease",
      "membership",
      "ban",
      "retirement",
      "root",
    ] as const
  ) {
    it(`rechecks eligibility after an awaited AUTH when ${change} occurs`, async () => {
      const f = await fixture();
      // Match the finite transport: its scope registers a writer before building the signer view.
      f.scoped.register([f.writer]);
      const writerAuthors = [f.writer.pk];
      const view = f.capability.signersOver(() => f.scoped, writerAuthors);
      writerAuthors.length = 0; // Classification belongs to the view, not a caller's mutable descriptor.
      expect(view.get(f.writer.pk)).toBeDefined();
      const before = recorder();
      await view.onAuthRequired({ ...before, url, missingPubkeys: [f.writer.pk] });
      expect(before.authenticated).toEqual([f.writer.pk]);
      const entered = deferred();
      const resume = deferred();
      const r = recorder(async (pubkey) => {
        if (pubkey === f.readKey) {
          entered.resolve();
          await resume.promise;
        }
      });
      const pending = view.onAuthRequired({
        ...r,
        url,
        missingPubkeys: [f.readKey, f.writer.pk, f.access.pk, f.rekey],
      });
      await entered.promise;
      if (change === "revoke") f.state.removalPending = true;
      if (change === "dispose") f.state.disposed = true;
      if (change === "historical") f.state.historical = true;
      if (change === "close lease") f.state.leaseOpen = false;
      if (change === "membership") f.revokeMember();
      if (change === "ban") f.ban();
      if (change === "retirement") f.retire();
      if (change === "root") f.rotateRoot();
      resume.resolve();
      await pending;
      expect(r.authenticated).toEqual(
        change === "revoke"
          ? [f.readKey, f.rekey]
          : ["membership", "ban", "retirement", "root"].includes(change)
          ? [f.readKey, f.access.pk, f.rekey]
          : [f.readKey],
      );
      expect(f.scoped.get(f.writer.pk)).toBeDefined();
    });
  }
});
