import { expect } from "@std/expect";
import { it } from "@std/testing/bdd";
import { EventStore, logger } from "applesauce-core";
import type { NostrEvent } from "applesauce-core/helpers/event";
import type { Relay, RelayAuthContext, RelayPool, RelayRequestOptions } from "applesauce-relay";
import { PrivateKeySigner } from "applesauce-signers";
import { hexToBytes } from "@noble/hashes/utils.js";
import { defer, from, mergeMap } from "rxjs";
import { channelGroupKey, controlGroupKey, writerGroupKey } from "@/helpers/crypto.ts";
import { decodeWrap } from "@/helpers/gift-wrap.ts";
import { giftWrap } from "@/operations/gift-wrap.ts";
import { buildWritersAppend, foldWritersLedger, parseWritersEdition } from "@/helpers/writers.ts";
import type { ChannelMetadata, JoinMaterial } from "@/types.ts";
import { StreamSigners } from "@/client/runtime/auth.ts";
import { syncAuthorBatch } from "@/client/sync/sync-batch.ts";
import { streamAuthorBatch } from "@/client/sync/sync-stream.ts";
import { PublicWriterReadSigners } from "@/client/channels/public-writer-read-signers.ts";
import { WriterCapabilityStore } from "@/client/channels/writer-capabilities.ts";
import type { ChannelWriterPolicy } from "@/client/channels/writer-policy.ts";

const channelId = "12".repeat(32);
const url = "wss://public-writer.invalid/";

async function fixture() {
  const owner = new PrivateKeySigner(new Uint8Array(32).fill(6));
  const member = new PrivateKeySigner(new Uint8Array(32).fill(7));
  const self = await member.getPublicKey();
  const ownerKey = await owner.getPublicKey();
  const material: JoinMaterial = {
    community_id: "13".repeat(32),
    community_root: "14".repeat(32),
    root_epoch: 0,
    owner: ownerKey,
    owner_salt: "15".repeat(32),
    name: "test",
    channels: [],
    relays: [url],
  };
  const channel: ChannelMetadata = { channel_id: channelId, name: "public", private: false };
  const secret = new Uint8Array(32).fill(8);
  const writer = writerGroupKey(secret, hexToBytes(channelId), 1);
  const control = controlGroupKey(hexToBytes(material.community_root), hexToBytes(material.community_id), 0);
  const wrap = await giftWrap(control.sk, control.convKey, owner, { plaintext: true })(
    buildWritersAppend(material.community_id, channelId, ownerKey, 1000, {
      at: 1000,
      epoch: 1,
      root: 0,
      writer: writer.pk,
      by: ownerKey,
      certifier: ownerKey,
    }),
  );
  const edition = parseWritersEdition(decodeWrap(wrap, control.convKey)!, material.community_id)!;
  const ledger = foldWritersLedger([edition], { nowMs: 2000, authorize: () => true })!;
  let currentLedger: ChannelWriterPolicy["ledger"] = ledger;
  const state = {
    active: true,
    blocked: false,
    member: true,
    banned: false,
    permitted: true,
    manages: false,
    present: true,
    policyAvailable: true,
  };
  const policy: ChannelWriterPolicy = {
    get ledger() {
      return currentLedger;
    },
    judgment: {
      communityId: material.community_id,
      owner: ownerKey,
      rootEpoch: 0,
      nowMs: 2000,
      ledger,
      isMember: () => state.member,
      isBanned: () => state.banned,
      canSend: () => state.permitted,
      manages: () => state.manages,
      departures: () => [],
    },
  };
  const published = new StreamSigners();
  const capabilities = new WriterCapabilityStore();
  const signers = new PublicWriterReadSigners({
    self,
    material: () => material,
    channels: () => state.present ? [channel] : [],
    active: () => state.active,
    blocked: () => state.blocked,
    policy: { writerPolicy: () => state.policyAvailable ? policy : undefined },
    capabilities,
    registered: published,
  });
  const answers: string[] = [];
  let afterAnswer = () => {};
  const relay = {
    url,
    authenticate: async (signer: { getPublicKey(): Promise<string> }) => {
      answers.push(await signer.getPublicKey());
      afterAnswer();
      return { ok: true, from: url };
    },
  };
  const context = (authors: string[] | null): RelayAuthContext => ({
    signal: new AbortController().signal,
    relay: relay as unknown as Relay,
    url,
    challenge: "challenge",
    request: { verb: "REQ", id: "public", filters: [{}] },
    requirement: authors ?? true,
    missingPubkeys: authors,
    reason: "auth-required: public writer",
  });
  return {
    signers,
    published,
    capabilities,
    writer,
    secret,
    material,
    channel,
    policy,
    ledger,
    self,
    setLedger: (next: ChannelWriterPolicy["ledger"]) => currentLedger = next,
    state,
    answers,
    context,
    member,
    afterAnswer: (run: () => void) => afterAnswer = run,
  };
}

it("public finite loaders select and answer delivered writer AUTH before any publication", async () => {
  for (const streaming of [false, true]) {
    const f = await fixture();
    expect(f.signers.get(f.writer.pk)).toBeUndefined();
    f.capabilities.adoptPosting(channelId, 1, { secret: f.secret });
    const read = channelGroupKey(hexToBytes(f.material.community_root), hexToBytes(channelId), 0);
    const wrap = await giftWrap(f.writer.sk, read.convKey, f.member)({
      kind: 9,
      created_at: 2,
      content: "before publishing",
      tags: [["channel", channelId], ["epoch", "0"], ["wepoch", "1"]],
    });
    let requests = 0;
    const pool = {
      relay: () => ({
        getSupported: () => [],
        request: (_filter: unknown, options: RelayRequestOptions) =>
          defer(async () => {
            requests++;
            expect(options.waitForAuth).toEqual([f.writer.pk]);
            await options.onAuthRequired!(f.context([f.writer.pk]));
            expect(f.answers.at(-1)).toBe(f.writer.pk);
            return [wrap];
          }).pipe(mergeMap((events) => from(events))),
      }),
    } as unknown as RelayPool;
    const store = new EventStore();
    const routed: string[] = [];
    try {
      const context = {
        pool,
        eventStore: store,
        signers: f.signers,
        relays: [url],
        signal: new AbortController().signal,
        logger,
        decodeLogger: logger,
        route: (_info: unknown, _event: unknown, _report: unknown, wire?: NostrEvent) => {
          if (wire) routed.push(wire.id);
        },
      };
      const planes = new Map([[f.writer.pk, {
        type: "channel" as const,
        channelId,
        epoch: 0,
        writerEpoch: 1,
        convKey: read.convKey,
      }]]);
      if (streaming) {
        const batch = await streamAuthorBatch(context, [f.writer.pk], planes);
        expect(batch.complete).toBe(true);
        expect(routed).toContain(wrap.id);
      } else {
        const batch = await syncAuthorBatch(context, [f.writer.pk], planes);
        expect(batch.events.map(({ id }) => id)).toContain(wrap.id);
      }
      expect(requests).toBeGreaterThan(0);
      expect(f.published.get(f.writer.pk)).toBeUndefined();
    } finally {
      store.dispose();
    }
  }
});

it("public live route lookup and AUTH use the same transient capability without retaining it", async () => {
  const f = await fixture();
  f.capabilities.adoptPosting(channelId, 1, { secret: f.secret });
  const foreign = writerGroupKey(new Uint8Array(32).fill(9), hexToBytes(channelId), 1);
  const authors = [f.writer.pk, foreign.pk];
  expect(authors.filter((author) => f.signers.get(author))).toEqual([f.writer.pk]);
  await f.signers.onAuthRequired(f.context(authors));
  expect(f.answers).toEqual([f.writer.pk]);
  await f.signers.onAuthRequired(f.context(null));
  expect(f.answers).toEqual([f.writer.pk]);
  expect(f.published.pubkeys()).toEqual([]);
});

it("revocation and root changes reject captured writer AUTH even after publication retained its secret", async () => {
  const changes = [
    (f: Awaited<ReturnType<typeof fixture>>) => f.state.member = false,
    (f: Awaited<ReturnType<typeof fixture>>) => f.state.banned = true,
    (f: Awaited<ReturnType<typeof fixture>>) => f.state.permitted = false,
    (f: Awaited<ReturnType<typeof fixture>>) => f.state.blocked = true,
    (f: Awaited<ReturnType<typeof fixture>>) => f.state.active = false,
    (f: Awaited<ReturnType<typeof fixture>>) => f.material.root_epoch++,
    (f: Awaited<ReturnType<typeof fixture>>) => f.channel.private = true,
    (f: Awaited<ReturnType<typeof fixture>>) => f.channel.deleted = true,
    (f: Awaited<ReturnType<typeof fixture>>) => f.state.present = false,
    (f: Awaited<ReturnType<typeof fixture>>) => f.state.policyAvailable = false,
    (f: Awaited<ReturnType<typeof fixture>>) => f.capabilities.removePrivateCapabilities(channelId),
    (f: Awaited<ReturnType<typeof fixture>>) => f.setLedger("unavailable"),
    (f: Awaited<ReturnType<typeof fixture>>) => f.setLedger({ ...f.ledger, activeWriter: undefined }),
    (f: Awaited<ReturnType<typeof fixture>>) =>
      f.setLedger({
        ...f.ledger,
        windows: f.ledger.windows.map((window) => ({
          ...window,
          stops: new Map([[f.self, 1500]]),
        })),
      }),
  ];
  for (const change of changes) {
    const f = await fixture();
    f.capabilities.adoptPosting(channelId, 1, { secret: f.secret });
    f.published.register([f.writer]);
    const captured = f.signers.get(f.writer.pk)!;
    expect(captured).toBeDefined();
    change(f);
    expect(f.signers.get(f.writer.pk)).toBeUndefined();
    await f.signers.onAuthRequired(f.context([f.writer.pk]));
    expect(f.answers).toEqual([]);
    await expect(captured.signEvent({
      kind: 22242,
      created_at: 2,
      tags: [["relay", url], ["challenge", "challenge"]],
      content: "",
    })).rejects.toThrow("public writer AUTH capability unavailable");
  }
});

it("a root change while another AUTH answer awaits prevents the following writer answer", async () => {
  const f = await fixture();
  f.capabilities.adoptPosting(channelId, 1, { secret: f.secret });
  const read = channelGroupKey(hexToBytes(f.material.community_root), hexToBytes(channelId), 0);
  f.signers.register([read]);
  f.afterAnswer(() => f.material.root_epoch++);
  await f.signers.onAuthRequired(f.context([read.pk, f.writer.pk]));
  expect(f.answers).toEqual([read.pk]);
  expect(f.published.get(read.pk)).toBeDefined();
  expect(f.published.get(f.writer.pk)).toBeUndefined();
});
