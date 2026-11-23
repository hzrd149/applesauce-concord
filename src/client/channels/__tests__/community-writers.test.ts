import { expect } from "@std/expect";
import { CommunityLifecycle } from "../../runtime/community-lifecycle.ts";
import { testRuntime } from "../../__tests__/test-utils.ts";
import { it } from "@std/testing/bdd";
import { EventStore } from "applesauce-core";
import { PrivateKeySigner } from "applesauce-signers";
import { defer, EMPTY, of } from "rxjs";
import { createCommunity } from "../../../helpers/community.ts";
import { deriveChannelPlanes, deriveConcordKeys } from "../../../helpers/keys.ts";
import { giftWrap } from "../../../operations/gift-wrap.ts";
import { logger } from "../../../logger.ts";
import { type CommunityState, PERM } from "../../../types.ts";
import { MaterialLedger } from "../../runtime/material-ledger.ts";
import { valueStream } from "../../runtime/value-stream.ts";
import { MembershipProjections } from "../../state/membership-projections.ts";
import { createMemoryEnvelopeDatabaseFactory } from "../../storage/envelopes/memory/database.ts";
import { envelopeFromDecoded } from "../../storage/envelopes/evidence.ts";
import { ConcordEnvelopeStore } from "../../storage/envelopes/store.ts";
import { memoryStorage } from "../../storage/key-value/memory.ts";
import { readEnvelopeSource } from "../../sync/history-evidence.ts";
import type { SyncRead } from "../../sync/context.ts";
import { decodeReceivedWrap } from "../../sync/receive.ts";
import { ChannelAccess } from "../channel-access.ts";
import { CommunityWriters } from "../community-writers.ts";
import { WriterCapabilityStore } from "../writer-capabilities.ts";
import { WriterPolicy } from "../writer-policy.ts";
import type { PrivateChannelMaterialStage } from "../private-channel-host.ts";

const channelId = "12".repeat(32);
const chat = { kind: 9, content: "content", tags: [], created_at: 1 };
const neverExpected = (): never => {
  throw new Error("unexpected I/O");
};

async function fixture() {
  const signer = new PrivateKeySigner(new Uint8Array(32).fill(5));
  const pubkey = await signer.getPublicKey();
  const { material } = await createCommunity({ ownerPubkey: pubkey, name: "Test", relays: [] });
  const channels = [{ channel_id: channelId, name: "General", private: false }];
  let state: CommunityState = {
    material,
    channels,
    roles: [],
    grants: new Map(),
    banlist: new Set(),
    inviteLinks: new Set(),
    members: new Set([pubkey]),
    dissolved: false,
    everyone: { permissions: String(PERM.VIEW_CHANNEL | PERM.SEND_MESSAGES) },
    channelOverwrites: new Map(),
    channelSync: new Map(),
  };
  const lifecycle = new CommunityLifecycle();
  let selfDelete = false;
  const keys = deriveConcordKeys(material, channels);
  const eventStore = new EventStore();
  const database = createMemoryEnvelopeDatabaseFactory()(pubkey, material.community_id);
  const store = new ConcordEnvelopeStore(database);
  let rolloverEntered!: () => void;
  const rolloverWait = new Promise<void>((resolve) => rolloverEntered = resolve);
  const ledger = new MaterialLedger<PrivateChannelMaterialStage>(material, { save: neverExpected });
  const membership = new MembershipProjections({
    owner: pubkey,
    nowMs: 1000,
    acceptedGuestbooks: [],
    isBanned: () => false,
    authorizesKick: () => false,
  });
  const channelAccess = new ChannelAccess({
    database,
    viewer: pubkey,
    policy: (channel) => writers.route.visibilityPolicy(channel),
    readKey: (row, source) => writers.route.channelReadCapability(row, source),
    relayUrls: () => [],
    reread: () => EMPTY,
  });
  const currentView = () => ({
    material,
    state,
    revision: 0,
    baseKeys: ledger.current.baseKeys,
    planes: deriveChannelPlanes(material, channels),
  });
  const writers: CommunityWriters = new CommunityWriters({
    pubkey,
    signer,
    eventStore,
    storage: memoryStorage(),
    diagnostics: { report: neverExpected },
    syncLog: logger,
    signers: { register: neverExpected },
    publisher: { sendUnchanged: neverExpected },
    ledger,
    membership,
    history: {
      retiredPublicRoots: () => [],
      historicalRoots: () => [],
      channelCutoffs: () => new Map(),
      siblingPending: false,
    },
    cleanup: { blocked: () => false },
    channelAccess,
    capabilities: new WriterCapabilityStore(),
    policy: new WriterPolicy({
      view: valueStream(currentView, EMPTY),
      material: valueStream(() => material, EMPTY),
      membership,
    }),
    editions: { publishEdition: neverExpected },
    channelAdministration: { rotateChannel: neverExpected },
    privateChannels: {
      get: neverExpected,
      adoptDeliveredKey: neverExpected,
      assertPrivateWrite: neverExpected,
      fenced: neverExpected,
    },
    selfDeleteProof: () => Promise.resolve(selfDelete),
    keys: () => keys,
    partition: (name) => store.partition(name),
    transport: {
      urls: () => [],
      // Any authority reread spreads this transport, which reads its pool.
      sync: {
        get pool(): never {
          return neverExpected();
        },
      } as unknown as SyncRead,
      material$: valueStream(
        () => material,
        defer(() => {
          rolloverEntered();
          return of(material);
        }),
      ),
      coverage: valueStream(() => new Map(), of(new Map())),
      retainAccess: neverExpected,
      route: neverExpected,
      echo: neverExpected,
    },
    runtime: {
      ...testRuntime(valueStream(() => state, EMPTY)),
      lifecycle,
      authority: {
        state$: valueStream(() => state, EMPTY),
        view$: valueStream(currentView, EMPTY),
        get current() {
          return currentView();
        },
        hydrated: true,
        authority$: of(true),
      },
      assertActive: () => lifecycle.assertActive(),
    },
    waitForAuthorityView: () => Promise.resolve(),
  });
  return {
    writers,
    keys,
    signer,
    rolloverWait,
    suspend: () => state = { ...state, suspendedChannelPolicy: new Set([channelId]) },
    dissolve: () => {
      lifecycle.seal();
      writers.dispose();
    },
    proveSelfDelete: () => selfDelete = true,
    close: async () => {
      writers.dispose();
      await writers.drain();
      channelAccess.dispose();
      membership.dispose();
      ledger.dispose();
      eventStore.dispose();
      store.dispose();
      await database.close();
    },
  };
}

it("channel publication recomputes permissions after obtaining the initial write route", async () => {
  const f = await fixture();
  try {
    const prepared = await f.writers.route.prepareWrite(channelId, {
      ...chat,
      tags: [["channel", channelId], ["epoch", String(f.keys.material.root_epoch)]],
    });
    expect(prepared.route?.address).toBe(f.keys.channels.get(channelId)?.pk);
    prepared.assertCurrent();
    f.suspend();
    expect(prepared.assertCurrent).toThrow(/channel posting authority/);
  } finally {
    await f.close();
  }
});

it("writer rollover waits for the successor member proof and cancels without signing on teardown", async () => {
  const f = await fixture();
  try {
    const rollover = f.writers.finishRootWriter(channelId, () => {});
    await f.rolloverWait;
    f.writers.dispose();
    await expect(rollover).rejects.toThrow("authority was cancelled");
  } finally {
    await f.close();
  }
});

it("channel visibility accepts only the exact public read source of a retained signed wrap", async () => {
  const f = await fixture();
  try {
    const read = f.keys.channels.get(channelId)!;
    const epoch = f.keys.material.root_epoch;
    const plane = f.keys.planes.get(read.pk)!;
    const wrap = await giftWrap(read.sk, read.convKey, f.signer)({
      ...chat,
      tags: [["channel", channelId], ["epoch", String(epoch)], ["ms", "0"]],
    });
    const decoded = decodeReceivedWrap(wrap, plane)!;
    const source = readEnvelopeSource("channel", epoch, read.pk, epoch);
    const row = envelopeFromDecoded("channels", wrap, decoded, plane, [source]);
    expect(f.writers.route.visibilityPolicy(channelId)?.acceptsSource(row, source)).toBe(true);
    expect(f.writers.route.visibilityPolicy(channelId)?.acceptsSource(row, { ...source, readEpoch: epoch + 1 })).toBe(
      false,
    );
    expect(f.writers.route.visibilityPolicy(channelId)?.acceptsSource(row, { ...source, rootId: "9a".repeat(32) }))
      .toBe(
        false,
      );
  } finally {
    await f.close();
  }
});

it("channel publication allows only proven historical self-scrub after dissolution", async () => {
  const f = await fixture();
  const deletion = { ...chat, kind: 5 };
  try {
    f.dissolve();
    expect(f.writers.route.visibilityPolicy(channelId)).toBeDefined();
    await expect(f.writers.route.prepareWrite(channelId, deletion)).rejects.toThrow("community dissolved");
    f.proveSelfDelete();
    const prepared = await f.writers.route.prepareWrite(channelId, deletion);
    expect(prepared.route).toBeUndefined();
    prepared.assertCurrent();
  } finally {
    await f.close();
  }
});
