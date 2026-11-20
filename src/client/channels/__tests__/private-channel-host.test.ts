import { expect } from "@std/expect";
import { it } from "@std/testing/bdd";
import { EventStore } from "applesauce-core";
import type { RelayPool } from "applesauce-relay";
import { PrivateKeySigner } from "applesauce-signers";
import { BehaviorSubject, EMPTY, of } from "rxjs";
import { createCommunity } from "../../../helpers/community.ts";
import { convertPrivateChannelMaterial } from "../../../helpers/keys.ts";
import { logger } from "../../../logger.ts";
import type { ChannelKey, CommunityState, JoinMaterial } from "../../../types.ts";
import { MaterialLedger } from "../../runtime/material-ledger.ts";
import { AccountCleanupCoordinator, envelopeCleanupDatabase } from "../../storage/cleanup-coordinator.ts";
import { createMemoryEnvelopeDatabaseFactory } from "../../storage/envelopes/memory/database.ts";
import { ConcordEnvelopeStore } from "../../storage/envelopes/store.ts";
import { memoryStorage } from "../../storage/key-value/memory.ts";
import { ChannelAccess } from "../channel-access.ts";
import { ChannelEphemerals } from "../ephemerals.ts";
import { PrivateChannelHost, type PrivateChannelMaterialStage } from "../private-channel-host.ts";

const key: ChannelKey = { id: "12".repeat(32), key: "34".repeat(32), epoch: 1, name: "Private" };
const name = `channel:${key.id}`;
const descriptor = { channel_id: key.id, name: key.name, private: true };

function gate(): { wait: Promise<void>; release(): void } {
  let release!: () => void;
  const wait = new Promise<void>((resolve) => release = resolve);
  return { wait, release };
}

async function fixture(options: {
  historical?: boolean;
  empty?: boolean;
  openGate?: { entered: ReturnType<typeof gate>; unblock: ReturnType<typeof gate> };
  save?(candidate: JoinMaterial): Promise<void>;
} = {}) {
  const signer = new PrivateKeySigner(new Uint8Array(32).fill(5));
  const pubkey = await signer.getPublicKey();
  const seed = (await createCommunity({ ownerPubkey: pubkey, name: "Test", relays: [] })).material;
  const held = { ...seed, channels: options.empty ? [] : [key] };
  const material = options.historical ? convertPrivateChannelMaterial(held, key.id, 10_000) : held;
  const state = new BehaviorSubject<CommunityState>({
    material,
    channels: [options.historical ? { ...descriptor, private: false } : descriptor],
    roles: [],
    grants: new Map(),
    banlist: new Set(),
    inviteLinks: new Set(),
    members: new Set(),
    dissolved: false,
  });
  const factory = createMemoryEnvelopeDatabaseFactory();
  const database = factory(pubkey, seed.community_id);
  const store = new ConcordEnvelopeStore(database);
  const eventStore = new EventStore();
  const storage = memoryStorage();
  const errors: unknown[] = [];
  const cleanup = new AccountCleanupCoordinator({
    account: pubkey,
    storage,
    database: envelopeCleanupDatabase(factory),
    resolvePrepared: () => Promise.resolve("unresolved"),
    report: (error) => errors.push(error),
  });
  await cleanup.load();
  const ledger = new MaterialLedger<PrivateChannelMaterialStage>(material, {
    save: async (candidate) => await options.save?.(candidate),
    install: ({ material, staged }) => staged?.install(material),
  });
  const signals = new ChannelEphemerals();
  const channelAccess = new ChannelAccess({
    database,
    viewer: pubkey,
    policy: () => undefined,
    readKey: () => undefined,
    relayUrls: () => [],
    reread: () => EMPTY,
  });
  const opened: string[] = [];
  const host = new PrivateChannelHost({
    pubkey,
    signer,
    pool: { status$: EMPTY, subscription: () => EMPTY } as unknown as RelayPool,
    eventStore,
    log: logger,
    historySync: "off",
    protocolRelays: () => [],
    transportRelays: of([]),
    bans: of(new Set<string>()),
    rotationDiagnostics: undefined,
    ledger,
    authority: {
      state$: state,
      changes$: state,
      get current() {
        return state.value;
      },
      present: true,
      rotationReady: true,
      live: true,
      removalReady: true,
      ready: () => Promise.resolve(),
      assertActive: () => {},
    },
    store: {
      partitionState: (partition) => store.partitionState(partition),
      partition: async (partition, reopen) => {
        options.openGate?.entered.release();
        if (options.openGate) await options.openGate.unblock.wait;
        return await store.partition(partition, reopen);
      },
    },
    cleanup,
    storage,
    diagnostics: { report: ({ error }) => errors.push(error) },
    signals,
    writers: {
      forPrivateChannel: () => ({
        policy: () => undefined,
        postingMaterial: () => undefined,
        scopedAccess: channelAccess,
      }),
    },
    installMaterial: (material, install) => {
      install();
      state.next({ ...state.value, material });
    },
    storageEffects: {
      opened: (_, partition) => opened.push(partition.lease.generation),
      fence: () => {},
      removed: () => {},
    },
    admissionEffects: { activity: () => {}, pinInput: () => {} },
  });
  return {
    host,
    ledger,
    state,
    database,
    opened,
    errors,
    close: async () => {
      options.openGate?.unblock.release();
      host.dispose();
      ledger.dispose();
      await host.drain();
      state.complete();
      channelAccess.dispose();
      signals.dispose();
      eventStore.dispose();
      store.dispose();
      await database.close();
    },
  };
}

it("private host fences an already admitted open before erasing its newly-created generation", async () => {
  const openGate = { entered: gate(), unblock: gate() };
  const f = await fixture({ openGate });
  try {
    f.host.reconcile();
    await openGate.entered.wait;
    const leave = f.host.leave(key.id);
    expect(f.host.fenced(key.id)).toBe(true);
    openGate.unblock.release();
    await leave;
    await f.host.drain();
    expect(f.opened).toEqual([]);
    expect(f.host.get(key.id)).toBeUndefined();
    expect(f.ledger.current.material.channels).toEqual([]);
    expect((await f.database.partitionState(name))?.state).toBe("erased");
    expect(f.errors).toEqual([]);
  } finally {
    await f.close();
  }
});

it("a startup private engine does not install after its Control entitlement disappears", async () => {
  const openGate = { entered: gate(), unblock: gate() };
  const f = await fixture({ openGate });
  try {
    f.host.reconcile(undefined, true);
    await openGate.entered.wait;
    f.state.next({ ...f.state.value, channels: [{ ...descriptor, deleted: true }] });
    openGate.unblock.release();
    await f.host.drain();
    expect(f.opened).toEqual([]);
    expect(f.host.get(key.id)).toBeUndefined();
    expect(f.ledger.current.material.channels).toEqual([key]);
    expect((await f.database.partitionState(name))?.state).toBe("open");
  } finally {
    await f.close();
  }
});

it("a parked open replans against a subsequently committed channel key instead of exposing the old one", async () => {
  const openGate = { entered: gate(), unblock: gate() };
  const f = await fixture({ openGate });
  try {
    f.host.reconcile();
    await openGate.entered.wait;
    await f.host.persistChannelKey({ ...key, epoch: 2, key: "56".repeat(32) });
    f.host.reconcile(); // the stale open still owns this channel slot at this point
    openGate.unblock.release();
    await f.host.drain();
    expect(f.opened.length).toBe(1);
    expect(f.host.get(key.id)?.epoch$.value).toBe(2);
  } finally {
    await f.close();
  }
});

it("historical capability starts a scoped read-only child without restoring a posting key", async () => {
  const f = await fixture({ historical: true });
  try {
    let phase: string | undefined;
    const status = f.host.status$.subscribe((channels) => phase = channels.get(key.id)?.phase);
    try {
      f.host.reconcile();
      await f.host.drain();
      expect(phase).toBe("live");
      expect(f.host.get(key.id)?.routeWriterChat({ kind: 9, created_at: 1, content: "not allowed", tags: [] }))
        .toBeUndefined();
      expect(f.opened.length).toBe(1);
      expect(f.ledger.current.material.channels).toEqual([]);
      await f.host.leave(key.id);
      expect(phase).toBeUndefined();
      expect(f.ledger.current.material.private_history).toBeUndefined();
      expect((await f.database.partitionState(name))?.state).toBe("erased");
    } finally {
      status.unsubscribe();
    }
  } finally {
    await f.close();
  }
});

it("a stale Direct Invite key is restored instead of installing after Control changes during save", async () => {
  const saving = gate();
  const allowSave = gate();
  const f = await fixture({
    empty: true,
    save: async (candidate) => {
      if (!candidate.channels.length) return;
      saving.release();
      await allowSave.wait;
    },
  });
  try {
    const receive = f.host.receive([key]);
    await saving.wait;
    f.state.next({ ...f.state.value, channels: [{ ...descriptor, deleted: true }] });
    allowSave.release();
    expect(await receive).toBe(false);
    expect(f.ledger.current.material.channels).toEqual([]);
    expect(f.host.get(key.id)).toBeUndefined();
  } finally {
    allowSave.release();
    await f.close();
  }
});
