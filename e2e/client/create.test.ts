import { expect } from "@std/expect";
import { it } from "@std/testing/bdd";
import { type Debugger, EventStore } from "applesauce-core";
import { generateSecretKey } from "applesauce-core/helpers/keys";
import { type ISigner, PrivateKeySigner } from "applesauce-signers";
import { EMPTY, NEVER, Subject } from "rxjs";
import type { NostrEvent } from "applesauce-core/helpers/event";
import { ConcordClient } from "@/client/client.ts";
import { deferred, fakeRelayPool } from "@/client/__tests__/test-utils.ts";
import { memoryStorage } from "@/client/storage/key-value/memory.ts";
import { readMirrorDocument } from "@/client/community-list/mirror.ts";
import { pendingCreationsKey } from "@/client/storage/key-value/keys.ts";
import type { NormalizedConcordStorage } from "@/client/storage/key-value/storage.ts";
import type { PendingCreation } from "@/client/community-list/creation-journal.ts";
import { createMemoryEnvelopeDatabaseFactory } from "@/client/storage/envelopes/memory/database.ts";
import type { ConcordEnvelopeDatabaseFactory } from "@/client/storage/envelopes/database.ts";
import { settle, waitFor } from "@/client/__tests__/settle.ts";
import { deriveConcordKeys } from "@/helpers/keys.ts";
import { decodeWrap } from "@/helpers/gift-wrap.ts";
import { liveFixture } from "../fixtures/envelopes.ts";

async function setup(
  peers = true,
  wrapSigner?: (signer: PrivateKeySigner) => ISigner,
  resources?: {
    signer?: PrivateKeySigner;
    storage?: NormalizedConcordStorage;
    envelopes?: ConcordEnvelopeDatabaseFactory;
  },
) {
  const signer = resources?.signer ?? new PrivateKeySigner(generateSecretKey());
  const account = await signer.getPublicKey();
  const net = fakeRelayPool();
  const slow = new Subject<NostrEvent>();
  const relay = net.pool.relay.bind(net.pool);
  let authorityReads = 0;
  net.pool.relay = ((url: string) => ({
    ...relay(url),
    url,
    request: (filters: Array<{ kinds?: number[] }>) => {
      if (!filters.some((filter) => filter.kinds?.includes(1059))) return EMPTY;
      authorityReads++;
      return url === "wss://healthy" ? EMPTY : url === "wss://slow" ? slow : NEVER;
    },
  })) as unknown as typeof net.pool.relay;
  const deliver = liveFixture(net.pool);
  const echo = net.published$.subscribe((event) => deliver(event));
  const store = new EventStore();
  const logs: string[] = [];
  const makeLogger = (): Debugger =>
    Object.assign(
      (...args: unknown[]) => logs.push(args.map(String).join(" ")),
      { extend: makeLogger, enabled: true },
    ) as unknown as Debugger;
  const storage = resources?.storage ?? memoryStorage();
  const relays = peers ? ["wss://healthy", "wss://slow", "wss://silent"] : ["wss://healthy"];
  const client = new ConcordClient({
    signer: wrapSigner?.(signer) ?? signer,
    pool: net.pool,
    eventStore: store,
    storage,
    envelopeDatabaseFactory: resources?.envelopes,
    relays,
    watchDirectInvites: false,
    historySync: "off",
    logger: makeLogger(),
  });
  await client.start();
  const close = async () => {
    echo.unsubscribe();
    slow.complete();
    client.dispose();
    store.dispose();
    await settle();
  };
  return { client, signer, account, net, storage, relays, deliver, logs, reads: () => authorityReads, close };
}

async function pending(f: { storage: NormalizedConcordStorage; account: string }): Promise<PendingCreation[]> {
  return JSON.parse((await f.storage.getItem(pendingCreationsKey(f.account))) ?? "[]");
}

for (const peers of [false, true]) {
  it(`public create installs genesis, general and owner with own relay echoes and ${peers ? "slow/silent peers" : "a healthy relay"}`, async () => {
    const f = await setup(peers);
    try {
      for (const name of ["Cold", "Warm"]) {
        const community = await f.client.createNewCommunity(name, "Created publicly", f.relays);
        await settle();
        expect(community.state$.value.metadata?.name).toBe(name);
        expect(community.state$.value.channels.map((channel) => channel.name)).toEqual(["general"]);
        expect(community.state$.value.members.has(f.account)).toBe(true);
        const keys = deriveConcordKeys(community.material, []);
        const control = f.net.published.filter((wire) => wire.pubkey === keys.control.pk)
          .map((wire) => decodeWrap(wire, keys.control.convKey)!.rumor);
        expect(control.some((rumor) => rumor.tags.some(([tag, value]) => tag === "vsk" && value === "0"))).toBe(true);
        expect(control.some((rumor) => rumor.tags.some(([tag, value]) => tag === "vsk" && value === "2"))).toBe(true);
      }
      expect(f.reads()).toBeGreaterThan(0);
    } finally {
      await f.close();
    }
  });
}

it("pending genesis is hidden from observers, lookup and membership; ordinary pending-authority writes remain refused", async () => {
  const entered = deferred();
  const release = deferred();
  let first = true;
  const f = await setup(true, (signer) => ({
    getPublicKey: () => signer.getPublicKey(),
    nip44: signer.nip44,
    signEvent: async (draft) => {
      if (first && draft.kind === 20014) {
        first = false;
        entered.resolve();
        await release.promise;
      }
      return signer.signEvent(draft);
    },
  }));
  const observed = new Set<string>();
  const observe = f.client.communities$.subscribe((communities) => {
    for (const community of communities) {
      const id = community.material.community_id;
      if (observed.has(id)) continue;
      observed.add(id);
      void f.client.getCommunity(id)?.start();
    }
  });
  try {
    const creating = f.client.createNewCommunity("Observed", "", f.relays);
    await entered.promise;
    const [intent] = await pending(f);
    expect(f.client.communities$.value).toEqual([]);
    expect(f.client.getCommunity(intent.material.community_id)).toBeUndefined();
    expect((await readMirrorDocument(f.storage, f.account))?.entries ?? []).toEqual([]);
    await f.client.saveCommunityList();
    expect(f.net.published).toEqual([]);
    expect(f.reads()).toBe(0);
    release.resolve();
    const community = await creating;
    await waitFor(() => f.reads() > 0);
    expect(community.state$.value.channels.length).toBe(1);
    expect(f.reads()).toBeGreaterThan(0);
    const before = f.net.published.length;
    await expect(community.admin.editMetadata({ name: "Not settled" })).rejects.toThrow("synchronizing");
    expect(f.net.published.length).toBe(before);
  } finally {
    release.resolve();
    observe.unsubscribe();
    await f.close();
  }
});

it("a failed genesis publication retains only private intent and reports its id and stage without secrets", async () => {
  const f = await setup();
  try {
    let first: string | undefined;
    f.net.setPublishOutcome((wire) => {
      if (wire.kind === 1059) first ??= wire.id;
      if (wire.id === first) {
        return new Error("genesis relay refused");
      }
      return undefined;
    });
    const failure = await f.client.createNewCommunity("Private name", "Private description", f.relays).catch((error) =>
      error
    );
    expect(failure.message).toContain("genesis-1");
    await settle();
    const [intent] = await pending(f);
    expect(intent.steps[0].wrap).toBeDefined();
    expect(f.client.communities$.value).toEqual([]);
    expect(f.client.getCommunity(intent.material.community_id)).toBeUndefined();
    expect((await readMirrorDocument(f.storage, f.account))?.entries ?? []).toEqual([]);
    expect(f.reads()).toBe(0);
    const serialized = JSON.stringify(failure, Object.getOwnPropertyNames(failure));
    expect(serialized).toContain(intent.material.community_id);
    expect(serialized).not.toContain(intent.material.community_root);
    expect(serialized).not.toContain("Private name");
    expect(serialized).not.toContain("Private description");
    expect(f.logs.join(" ")).toContain("genesis-1");
    expect(f.logs.join(" ")).toContain(intent.material.community_id);
    expect(f.logs.join(" ")).not.toContain(intent.material.community_root);
    expect(f.logs.join(" ")).not.toContain("Private name");
    expect(f.logs.join(" ")).not.toContain("Private description");
  } finally {
    await f.close();
  }
});

for (const dispose of [false, true]) {
  it(`${dispose ? "dispose" : "stop"} during signer preparation preserves hidden intent; late signer completion cannot dispatch`, async () => {
    const entered = deferred();
    const release = deferred();
    let first = true;
    const f = await setup(true, (signer) => ({
      getPublicKey: () => signer.getPublicKey(),
      nip44: signer.nip44,
      signEvent: async (draft) => {
        if (first && draft.kind === 20014) {
          first = false;
          entered.resolve();
          await release.promise;
        }
        return signer.signEvent(draft);
      },
    }));
    try {
      const creating = f.client.createNewCommunity("Retired", "", f.relays).catch((error) => error);
      await entered.promise;
      const [intent] = await pending(f);
      if (dispose) f.client.dispose();
      else f.client.stop();
      expect(await creating).toBeInstanceOf(Error);
      release.resolve();
      await settle();
      expect(f.net.published).toEqual([]);
      expect(f.client.getCommunity(intent.material.community_id)).toBeUndefined();
      expect((await pending(f)).length).toBe(1);
      expect((await readMirrorDocument(f.storage, f.account))?.entries ?? []).toEqual([]);
      expect(f.reads()).toBe(0);
    } finally {
      release.resolve();
      await f.close();
    }
  });
}

for (const lostAt of [1, 2, 3, 4]) {
  it(`lost acknowledgment at setup ${lostAt} resumes on a fresh client with the exact persisted envelope and identity`, async () => {
    const f = await setup();
    let attempted: NostrEvent | undefined;
    const sends = new Set<string>();
    f.net.setPublishOutcome((wire) => {
      if (wire.kind === 1059) sends.add(wire.id);
      if (wire.kind === 1059 && sends.size === lostAt) {
        attempted = wire;
        return new Error("ack lost after remote storage");
      }
      return undefined;
    });
    await expect(f.client.createNewCommunity("Recover", "", f.relays)).rejects.toThrow("incomplete");
    const [intent] = await pending(f);
    expect(JSON.stringify(intent.steps[lostAt - 1].wrap)).toBe(JSON.stringify(attempted));
    await f.close();
    const next = await setup(true, undefined, f);
    try {
      await waitFor(() => next.client.communities$.value.length === 1);
      await waitFor(async () => (await pending(next)).length === 0);
      const community = next.client.getCommunity(intent.material.community_id)!;
      await waitFor(() => !!community.state$.value.metadata);
      expect(JSON.stringify(next.net.published[0])).toBe(JSON.stringify(attempted));
      expect(community.state$.value.metadata?.name).toBe("Recover");
      expect(community.state$.value.members.has(next.account)).toBe(true);
      expect((await readMirrorDocument(next.storage, next.account))?.entries.length).toBe(1);
    } finally {
      await next.close();
    }
  });
}

for (const failAt of ["initial", "signed", "promotion", "clear"] as const) {
  it(`fault at ${failAt} persistence never loses pending identity or promotes unconfirmed genesis`, async () => {
    const base = memoryStorage();
    let fail = true;
    const storage: NormalizedConcordStorage = {
      ...base,
      setItem: async (key, value) => {
        const records = key.includes("pending-creations") ? JSON.parse(value) as PendingCreation[] : undefined;
        const hit = failAt === "initial"
          ? !!records?.length && !records[0].steps[0].wrap
          : failAt === "signed"
          ? !!records?.[0]?.steps[0].wrap
          : failAt === "promotion"
          ? key.startsWith("concord:community-list:")
          : records?.length === 0;
        if (fail && hit) throw new Error("Injected persistence failure");
        return await base.setItem(key, value);
      },
    };
    const f = await setup(true, undefined, { storage });
    try {
      await expect(f.client.createNewCommunity("Fault", "", f.relays)).rejects.toThrow();
      if (failAt === "initial") {
        expect(f.net.published).toEqual([]);
        expect(await pending(f)).toEqual([]);
        return;
      }
      const [intent] = await pending(f);
      expect(intent).toBeDefined();
      if (failAt !== "clear") expect(f.client.communities$.value).toEqual([]);
      if (failAt === "signed") expect(f.net.published).toEqual([]);
      const cid = intent.material.community_id;
      await f.close();
      fail = false;
      const next = await setup(true, undefined, f);
      try {
        await waitFor(async () => (await pending(next)).length === 0);
        expect(next.client.communities$.value.length).toBe(1);
        expect(next.client.getCommunity(cid)).toBeDefined();
        expect((await readMirrorDocument(storage, f.account))?.entries.length).toBe(1);
        if (failAt === "clear") expect(next.net.published.filter((wire) => wire.kind === 1059)).toEqual([]);
      } finally {
        await next.close();
      }
    } finally {
      await f.close();
    }
  });
}

it("an unavailable recovery signer leaves intent private and does not block an unrelated restored community", async () => {
  let refuse = false;
  const f = await setup(false, (signer) => ({
    getPublicKey: () => signer.getPublicKey(),
    nip44: signer.nip44,
    signEvent: (draft) =>
      refuse && draft.kind === 20014
        ? Promise.reject(new Error("private signer diagnostic must not leak"))
        : signer.signEvent(draft),
  }));
  const existing = await f.client.createNewCommunity("Existing", "", f.relays);
  refuse = true;
  await expect(f.client.createNewCommunity("Pending", "", f.relays)).rejects.toThrow("genesis-1");
  const [intent] = await pending(f);
  await f.close();
  const next = await setup(false, (signer) => ({
    getPublicKey: () => signer.getPublicKey(),
    nip44: signer.nip44,
    signEvent: (draft) =>
      draft.kind === 20014
        ? Promise.reject(new Error("private signer diagnostic must not leak"))
        : signer.signEvent(draft),
  }), f);
  try {
    await waitFor(() => next.logs.some((log) => log.includes(intent.material.community_id)));
    expect(next.client.communities$.value.length).toBe(1);
    expect(next.client.getCommunity(existing.communityId)).toBeDefined();
    expect(next.client.getCommunity(intent.material.community_id)).toBeUndefined();
    expect((await pending(next))[0].material.community_id).toBe(intent.material.community_id);
    expect(next.logs.join(" ")).not.toContain("private signer diagnostic");
  } finally {
    await next.close();
  }
});

it("nonaccepting relays keep exact setup private without retry loops", async () => {
  const f = await setup();
  try {
    let sends = 0;
    f.net.setPublishOutcome(() => {
      sends++;
      return [{ ok: false, from: "wss://healthy", message: "offline" }];
    });
    await expect(f.client.createNewCommunity("Offline", "", f.relays)).rejects.toThrow("genesis-1");
    await settle();
    expect(sends).toBe(f.relays.length);
    expect(f.client.communities$.value).toEqual([]);
    const [record] = await pending(f);
    expect(record.steps[0].wrap).toBeDefined();
    expect(record.steps[0].confirmed).toBe(false);
  } finally {
    await f.close();
  }
});

it("stop rejects a parked initial journal save without discarding its eventual durable intent", async () => {
  const entered = deferred();
  const release = deferred();
  const base = memoryStorage();
  let hold = true;
  const storage: NormalizedConcordStorage = {
    ...base,
    setItem: async (key, value) => {
      if (hold && key.includes("pending-creations")) {
        hold = false;
        entered.resolve();
        await release.promise;
      }
      await base.setItem(key, value);
    },
  };
  const f = await setup(true, undefined, { storage });
  try {
    const creating = f.client.createNewCommunity("Parked storage", "", f.relays).catch((error) => error);
    await entered.promise;
    f.client.stop();
    expect((await creating).message).toContain("(intent)");
    expect(f.net.published).toEqual([]);
    release.resolve();
    await settle();
    expect((await pending(f)).length).toBe(1);
    await f.client.start();
    await waitFor(async () => (await pending(f)).length === 0);
    expect(f.client.communities$.value.length).toBe(1);
  } finally {
    release.resolve();
    await f.close();
  }
});

for (const race of [false, true]) {
  it(`a retained promoted intent cannot undo accepted leave${race ? " racing a blocked recovery storage read" : " on restart"}`, async () => {
    const base = memoryStorage();
    let failClear = true;
    const storage: NormalizedConcordStorage = {
      ...base,
      setItem: async (key, value) => {
        if (failClear && key.includes("pending-creations") && value === "[]") throw new Error("clear failed");
        await base.setItem(key, value);
      },
    };
    const memory = createMemoryEnvelopeDatabaseFactory();
    const entered = deferred();
    const release = deferred();
    let hold = false;
    const envelopes: ConcordEnvelopeDatabaseFactory = (account, cid) => {
      const db = memory(account, cid);
      const read = db.communityState.bind(db);
      db.communityState = async () => {
        if (hold) {
          hold = false;
          entered.resolve();
          await release.promise;
        }
        return await read();
      };
      return db;
    };
    const f = await setup(false, undefined, { storage, envelopes });
    try {
      await expect(f.client.createNewCommunity("Removed", "", f.relays)).rejects.toThrow("journal-clear");
      const [intent] = await pending(f);
      const cid = intent.material.community_id;
      failClear = false;
      if (race) {
        f.client.stop();
        hold = true;
        await f.client.start();
        await entered.promise;
        let left = false;
        const leaving = f.client.leave(cid).then(() => {
          left = true;
        });
        await settle();
        expect(left).toBe(false);
        release.resolve();
        await leaving;
      } else {
        await f.client.leave(cid);
      }
      const db = memory(f.account, cid);
      expect((await db.communityState()).state).toBe("erased");
      await db.close();
      const sent = f.net.published.filter((wire) => wire.kind === 1059).length;
      f.client.stop();
      await f.client.start();
      await settle();
      const restored = memory(f.account, cid);
      expect((await restored.communityState()).state).toBe("erased");
      await restored.close();
      expect(f.net.published.filter((wire) => wire.kind === 1059).length).toBe(sent);
      expect(f.client.getCommunity(cid)).toBeUndefined();
      if (!race) {
        expect((await pending(f)).length).toBe(1);
        expect(f.logs.join(" ")).toContain(cid);
      }
    } finally {
      release.resolve();
      await f.close();
    }
  });
}
