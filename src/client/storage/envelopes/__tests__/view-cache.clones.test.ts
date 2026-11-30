import { expect } from "@std/expect";
import { describe, it } from "@std/testing/bdd";
import { BehaviorSubject, filter, firstValueFrom, Subject } from "rxjs";
import { Authority } from "@/client/state/authority.ts";
import { acceptedControlSources } from "@/client/state/authority-evidence.ts";
import { type MembershipAuthority, MembershipProjections } from "@/client/state/membership-projections.ts";
import { EditionFactory } from "@/factories/control.ts";
import { everyoneLocator } from "@/helpers/crypto.ts";
import { getEventHash, getPublicKey } from "@/helpers/crypto-provider.ts";
import { deriveBaseKeys } from "@/helpers/keys.ts";
import { readEnvelopeSource } from "@/client/sync/history-evidence.ts";
import type { CommunityState, JoinMaterial } from "@/types.ts";
import { VSK } from "@/types.ts";
import type { Envelope, StoredEnvelope } from "@/client/storage/envelopes/database.ts";
import { PendingWriteOverlay } from "@/client/storage/envelopes/pending-overlay.ts";
import { valueBytes } from "@/client/storage/envelopes/query.ts";
import { EnvelopeViewCache } from "@/client/storage/envelopes/view-cache.ts";
import { MemoryEnvelopeDatabase } from "@/client/storage/envelopes/memory/database.ts";
import { ConcordEnvelopeStore, type EnvelopeEvidenceView } from "@/client/storage/envelopes/store.ts";
import { fixture } from "./conformance.ts";

function setup(maxRows = 8, maxBytes = 64_000) {
  let stored: Envelope[] = [];
  let revision = 0;
  const overlay = new PendingWriteOverlay();
  const capacity = new Subject<void>();
  const cache = new EnvelopeViewCache(
    {
      page: () => Promise.reject(new Error("Unexpected rumor page")),
      // Real adapters return new objects on every read, even when their data has not changed.
      envelopes: () =>
        Promise.resolve({
          rows: structuredClone(stored).map((row): StoredEnvelope => ({
            ...row,
            projection: { disposition: "pending", judgmentRevision: 0 },
            sourceRevision: revision,
          })),
          revision,
        }),
    },
    overlay,
    capacity,
  );
  const view = cache.observe({}, { partition: "control" }, { mode: "evidence", maxRows, maxBytes });
  let a: EnvelopeEvidenceView = { rows: [], hydration: { status: "provisional" } };
  let b: EnvelopeEvidenceView = a;
  const subs = [
    view.subscribe((value) => a = value as EnvelopeEvidenceView),
    view.subscribe((value) => b = value as EnvelopeEvidenceView),
  ];
  return {
    get a() {
      return a;
    },
    get b() {
      return b;
    },
    get stored() {
      return stored;
    },
    async set(rows: Envelope[], removed = false) {
      stored = structuredClone(rows);
      revision++;
      const ready = firstValueFrom(
        view.pipe(
          filter(({ hydration }) => "revision" in hydration && hydration.revision === revision),
        ),
      );
      cache.invalidate({ partition: "control", type: removed ? "removed" : "updated" });
      await ready;
    },
    dispose() {
      for (const sub of subs) sub.unsubscribe();
      cache.dispose();
      overlay.dispose();
      capacity.complete();
    },
  };
}

function row(view: EnvelopeEvidenceView, n = 1): Envelope {
  return view.rows.find((entry) => entry.wrapId === fixture("control", n).wrapId)!;
}

describe("subscriber clone isolation", () => {
  it("keeps subscribers isolated across changed snapshots and adapter re-reads", async () => {
    const f = setup();
    const first = fixture("control", 1);
    try {
      await f.set([first]);
      const a = row(f.a);
      const b = row(f.b);
      expect(a).not.toBe(b);
      expect(a.rumor).not.toBe(b.rumor);
      expect(a.sources).not.toBe(b.sources);
      const oldArray = f.a.rows;
      await f.set([first, fixture("control", 2)]);
      expect(f.a.rows).not.toBe(oldArray);
      expect(row(f.a)).not.toBe(row(f.b));
      expect(row(f.a)).toEqual(a);
      expect(row(f.b)).toEqual(b);
      await f.set([first, fixture("control", 2), fixture("control", 3)]);
      expect(row(f.a)).not.toBe(row(f.b));
      expect(row(f.a)).toEqual(first);
    } finally {
      f.dispose();
    }
  });

  it("resets nested mutations on a changed snapshot without poisoning peers, originals or byte accounting", async () => {
    const first = fixture("control", 1, {
      source: {
        rootId: "root",
        rootEpoch: 1,
        controlAddress: "control",
        beforeMs: 100,
      },
    });
    const f = setup(8, valueBytes(first) * 8);
    try {
      await f.set([first]);
      const poisoned = row(f.a);
      poisoned.rumor.content = "x".repeat(100_000);
      poisoned.rumor.tags[0][1] = "other channel";
      poisoned.sources[0].beforeMs = 1;
      (poisoned.sources as Envelope["sources"][number][]).push({ rootId: "forged", rootEpoch: 99 });
      poisoned.wrap.tags.push(["p", "forged"]);
      poisoned.seal.content = "forged seal";
      expect(row(f.b)).toEqual(first);
      expect(f.stored).toEqual([first]);
      const annotatedRows = f.a.rows;
      await f.set([first]);
      // Existing contract: coverage-only emissions retain the subscriber's annotations.
      expect(f.a.rows).toBe(annotatedRows);
      expect(row(f.a)).toBe(poisoned);
      expect(row(f.a).rumor.content).toHaveLength(100_000);
      expect(row(f.b)).toEqual(first);
      await f.set([first, fixture("control", 2)]);
      expect(row(f.a)).not.toBe(poisoned);
      expect(row(f.a)).toEqual(first);
      expect(row(f.b)).toEqual(first);
      expect(f.a.hydration.status).toBe("ready");
      expect(valueBytes(f.a.rows)).toBeLessThan(valueBytes(first) * 8);
      // Replacing the subscriber's outer array must not remove the memo's private row entries.
      f.a.rows.length = 0;
      await f.set([first, fixture("control", 2), fixture("control", 3)]);
      expect(f.a.rows).toHaveLength(3);
      expect(row(f.a)).toEqual(first);
    } finally {
      f.dispose();
    }
  });

  for (
    const [name, mutate] of [
      ["cycle", (value: Envelope) => value.rumor.tags.push(value.rumor.tags as unknown as string[])],
      ["toJSON", (value: Envelope) =>
        Object.assign(value.rumor, {
          toJSON: () => {
            throw new Error("called toJSON");
          },
        })],
      ["symbol annotation", (value: Envelope) => Reflect.set(value, Symbol("annotation"), 1)],
      ["hidden annotation", (value: Envelope) => Object.defineProperty(value, "hidden", { value: 1 })],
      ["frozen child", (value: Envelope) => Object.freeze(value.rumor)],
      ["nonextensible row", (value: Envelope) => Object.preventExtensions(value)],
      ["different prototype", (value: Envelope) => Object.setPrototypeOf(value.rumor, null)],
    ] as const
  ) {
    it(`resets a consumer-added ${name} without exposing it in the next changed snapshot`, async () => {
      const f = setup();
      const first = fixture("control", 1);
      try {
        await f.set([first]);
        const previous = row(f.a);
        mutate(previous);
        await f.set([first, fixture("control", 2)]);
        expect(row(f.a)).not.toBe(previous);
        expect(row(f.a)).toEqual(first);
        expect(row(f.b)).toEqual(first);
        expect(Reflect.ownKeys(row(f.a))).toEqual(Reflect.ownKeys(first));
        expect(Object.isFrozen(row(f.a).rumor)).toBe(false);
        expect(Object.isExtensible(row(f.a))).toBe(true);
        expect(Object.getPrototypeOf(row(f.a).rumor)).toBe(Object.prototype);
      } finally {
        f.dispose();
      }
    });
  }

  it("never invokes a subscriber getter or reflects on a replaced nested proxy", async () => {
    const f = setup();
    const first = fixture("control", 1);
    let invoked = 0;
    try {
      await f.set([first]);
      Object.defineProperty(row(f.a).rumor, "content", {
        enumerable: true,
        configurable: true,
        get() {
          invoked++;
          throw new Error("subscriber getter");
        },
      });
      await f.set([first, fixture("control", 2)]);
      expect(invoked).toBe(0);
      expect(row(f.a)).toEqual(first);
      row(f.a).rumor = new Proxy(row(f.a).rumor, {
        getOwnPropertyDescriptor() {
          invoked++;
          throw new Error("subscriber proxy");
        },
        getPrototypeOf() {
          invoked++;
          throw new Error("subscriber proxy");
        },
      });
      await f.set([first, fixture("control", 2), fixture("control", 3)]);
      expect(invoked).toBe(0);
      expect(row(f.a)).toEqual(first);
      expect(row(f.b)).toEqual(first);
    } finally {
      f.dispose();
    }
  });

  it("replaces clones for tighter cutoffs, new sources, relay observations and preferred wraps", async () => {
    const f = setup();
    const first = fixture("control", 1);
    try {
      await f.set([first]);
      for (
        const change of [
          { ...first, sources: first.sources.map((source) => ({ ...source, beforeMs: 1 })) },
          { ...first, sources: [...first.sources, { rootId: "other", rootEpoch: 1 }] },
          { ...first, relays: [...first.relays, { url: "wss://other.example", type: "returned" as const }] },
          {
            ...first,
            wrapId: "rewrapped",
            wrap: { ...first.wrap, id: "rewrapped", created_at: 10 },
            wrapCreatedAt: 10,
          },
        ]
      ) {
        const old = f.a.rows[0];
        await f.set([change]);
        expect(f.a.rows[0]).not.toBe(old);
        expect(f.a.rows[0]).toEqual(change);
        expect(f.b.rows[0]).toEqual(change);
      }
    } finally {
      f.dispose();
    }
  });

  it("forgets removed rows and keeps resident count and byte limits independent of annotations", async () => {
    const first = fixture("control", 1, { wrapAt: 1 });
    const second = fixture("control", 2, { wrapAt: 2 });
    const maxBytes = valueBytes([first, second]);
    const f = setup(3, maxBytes);
    try {
      await f.set([first, second]);
      const old = row(f.a);
      const oldPeer = row(f.b);
      old.rumor.content = "x".repeat(100_000);
      await f.set([first, second, fixture("control", 3, { wrapAt: 3 })]);
      expect(f.a.rows).toHaveLength(2);
      expect(valueBytes(f.a.rows)).toBeLessThanOrEqual(maxBytes);
      expect(valueBytes(f.b.rows)).toBeLessThanOrEqual(maxBytes);
      expect(f.a.hydration).toMatchObject({ status: "incomplete", reason: "budget" });
      await f.set([], true);
      expect(f.a.rows).toHaveLength(0);
      await f.set([first]);
      expect(row(f.a)).not.toBe(old);
      expect(row(f.b)).not.toBe(oldPeer);
      expect(row(f.a)).toEqual(first);
    } finally {
      f.dispose();
    }
  });

  it("does not reuse a stale decoded read cutoff when another row changes the snapshot", async () => {
    const f = setup();
    const first = { ...fixture("control", 1), readSource: { address: "read", epoch: 1, beforeMs: 100 } };
    try {
      await f.set([first]);
      const original = row(f.a);
      const changed = { ...first, readSource: { ...first.readSource, beforeMs: 1 } };
      await f.set([changed, fixture("control", 2)]);
      expect(row(f.a)).not.toBe(original);
      expect(row(f.a).readSource?.beforeMs).toBe(1);
      expect(row(f.b).readSource?.beforeMs).toBe(1);
    } finally {
      f.dispose();
    }
  });

  it("preserves changed alias relationships between equal nested wire values", async () => {
    const f = setup();
    const first = fixture("control", 1);
    // The fixture deliberately shares its outer wrap and seal tag arrays.
    expect(first.wrap.tags).toBe(first.seal.tags);
    try {
      await f.set([first]);
      const old = row(f.a);
      expect(old.wrap.tags).toBe(old.seal.tags);
      const separate = structuredClone(first);
      separate.seal.tags = [...separate.seal.tags];
      await f.set([separate, fixture("control", 2)]);
      expect(row(f.a)).not.toBe(old);
      expect(row(f.a).wrap.tags).not.toBe(row(f.a).seal.tags);
      await f.set([first, fixture("control", 2), fixture("control", 3)]);
      expect(row(f.a).wrap.tags).toBe(row(f.a).seal.tags);
    } finally {
      f.dispose();
    }
  });

  it("does not let optimistic subscriber mutations alter the durable database or another subscriber", async () => {
    const database = new MemoryEnvelopeDatabase();
    const store = new ConcordEnvelopeStore(database);
    const partition = await store.partition("control");
    const first = fixture("control", 1, {
      source: { rootId: "root", rootEpoch: 1, beforeMs: 100 },
    });
    const view = partition.view$({}, { mode: "evidence", maxRows: 8, maxBytes: 64_000 });
    let a: Envelope[] = [];
    let b: Envelope[] = [];
    const subs = [
      view.subscribe((value) => a = value.rows),
      view.subscribe((value) => b = value.rows),
    ];
    const ready = (count: number) =>
      firstValueFrom(view.pipe(filter(({ rows, hydration }) => rows.length === count && hydration.status === "ready")));
    try {
      await ready(0);
      expect((await partition.add(first)).status).toBe("durable");
      await ready(1);
      a[0].rumor.content = "poisoned";
      a[0].rumor.tags[0][1] = "poisoned";
      a[0].sources[0].beforeMs = 1;
      expect(b[0]).toEqual(first);
      expect((await partition.envelopesOf(first.rumorId, { limit: 1 })).rows[0]).toMatchObject({ ...first });
      expect((await partition.add(fixture("control", 2))).status).toBe("durable");
      await ready(2);
      expect(a.find((value) => value.wrapId === first.wrapId)).toEqual(first);
      expect(b.find((value) => value.wrapId === first.wrapId)).toEqual(first);
      expect((await partition.envelopesOf(first.rumorId, { limit: 1 })).rows[0]).toMatchObject({ ...first });
    } finally {
      for (const sub of subs) sub.unsubscribe();
      store.dispose();
      await store.drain();
      await database.close();
    }
  });

  it("does not feed mutations through public folded heads back into Authority on a changed snapshot", async () => {
    // Trusted decoded fixtures: signature verification is an ingress responsibility, not this clone-boundary test.
    const owner = getPublicKey(new Uint8Array(32).fill(1));
    const material: JoinMaterial = {
      community_id: "11".repeat(32),
      owner,
      owner_salt: "33".repeat(32),
      community_root: "44".repeat(32),
      root_epoch: 0,
      channels: [],
      relays: [],
      name: "Synthetic",
    };
    const baseKeys = deriveBaseKeys(material);
    const database = new MemoryEnvelopeDatabase();
    const store = new ConcordEnvelopeStore(database);
    const partition = await store.partition("control");
    const authority = new Authority({ material, baseKeys, revision: 0 });
    const membershipAuthority = (state: CommunityState): MembershipAuthority => {
      const address = baseKeys.guestbook.pk;
      const book = { address, source: readEnvelopeSource("guestbook", 0, address, 0) };
      return {
        owner,
        nowMs: 1_000_000,
        currentGuestbook: book,
        acceptedGuestbooks: [book],
        isBanned: (member) => state.banlist.has(member),
        authorizesKick: () => false,
        activityEligible: () => true,
      };
    };
    const membership = new MembershipProjections(membershipAuthority(authority.current.state));
    const edition = async (n: number, vsk: number, eid: string, content: string): Promise<Envelope> => {
      const draft = await EditionFactory.create({
        vsk,
        eid,
        version: 1,
        content,
        signer: owner,
        communityId: material.community_id,
      });
      const unsigned = { ...draft, pubkey: owner, created_at: 1000 };
      const rumor = { ...unsigned, id: getEventHash(unsigned) };
      const value = fixture("control", n, {
        author: owner,
        source: acceptedControlSources(material)[0],
        ms: 1_000_000,
      });
      return {
        ...value,
        rumor,
        rumorId: rumor.id,
        sealKind: 20014,
        plane: { type: "control", epoch: 0 },
        seal: { ...rumor, kind: 20014, sig: "00".repeat(64) },
        wrapAddress: baseKeys.control.pk,
        wrap: { ...value.wrap, pubkey: baseKeys.control.pk },
      };
    };
    try {
      authority.start({
        committed$: new BehaviorSubject({ material, baseKeys, revision: 0 }),
        envelopes: store,
        evidenceBudget: { maxRows: 8, maxBytes: 64_000 },
        membership,
        membershipAuthority,
        settledVerification: () => undefined,
        operational$: new BehaviorSubject(true),
        now: () => 1_000_000,
      });
      await firstValueFrom(authority.hydration$.pipe(filter(Boolean)));
      const first = await edition(1, VSK.METADATA, material.community_id, '{"name":"Original"}');
      await partition.add(first);
      await firstValueFrom(authority.state$.pipe(filter((state) => state.metadata?.name === "Original")));
      const publicHead = authority.current.state.heads!.get(material.community_id)!;
      const serialized = structuredClone(publicHead.rumor);
      publicHead.rumor.content = '{"name":"Poisoned"}';
      // JSON equality alone could conceal this mutation; the store's private originals must be the source.
      Object.assign(publicHead.rumor, { toJSON: () => serialized });
      const everyone = await edition(
        2,
        VSK.ROLE_V2,
        everyoneLocator(new Uint8Array(32).fill(0x11)),
        '{"permissions":"0","legacy":[]}',
      );
      await partition.add(everyone);
      await firstValueFrom(authority.state$.pipe(filter((state) => Boolean(state.everyone))));
      expect(authority.current.state.metadata?.name).toBe("Original");
      expect(authority.current.state.heads!.get(material.community_id)!.rumor.content).toBe(first.rumor.content);
      expect((await partition.envelopesOf(first.rumorId, { limit: 1 })).rows[0].rumor.content).toBe(
        first.rumor.content,
      );
    } finally {
      authority.dispose();
      membership.dispose();
      store.dispose();
      await store.drain();
      await database.close();
    }
  });
});
