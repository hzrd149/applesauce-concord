import { expect } from "@std/expect";
import { describe, it } from "@std/testing/bdd";
import { schnorr } from "@noble/curves/secp256k1.js";
import { hkdf } from "@noble/hashes/hkdf.js";
import { sha256 } from "@noble/hashes/sha2.js";
import { bytesToHex, concatBytes, hexToBytes, utf8ToBytes } from "@noble/hashes/utils.js";
import { EventMemory, EventStore } from "applesauce-core";
import { getEventHash, type NostrEvent } from "applesauce-core/helpers/event";
import { type Filter, matchFilter } from "applesauce-core/helpers/filter";
import type { RelayPool, RelayStatus } from "applesauce-relay";
import { PrivateKeySigner } from "applesauce-signers";
import {
  BehaviorSubject,
  concat,
  defer,
  EMPTY,
  filter,
  firstValueFrom,
  from,
  of,
  Subject,
  switchMap,
  take,
  timeout,
} from "rxjs";
import { settle, waitFor } from "../src/client/__tests__/settle.ts";
import { ConcordCommunity } from "../src/client/community.ts";
import { createMemoryEnvelopeDatabaseFactory } from "../src/client/storage/envelopes/memory/database.ts";
import { memoryStorage } from "../src/client/storage/key-value/memory.ts";
import { decodeReceivedWrap } from "../src/client/sync/receive.ts";
import { JoinLeaveFactory, KickFactory } from "../src/factories/guestbook.ts";
import { channelAccessGroupKey, channelGroupKey, communityId, controlSignerGroupKey } from "../src/helpers/crypto.ts";
import { deriveConcordKeys, wrapForTarget } from "../src/helpers/keys.ts";
import type { DecodedEvent, JoinMaterial, RumorTemplate } from "../src/types.ts";

const RELAY = "wss://roles-v2-integration.invalid/";
const key = (byte: number) => new Uint8Array(32).fill(byte);
const hex = (byte: number) => bytesToHex(key(byte));
const VIEW = 1n << 13n;
const SEND = 1n << 14n;
const METADATA = 1n << 2n;

function fakeNetwork() {
  const db = new EventMemory();
  const live = new Subject<NostrEvent>();
  const accepts = new Set<(event: NostrEvent) => boolean>();
  const requested: Filter[] = [];
  const published: NostrEvent[] = [];
  const gates = new Map<string, BehaviorSubject<boolean>>();
  const missing = new Set<string>();
  const status$ = new Subject<Record<string, RelayStatus>>();
  const request = (filters: Filter[]) =>
    defer(() => {
      requested.push(...filters);
      const empty = filters.some(({ ids }) => ids?.some((id) => missing.has(id)));
      const id = filters.flatMap((entry) => entry.ids ?? []).find((id) => gates.has(id));
      const gate = id === undefined ? undefined : gates.get(id);
      const read = () => empty ? EMPTY : from(db.getByFilters(filters));
      return gate ? gate.pipe(filter(Boolean), take(1), switchMap(read)) : read();
    });
  const relay = {
    url: RELAY,
    challenge: null,
    challenge$: new BehaviorSubject<string | null>(null),
    isAuthenticated: () => false,
    getSupported: async () => null,
    request,
    subscription: (filters: Filter | Filter[]) =>
      defer(() => {
        const clauses = [filters].flat();
        const interrupted = clauses.some(({ ids }) => ids?.some((id) => missing.has(id)));
        const result = request(clauses);
        return interrupted ? result : concat(result, of("EOSE" as const));
      }),
    sync: () => EMPTY,
  };
  const serve = (event: NostrEvent) => {
    if (db.hasEvent(event.id)) return;
    db.add(event);
    live.next(event);
  };
  const pool = {
    status$,
    relay: () => relay,
    request: (_relays: string[], filters: Filter[]) => request(filters),
    subscription: (_relays: string[], filters: Filter[]) =>
      live.pipe(filter((event) => filters.some((entry) => matchFilter(entry, event)))),
    publish: async (relays: string[], event: NostrEvent) => {
      published.push(event);
      const ok = [...accepts].every((allows) => allows(event));
      if (ok) serve(event);
      return relays.map((from) => ({ from, ok, ...(ok ? {} : { message: "synthetic relay refusal" }) }));
    },
  } as unknown as RelayPool;
  const hold = (id: string) => {
    const gate = new BehaviorSubject(false);
    gates.set(id, gate);
    return () => {
      gates.delete(id);
      gate.next(true);
      gate.complete();
    };
  };
  const reconnect = () => {
    status$.next({});
    status$.next({
      [RELAY]: {
        url: RELAY,
        connected: true,
        ready: true,
        authenticated: false,
        authenticatedAs: null,
        authenticatedPubkeys: [],
        authentications: {},
        challenge: null,
      },
    });
  };
  return { db, pool, serve, accepts, requested, published, hold, missing, reconnect };
}

// CORD-04 §1 and CORD-02 Appendix A: build genesis and check the transition using
// signed wire inputs and independent calculations, not the writer under test.
function unmarkedEdition(vsk: number, eid: string, body: object): RumorTemplate {
  return { kind: 3308, tags: [["vsk", String(vsk)], ["eid", eid], ["ev", "1"]], content: JSON.stringify(body) };
}

function u64(n: number) {
  const value = new Uint8Array(8);
  new DataView(value.buffer).setBigUint64(0, BigInt(n));
  return value;
}

function lp(value: string) {
  const data = utf8ToBytes(value);
  return concatBytes(u64(data.length), data);
}

function firstEditionHash(eid: string, content: string) {
  return bytesToHex(
    sha256(concatBytes(lp("vector-community/v1/edition"), hexToBytes(eid), u64(1), new Uint8Array(33), lp(content))),
  );
}

function locator(cid: string, label: string, id = new Uint8Array(32)) {
  const info = concatBytes(utf8ToBytes(label), Uint8Array.of(0), id);
  return bytesToHex(hkdf(sha256, hexToBytes(cid), new Uint8Array(), info, 32));
}

function readControl(db: EventMemory, material: JoinMaterial): DecodedEvent[] {
  const keys = deriveConcordKeys(material, []);
  const plane = keys.planes.get(keys.control.pk)!;
  return db.getByFilters([{ authors: [keys.control.pk] }]).flatMap((wrap) => decodeReceivedWrap(wrap, plane) ?? []);
}

interface Mint {
  readonly epoch: number;
  readonly writer: string;
  readonly certifier: string;
  readonly root: number;
  readonly at: number;
}

function minted(db: EventMemory, material: JoinMaterial, channelId: string) {
  const drafts = readControl(db, material).filter(({ rumor }) =>
    rumor.tags.some(([tag, vsk]) => tag === "vsk" && vsk === "18")
  ).map((event) => {
    const doc = JSON.parse(event.rumor.content) as { channel: string; ledger: Mint[] };
    return { event, doc };
  }).filter(({ doc }) => doc.channel === channelId);
  return drafts.flatMap(({ event, doc }) =>
    doc.ledger.filter((entry) => !!entry.writer).map((entry) => ({ event, entry }))
  );
}

async function restrictGeneral(owner: ConcordCommunity, general: string, poster: string) {
  await owner.admin.activateRolesV2();
  await firstValueFrom(owner.authoritative$.pipe(filter(Boolean), timeout(4_000)));
  await owner.admin.setChannelOverwrite(general, { kind: "member", id: poster }, SEND, 0n);
  await firstValueFrom(owner.authoritative$.pipe(filter(Boolean), timeout(4_000)));
  const defaults = owner.state$.value.everyone?.permissions;
  if (defaults === undefined) throw new Error("Roles v2 was not activated");
  await owner.admin.setEveryonePermissions(BigInt(defaults) & ~SEND);
}

async function shows(community: ConcordCommunity, channelId: string, text: string) {
  const channel = community.getChannel(channelId);
  if (!channel) return false;
  return (await firstValueFrom(channel.messageWindow$().pipe(filter((window) => !window.provisional))))
    .rows.some(({ content }) => content === text);
}

function memberMaterial(material: JoinMaterial): JoinMaterial {
  const { control_root: _control, held_roots: _history, prev_root: _previous, ...rest } = material;
  return { ...rest, channels: [] };
}

function device() {
  return {
    storage: memoryStorage(),
    envelopes: createMemoryEnvelopeDatabaseFactory(),
    save: undefined as JoinMaterial | undefined,
  };
}

async function fixture() {
  const net = fakeNetwork();
  const owner = new PrivateKeySigner(key(1));
  const member = new PrivateKeySigner(key(2));
  const observer = new PrivateKeySigner(key(3));
  const ownerPk = await owner.getPublicKey();
  const memberPk = await member.getPublicKey();
  const observerPk = await observer.getPublicKey();
  const cid = bytesToHex(communityId(ownerPk, key(4)));
  const general = hex(5);
  const initial: JoinMaterial = {
    community_id: cid,
    owner: ownerPk,
    owner_salt: hex(4),
    community_root: hex(6),
    control_root: hex(7),
    control_pk: controlSignerGroupKey(key(7), hexToBytes(cid), 0).pk,
    root_epoch: 0,
    channels: [],
    held_roots: [],
    name: "Initial",
    relays: [RELAY],
  };
  const initialKeys = deriveConcordKeys(initial, []);
  const icon = { url: "https://roles-v2-integration.invalid/icon", key: hex(8), nonce: "09".repeat(16), hash: hex(10) };
  const initialMetadata = unmarkedEdition(0, cid, { name: initial.name, relays: [RELAY], icon, extraField: "keep" });
  for (const draft of [initialMetadata, unmarkedEdition(2, general, { name: "general", private: false })]) {
    net.serve((await wrapForTarget(initialKeys, { plane: "control" }, owner, draft)).wrap);
  }
  for (const signer of [owner, member, observer]) {
    net.serve(
      (await wrapForTarget(initialKeys, { plane: "guestbook" }, signer, await JoinLeaveFactory.create("join"))).wrap,
    );
  }
  const closers: (() => Promise<void>)[] = [];
  const open = async (signer: PrivateKeySigner, material: JoinMaterial, disk = device()) => {
    const store = new EventStore();
    const community = new ConcordCommunity({
      signer,
      pubkey: await signer.getPublicKey(),
      material: structuredClone(material),
      pool: net.pool,
      eventStore: store,
      storage: disk.storage,
      envelopeDatabaseFactory: disk.envelopes,
      onMaterialChange: (next) => {
        disk.save = structuredClone(next);
      },
    });
    let closed = false;
    const close = async () => {
      if (closed) return;
      closed = true;
      community.dispose();
      try {
        await community.drain();
      } finally {
        store.dispose();
      }
    };
    closers.push(close);
    await community.start();
    await firstValueFrom(community.authoritative$.pipe(filter(Boolean), timeout(4_000)));
    return { community, close, disk };
  };
  const close = async () => {
    try {
      await Promise.all(closers.map((close) => close()));
    } finally {
      await settle();
    }
  };
  return {
    net,
    owner,
    member,
    observer,
    ownerPk,
    memberPk,
    observerPk,
    initial,
    initialKeys,
    initialMetadata,
    cid,
    general,
    icon,
    open,
    close,
  };
}

describe("Roles v2 community workflows", () => {
  it("keeps the channel ID and changes the write plane when a public channel goes private", async () => {
    const f = await fixture();
    try {
      const { community: owner } = await f.open(f.owner, f.initial);
      const { community: outsider } = await f.open(f.observer, memberMaterial(f.initial));
      await owner.admin.activateRolesV2();
      await owner.getChannel(f.general)!.sendMessage({ text: "Public before conversion" });
      const publicAddress = channelGroupKey(hexToBytes(f.initial.community_root), hexToBytes(f.general), 0).pk;
      await owner.admin.setChannelPrivacy(f.general, true);
      await waitFor(() =>
        outsider.state$.value.channels.some(({ channel_id, private: isPrivate }) =>
          channel_id === f.general && isPrivate
        )
      );
      expect(await firstValueFrom(outsider.getChannel(f.general)!.accessible$)).toBe(false);
      const held = owner.material.channels.find(({ id }) => id === f.general)!;
      expect(held.epoch).toBe(1);
      expect(await shows(owner, f.general, "Public before conversion")).toBe(true);
      const from = f.net.published.length;
      await owner.getChannel(f.general)!.sendMessage({ text: "Private after conversion" });
      const addresses = f.net.published.slice(from).map(({ pubkey }) => pubkey);
      expect(addresses).not.toContain(publicAddress);
      expect(addresses).toContain(channelGroupKey(hexToBytes(held.key), hexToBytes(f.general), held.epoch).pk);
    } finally {
      await f.close();
    }
  });

  it("edits unmarked Community metadata through the public API and publishes a bound continuation", async () => {
    const f = await fixture();
    try {
      const { community: owner } = await f.open(f.owner, f.initial);
      const { community: reader } = await f.open(f.observer, memberMaterial(f.initial));
      expect((await firstValueFrom(reader.metadata$))?.name).toBe("Initial");
      await owner.admin.activateRolesV2();
      await owner.admin.editMetadata({ name: "Renamed with Roles v2" });
      await waitFor(() => reader.state$.value.metadata?.name === "Renamed with Roles v2");
      expect(await firstValueFrom(reader.metadata$)).toEqual({
        name: "Renamed with Roles v2",
        relays: [RELAY],
        icon: f.icon,
        extraField: "keep",
      });
      const written = readControl(f.net.db, f.initial).find(({ rumor }) =>
        rumor.kind === 3308 && JSON.parse(rumor.content).name === "Renamed with Roles v2"
      );
      expect(written?.author).toBe(f.ownerPk);
      expect(written?.rumor.tags).toEqual([
        ["vsk", "0"],
        ["eid", f.cid],
        ["ev", "2"],
        ["ep", firstEditionHash(f.cid, f.initialMetadata.content)],
        ["eh", "2"],
        ["eb", locator(f.cid, "concord/edition-binding")],
      ]);
    } finally {
      await f.close();
    }
  });

  it("carries the selected Channel sync predecessor and exact Tenure across a root refounding", async () => {
    const f = await fixture();
    try {
      const { community: owner } = await f.open(f.owner, f.initial);
      await owner.admin.activateRolesV2();
      const categoryA = await owner.admin.createCategory("First scope", "A");
      const categoryB = await owner.admin.createCategory("Current scope", "B");
      await owner.admin.setChannelOverwrite(categoryB, { kind: "member", id: f.memberPk }, 0n, VIEW);
      await owner.admin.setChannelSync(f.general, categoryA);
      await owner.admin.setChannelSync(f.general, categoryB);
      const editor = await owner.admin.createRole("Metadata editor", "V", METADATA);
      await owner.admin.grantRoles(f.memberPk, [editor]);
      const { community: staff } = await f.open(f.member, memberMaterial(f.initial));
      await waitFor(() => !!staff.material.control_root);
      await staff.admin.editMetadata({ name: "Staff name survives demotion" });
      await waitFor(() => owner.state$.value.metadata?.name === "Staff name survives demotion");
      await owner.admin.grantRoles(f.memberPk, []);
      await waitFor(() => owner.state$.value.grants.get(f.memberPk)?.length === 0);
      expect(owner.channelPermissions(f.general, f.memberPk)! & VIEW).toBe(0n);
      expect(owner.channelPermissions(f.general, f.observerPk)! & VIEW).toBe(VIEW);

      const kind = (event: DecodedEvent) => event.rumor.tags.find(([tag]) => tag === "vsk")?.[1];
      const relevant = (events: DecodedEvent[]) =>
        events.filter((event) =>
          kind(event) === "17" || kind(event) === "16" ||
          (kind(event) === "0" && event.author === f.memberPk)
        );
      const old = relevant(readControl(f.net.db, f.initial));
      expect(old.map(kind).sort()).toEqual(["0", "16", "17", "17"]);
      await owner.admin.refound({ keep: [f.ownerPk, f.memberPk, f.observerPk] });
      expect(owner.material.root_epoch).toBe(1);
      const compacted = relevant(readControl(f.net.db, owner.material));
      expect(compacted.map(({ seal }) => seal?.id).sort()).toEqual(old.map(({ seal }) => seal?.id).sort());

      const { community: reader } = await f.open(f.observer, memberMaterial(owner.material));
      expect(reader.material.held_roots?.length ?? 0).toBe(0);
      expect((await firstValueFrom(reader.metadata$))?.name).toBe("Staff name survives demotion");
      expect(reader.channelPermissions(f.general, f.memberPk)! & VIEW).toBe(0n);
      expect(reader.channelPermissions(f.general, f.observerPk)! & VIEW).toBe(VIEW);
    } finally {
      await f.close();
    }
  });

  it("delivers the current private key after a verified ACL grant and rotates it on revocation", async () => {
    const f = await fixture();
    try {
      const { community: owner } = await f.open(f.owner, f.initial);
      const memberDevice = device();
      const { community: member, close } = await f.open(f.member, memberMaterial(f.initial), memberDevice);
      const { community: outsider } = await f.open(f.observer, memberMaterial(f.initial));
      await owner.admin.activateRolesV2();
      const channelId = await owner.admin.createChannel("Hidden project", { private: true });
      await waitFor(() => !!member.getChannel(channelId) && !!outsider.getChannel(channelId));
      const locked = member.getChannel(channelId)!;
      expect(await firstValueFrom(locked.accessible$)).toBe(false);
      expect((await firstValueFrom(locked.metadata$))?.name).not.toBe("Hidden project");
      expect(member.channelPermissions(channelId)! & VIEW).toBe(0n);

      await owner.admin.setChannelOverwrite(channelId, { kind: "member", id: f.memberPk }, VIEW, 0n);
      expect(owner.channelPermissions(channelId, f.memberPk)! & VIEW).toBe(VIEW);
      const access = channelAccessGroupKey(hexToBytes(f.initial.community_root), hexToBytes(channelId), 0);
      const [delivery] = f.net.db.getByFilters([{ authors: [access.pk] }]);
      expect(delivery).toBeDefined();
      expect(decodeReceivedWrap(delivery!, { type: "channel-access", convKey: access.convKey, channelId, epoch: 0 }))
        .toMatchObject({ author: f.ownerPk });
      await waitFor(() => ((member.channelPermissions(channelId) ?? 0n) & VIEW) === VIEW);
      await waitFor(() => member.material.channels.some(({ id }) => id === channelId));
      const held = member.material.channels.find(({ id }) => id === channelId)!;
      expect(memberDevice.save?.channels).toContainEqual(held);
      expect(await firstValueFrom(locked.accessible$)).toBe(true);
      expect((await firstValueFrom(locked.metadata$))?.name).toBe("Hidden project");
      expect(member.channelPermissions(channelId)! & (VIEW | SEND)).toBe(VIEW | SEND);
      expect(await firstValueFrom(outsider.getChannel(channelId)!.accessible$)).toBe(false);
      expect(outsider.material.channels).toEqual([]);

      await member.getChannel(channelId)!.sendMessage({ text: "Before access is revoked" });
      const sawBefore = async () => await shows(owner, channelId, "Before access is revoked");
      await waitFor(sawBefore);

      await owner.admin.setChannelOverwrite(channelId, { kind: "member", id: f.memberPk }, 0n, VIEW);
      await waitFor(() => owner.material.channels.find(({ id }) => id === channelId)?.epoch === held.epoch + 1);
      await waitFor(async () => !await firstValueFrom(locked.accessible$));
      expect(member.channelPermissions(channelId)! & VIEW).toBe(0n);
      await expect(member.getChannel(channelId)!.sendMessage({ text: "Cannot send after revocation" })).rejects
        .toThrow();
      const current = owner.material.channels.find(({ id }) => id === channelId)!;
      const readAddress = channelGroupKey(hexToBytes(current.key), hexToBytes(channelId), current.epoch).pk;
      const oldAddress = channelGroupKey(hexToBytes(held.key), hexToBytes(channelId), held.epoch).pk;
      const before = f.net.published.length;
      await owner.getChannel(channelId)!.sendMessage({ text: "Only the rotated key reads this" });
      expect(f.net.published.slice(before).map(({ pubkey }) => pubkey)).toContain(readAddress);
      expect(f.net.published.slice(before).map(({ pubkey }) => pubkey)).not.toContain(oldAddress);

      const saved = memberDevice.save!;
      await close();
      const { community: restarted } = await f.open(f.member, saved, memberDevice);
      expect(await firstValueFrom(restarted.getChannel(channelId)!.accessible$)).toBe(false);
      expect(restarted.material.channels).toEqual([]);
    } finally {
      await f.close();
    }
  });

  it("resumes a refused restricted writer rollover on the same root without replacing its certified mint", async () => {
    const f = await fixture();
    const disk = device();
    try {
      const { community: owner, close } = await f.open(f.owner, f.initial, disk);
      await restrictGeneral(owner, f.general, f.memberPk);
      const first = minted(f.net.db, f.initial, f.general).find(({ entry }) => entry.root === 0)!;
      expect(first?.entry).toMatchObject({ epoch: 1, root: 0 });
      const refused = (wire: NostrEvent) => {
        const current = owner.material;
        if (current.root_epoch !== 1) return true;
        return wire.pubkey !==
          channelAccessGroupKey(hexToBytes(current.community_root), hexToBytes(f.general), 1).pk;
      };
      f.net.accepts.add(refused);
      await expect(owner.admin.refound({ keep: [f.ownerPk, f.memberPk, f.observerPk] })).rejects.toThrow(
        /delivery|publish/i,
      );
      expect(disk.save?.root_epoch).toBe(1);
      const next = disk.save!;
      const nextMint = minted(f.net.db, next, f.general).find(({ entry }) => entry.root === 1);
      expect(nextMint?.entry).toMatchObject({ epoch: 2, root: 1 });
      expect(nextMint?.entry.writer).not.toBe(first.entry.writer);
      expect(nextMint?.entry.certifier).not.toBe(first.entry.certifier);
      const access = channelAccessGroupKey(hexToBytes(next.community_root), hexToBytes(f.general), 1).pk;
      const failed = f.net.published.filter(({ pubkey }) => pubkey === access);
      expect(failed.length).toBeGreaterThan(0);
      expect(failed.every(({ id }) => !f.net.db.hasEvent(id))).toBe(true);
      await close();
      f.net.accepts.delete(refused);

      const { community: resumed } = await f.open(f.owner, next, disk);
      await resumed.admin.refound({ keep: [] }); // Resume the durable operation, not a new root (CORD-06 §3).
      expect(resumed.material.root_epoch).toBe(1);
      const ledger = minted(f.net.db, resumed.material, f.general);
      expect(ledger.some(({ event }) => event.seal?.id === first.event.seal?.id)).toBe(true);
      expect(ledger.filter(({ entry }) => entry.root === 1).map(({ event }) => event.seal?.id)).toEqual([
        nextMint?.event.seal?.id,
      ]);
      expect(f.net.db.getByFilters([{ authors: [access] }]).length).toBeGreaterThan(0);

      const material = memberMaterial(resumed.material);
      const { community: poster } = await f.open(f.member, material);
      const { community: reader } = await f.open(f.observer, material);
      await expect(
        reader.getChannel(f.general)!.sendMessage({ text: "No new writer capability for a read-only member" }),
      ).rejects
        .toThrow();
      const before = f.net.published.length;
      await poster.getChannel(f.general)!.sendMessage({ text: "Certified after restart" });
      const entry = nextMint!.entry;
      const post = f.net.published.slice(before).find(({ pubkey }) => pubkey === entry.writer);
      expect(post).toBeDefined();
      const read = channelGroupKey(hexToBytes(material.community_root), hexToBytes(f.general), material.root_epoch);
      const decoded = decodeReceivedWrap(post!, { type: "channel", convKey: read.convKey });
      expect(decoded?.author).toBe(f.memberPk);
      expect(decoded?.rumor.tags).toContainEqual(["wepoch", String(entry.epoch)]);
      const cert = decoded?.rumor.tags.find(([tag]) => tag === "wcert")?.[1];
      expect(cert).toMatch(/^[0-9a-f]{128}$/);
      const digest = sha256(concatBytes(
        utf8ToBytes("concord/writer-cert"),
        hexToBytes(f.cid),
        hexToBytes(f.general),
        u64(entry.epoch),
        hexToBytes(f.memberPk),
      ));
      expect(schnorr.verify(
        hexToBytes(cert!),
        hexToBytes(getEventHash({
          pubkey: entry.certifier,
          created_at: 0,
          kind: 3320,
          tags: [["digest", bytesToHex(digest)]],
          content: "",
        })),
        hexToBytes(entry.certifier),
      )).toBe(true);
      await waitFor(() => shows(reader, f.general, "Certified after restart"));
    } finally {
      await f.close();
    }
  });

  it("reopens the actual writer wrap for a late Kick even though the later Join keeps the member displayed", async () => {
    const f = await fixture();
    try {
      const { community: owner } = await f.open(f.owner, f.initial);
      await restrictGeneral(owner, f.general, f.memberPk);
      const writer = minted(f.net.db, f.initial, f.general).find(({ entry }) => entry.root === 0)!;
      expect(writer?.entry.epoch).toBe(1);
      const { community: poster } = await f.open(f.member, memberMaterial(f.initial));
      const { community: reader, disk } = await f.open(f.observer, memberMaterial(f.initial));

      // Author an earlier Kick, but deliver it after the post and a subsequent Join already stand.
      const kick = await wrapForTarget(
        f.initialKeys,
        { plane: "guestbook" },
        f.owner,
        await KickFactory.create(f.memberPk, undefined, Date.now()),
      );
      const before = f.net.published.length;
      await poster.getChannel(f.general)!.sendMessage({ text: "Writer post after the departure time" });
      const post = f.net.published.slice(before).find(({ pubkey }) => pubkey === writer.entry.writer);
      expect(post).toBeDefined();
      await waitFor(() => shows(reader, f.general, "Writer post after the departure time"));
      const join = await wrapForTarget(
        f.initialKeys,
        { plane: "guestbook" },
        f.member,
        await JoinLeaveFactory.create("join"),
      );
      f.net.serve(join.wrap);
      const storage = disk.envelopes(f.observerPk, f.cid);
      try {
        await waitFor(async () => (await storage.has([join.wrap.id], { partition: "guestbook@0" })).has(join.wrap.id));
      } finally {
        await storage.close();
      }
      await settle();
      f.net.requested.length = 0;
      const release = f.net.hold(post!.id);
      try {
        f.net.serve(kick.wrap);
        await waitFor(() => f.net.requested.some(({ ids }) => ids?.includes(post!.id)));
        expect(reader.state$.value.members.has(f.memberPk)).toBe(true);
        expect(await shows(reader, f.general, "Writer post after the departure time")).toBe(true);
      } finally {
        release();
      }
      await waitFor(async () => !await shows(reader, f.general, "Writer post after the departure time"));
    } finally {
      await f.close();
    }
  });

  it("retries an owed exact take-back when a relay recovers without sending the old post", async () => {
    const f = await fixture();
    try {
      const { community: owner } = await f.open(f.owner, f.initial);
      await restrictGeneral(owner, f.general, f.memberPk);
      const writer = minted(f.net.db, f.initial, f.general).find(({ entry }) => entry.root === 0)!;
      const { community: poster } = await f.open(f.member, memberMaterial(f.initial));
      const { community: reader } = await f.open(f.observer, memberMaterial(f.initial));
      const leave = await wrapForTarget(
        f.initialKeys,
        { plane: "guestbook" },
        f.member,
        await JoinLeaveFactory.create("leave", { ms: Date.now() }),
      );
      const before = f.net.published.length;
      await poster.getChannel(f.general)!.sendMessage({ text: "Remains visible until exact proof" });
      const post = f.net.published.slice(before).find(({ pubkey }) => pubkey === writer.entry.writer)!;
      await waitFor(() => shows(reader, f.general, "Remains visible until exact proof"));
      f.net.requested.length = 0;
      f.net.missing.add(post.id);
      const finishMissingRequest = f.net.hold(post.id);
      try {
        f.net.serve(leave.wrap);
        await waitFor(() => f.net.requested.some(({ ids }) => ids?.includes(post.id)));
        expect(await shows(reader, f.general, "Remains visible until exact proof")).toBe(true);
        f.net.missing.delete(post.id);
        // Recovery happens while the first exact request still owes its empty response.
        f.net.reconnect();
      } finally {
        finishMissingRequest();
      }
      await waitFor(async () => !await shows(reader, f.general, "Remains visible until exact proof"));
    } finally {
      await f.close();
    }
  });
});
