// Shared Banlist fixtures for the plans that build the batch ban writer and the Banlist re-heal (05-03..05-06): owner
// and staff engines over a fake relay pool, sibling Banlist injection, published edition readers and a duty clock swap.
// Not a test module: it registers no tests.

import { bytesToHex, hexToBytes } from "@noble/hashes/utils.js";
import { EventStore } from "applesauce-core";
import { getEventHash, type NostrEvent, type Rumor } from "applesauce-core/helpers/event";
import { generateSecretKey } from "applesauce-core/helpers/keys";
import { type ISigner, PrivateKeySigner } from "applesauce-signers";
import { combineLatest, filter, firstValueFrom, map } from "rxjs";

import { EditionFactory } from "@/factories/control.ts";
import { JoinLeaveFactory } from "@/factories/guestbook.ts";
import { banlistLocator, grantLocator } from "@/helpers/crypto.ts";
import { computeEditionHash } from "@/helpers/editions.ts";
import { decodeWrap } from "@/helpers/gift-wrap.ts";
import { type ConcordKeys, deriveConcordKeys, wrapForTarget } from "@/helpers/keys.ts";
import { createLegacyCommunity } from "@/helpers/__tests__/test-utils.ts";
import { sealRumor, toRumor, wrapSeal } from "@/operations/gift-wrap.ts";
import { type DecodedEvent, type JoinMaterial, type VerifiedControlHead, VSK } from "@/types.ts";
import { ConcordCommunity, type ConcordCommunityOptions } from "@/client/community.ts";
import type { BanlistReHealStatus } from "@/client/administration/banlist-reheal.ts";
import { DutyScope } from "@/client/runtime/lifecycle.ts";
import { decodeReceivedWrap } from "@/client/sync/receive.ts";
import type { StoredEnvelope } from "@/client/storage/envelopes/database.ts";
import { memoryStorage } from "@/client/storage/key-value/memory.ts";
import { type FakeRelayPool, fakeRelayPool, ManualClock } from "@/client/__tests__/test-utils.ts";
import { liveFixture, signedPlaneFixture, testEnvelopes } from "../../../../e2e/fixtures/envelopes.ts";
import { PendingRefoundingStore } from "@/client/administration/pending-refounding-store.ts";
import { CommunityBanlist } from "@/client/administration/banlist-wiring.ts";
import { RefoundingActivity } from "@/client/administration/refounding-activity.ts";
import { type ValueStream, valueStream } from "@/client/runtime/value-stream.ts";
import { deriveBaseKeys, deriveChannelPlanes } from "@/helpers/keys.ts";

import { settle } from "@/client/__tests__/settle.ts";
export { settle };

/** Public-state snapshot for diagnosing fixture startup boundaries without introducing an async wait. */
export function fixtureReadinessSnapshot(community: ConcordCommunity): string {
  let authoritative: boolean | undefined;
  community.authoritative$.subscribe((value) => authoritative = value).unsubscribe();
  return JSON.stringify({
    phase: community.phase$.value,
    authoritative,
    heads: community.state$.value.controlVerification?.heads.size,
    pending: community.state$.value.controlVerification?.pending.map(({ reason }) => reason),
    members: community.state$.value.members.size,
    coverage: [...community.syncCoverage$.value.values()].map((entry) => ({
      state: entry.state,
      retained: entry.retained,
    })),
    heldRoots: community.material.held_roots?.length ?? 0,
  });
}

/** These finite, healthy fixtures promise settled seeded state, unlike public start()'s usable-read boundary. */
async function settledFixtureReads(community: ConcordCommunity): Promise<void> {
  await firstValueFrom(
    combineLatest([community.authoritative$, community.syncCoverage$]).pipe(
      filter(([authoritative, coverage]) =>
        authoritative && coverage.get(deriveBaseKeys(community.material).guestbook.pk)?.state === "complete"
      ),
    ),
  );
}

/** An owner's community on a fake pool, started with its genesis published and settled. */
export interface OwnerEngine {
  /** The owner's engine. */
  community: ConcordCommunity;
  /** The fake relay pool the engine publishes through. */
  net: FakeRelayPool;
  /** The event store behind the engine. */
  store: EventStore;
  /** The owner's signer. */
  signer: PrivateKeySigner;
  /** The owner's hex pubkey. */
  pubkey: string;
  /** The id of the genesis general channel. */
  generalId: string;
  /** A reader/writer for the same injected durable Refounding slot, independent of the facade. */
  pending: PendingRefoundingStore;
}

const incoming = new WeakMap<ConcordCommunity, (event: NostrEvent) => void>();
const initialRelayHistory = new WeakMap<FakeRelayPool, NostrEvent[]>();
const envelopes = new WeakMap<ConcordCommunity, ReturnType<typeof testEnvelopes>>();
const serviceFixtures = new WeakMap<ConcordCommunity, {
  net: FakeRelayPool;
  signer: ISigner;
  received: NostrEvent[];
  manual?: { clock: ManualClock; duties: DutyScope; service: CommunityBanlist; refoundingActivity: RefoundingActivity };
}>();

function registerFixture(
  community: ConcordCommunity,
  net: FakeRelayPool,
  deliver: (wrap: NostrEvent) => void,
  signer: ISigner,
): void {
  const fixture = { net, signer, received: [] as NostrEvent[] };
  serviceFixtures.set(community, fixture);
  incoming.set(community, (wrap) => {
    fixture.received.push(wrap);
    deliver(wrap);
  });
}

/** Deliver a signed envelope as an incoming relay event to a fixture engine. */
export function deliverFixture(community: ConcordCommunity, wrap: NostrEvent): void {
  const deliver = incoming.get(community);
  if (!deliver) throw new Error("missing fixture relay ingress");
  deliver(structuredClone(wrap));
}

function fixtureRelay(events: NostrEvent[]) {
  const net = fakeRelayPool({ events });
  initialRelayHistory.set(net, events);
  return { net, deliver: liveFixture(net.pool) };
}

function relayHistory(net: FakeRelayPool): NostrEvent[] {
  return [...(initialRelayHistory.get(net) ?? []), ...net.published];
}

/** Seed genuine self-signed Guestbook Joins, oldest first, with deterministic envelope ordering. */
export async function joinedHistory(material: JoinMaterial, members: ISigner[]): Promise<NostrEvent[]> {
  const template = await JoinLeaveFactory.create("join");
  const second = Math.floor(Date.now() / 1_000) - members.length;
  const key = deriveConcordKeys(material, []).guestbook;
  const wraps: NostrEvent[] = [];
  for (const [i, signer] of members.entries()) {
    const rumor = await toRumor(signer)({
      ...template,
      created_at: second + i,
      tags: [...template.tags.filter(([tag]) => tag !== "ms"), ["ms", String(i)]],
    });
    const seal = await sealRumor(key.convKey, signer)(rumor);
    wraps.push(await wrapSeal(key.sk, key.convKey, { created_at: second + i })(seal));
  }
  return wraps;
}

/**
 * An owner's started community over a fresh fake pool, with its genesis published (as the pin fixtures do). `wrapSigner`
 * hands the engine a signer built around the owner's key (for parking signer calls); `OwnerEngine.signer` stays the
 * plain key signer. `additionalHistory` seeds other signed relay events before startup.
 * `beforeStart` lets startup-contract tests gate the fake transport without changing public startup behavior.
 */
export async function ownerEngine(
  options: Partial<ConcordCommunityOptions> = {},
  wrapSigner?: (signer: PrivateKeySigner) => ISigner,
  additionalHistory?: (material: JoinMaterial) => Promise<NostrEvent[]>,
  beforeStart?: (community: ConcordCommunity, net: FakeRelayPool, history: readonly NostrEvent[]) => void,
): Promise<OwnerEngine> {
  const signer = new PrivateKeySigner(generateSecretKey());
  const pubkey = await signer.getPublicKey();
  const genesis = await createLegacyCommunity({ ownerPubkey: pubkey, name: "Test", relays: ["wss://fake"] });
  const material = options.material ?? genesis.material;
  const storage = options.storage ?? memoryStorage();
  const events = await Promise.all([
    ...genesis.controlRumors.map((rumor) => signedPlaneFixture(material, signer, { plane: "control" }, rumor)),
    ...genesis.guestbookRumors.map((rumor) => signedPlaneFixture(material, signer, { plane: "guestbook" }, rumor)),
  ]);
  const history = [
    ...events.map(({ wrap }) => wrap),
    ...await additionalHistory?.(material) ?? [],
  ];
  const { net, deliver } = fixtureRelay(history);
  const store = new EventStore();
  const db = testEnvelopes();
  const accountSigner = wrapSigner ? wrapSigner(signer) : signer;
  const community = new ConcordCommunity({
    storage,
    material,
    signer: accountSigner,
    pubkey,
    pool: net.pool,
    eventStore: store,
    relays: ["wss://fake"],
    envelopeDatabaseFactory: db.factory,
    ...options,
  });
  registerFixture(community, net, deliver, accountSigner);
  envelopes.set(community, db);
  beforeStart?.(community, net, history);
  await community.start();
  await settledFixtureReads(community);
  const pending = new PendingRefoundingStore(storage, signer, pubkey, community.communityId);
  return { community, net, store, signer, pubkey, generalId: genesis.generalChannelId, pending };
}

/** A staff member the owner granted a Role to. */
export interface StaffMember {
  /** The staff member's signer. */
  signer: PrivateKeySigner;
  /** The staff member's hex pubkey. */
  pubkey: string;
  /** The Role the owner granted. */
  roleId: string;
}

/** A fresh member holding a new Role at `position` with `permissions`, created and granted by the engine's admin. */
export async function staffMember(
  community: ConcordCommunity,
  options: { position: number; permissions: bigint },
): Promise<StaffMember> {
  const signer = new PrivateKeySigner(generateSecretKey());
  const pubkey = await signer.getPublicKey();
  const roleId = await community.admin.createRole(
    `staff-${options.position}`,
    options.position,
    options.permissions,
  );
  await community.admin.grantRoles(pubkey, [roleId]);
  await settle();
  return { signer, pubkey, roleId };
}

/** A started engine for another member over the events the source network has published so far. */
export interface MemberEngine {
  /** The member's engine. */
  community: ConcordCommunity;
  /** The member's own fake pool; its `published` list holds only what this member publishes. */
  net: FakeRelayPool;
  /** The event store behind the engine. */
  store: EventStore;
}

/** A fresh engine for `member` over the owner's published events and material, started and settled. */
export async function memberEngine(
  owner: Pick<OwnerEngine, "community" | "net">,
  member: { signer: ISigner; pubkey: string },
  options: Partial<ConcordCommunityOptions> = {},
): Promise<MemberEngine> {
  const { net, deliver } = fixtureRelay(relayHistory(owner.net));
  const store = new EventStore();
  const db = testEnvelopes();
  const community = new ConcordCommunity({
    storage: memoryStorage(),
    material: owner.community.material,
    signer: member.signer,
    pubkey: member.pubkey,
    pool: net.pool,
    eventStore: store,
    relays: ["wss://fake"],
    envelopeDatabaseFactory: db.factory,
    ...options,
  });
  registerFixture(community, net, deliver, member.signer);
  envelopes.set(community, db);
  await community.start();
  // Staff actions need their seeded Roles/Grants, not just usable reads or an idle duty scope.
  await firstValueFrom(community.authoritative$.pipe(filter(Boolean)));
  await dutiesSettled(community);
  return { community, net, store };
}

/** A staff member's own started engine: the member's keys and Role together with its {@link MemberEngine}. */
export interface StaffEngine extends StaffMember, MemberEngine {}

/**
 * A fresh staff member (see {@link staffMember}) with its own engine over the owner's published events, for a healer
 * that can lose a same-version tie to a higher authority (the owner or a senior) where the owner itself never can.
 */
export async function staffEngine(
  owner: Pick<OwnerEngine, "community" | "net">,
  options: { position: number; permissions: bigint },
): Promise<StaffEngine> {
  const staff = await staffMember(owner.community, options);
  return { ...staff, ...await memberEngine(owner, staff) };
}

/** Wait for the engine's duty scope to go idle, then settle. */
export async function dutiesSettled(community: ConcordCommunity): Promise<void> {
  await settle();
  await serviceFixtures.get(community)?.manual?.duties.idle();
  await settle();
}

/** Dispose an engine, its store and any extra engines; waits for in-flight work to drain. */
export async function disposeAll(...engines: Array<{ community: ConcordCommunity; store: EventStore }>): Promise<void> {
  for (const engine of engines) {
    engine.community.dispose();
    engine.store.dispose();
  }
  await settle();
}

/** The control keys of an engine, through its private field. */
function keysOf(community: ConcordCommunity): ConcordKeys {
  return deriveConcordKeys(community.material, community.state$.value.channels);
}

/** The verified Banlist head the engine folded, or undefined. */
export function banlistHead(community: ConcordCommunity): VerifiedControlHead | undefined {
  const eid = banlistLocator(hexToBytes(community.communityId));
  return community.state$.value.controlVerification?.heads.get(eid);
}

/**
 * Deliver a Banlist edition authored by `author` straight into the engine's receive path, as a sibling admin's edition
 * arriving from a relay. A non-owner author cites their own verified Grant as `vac`. When `beat` names a rumor id the
 * edition is ground with a tag nonce until its rumor id is lower and it is the folded head (the equal-version
 * tiebreak, which only decides between equal authorities: it throws after three delivered lower ids that lost on
 * authority). When `lose` names a rumor id the edition is ground until its rumor id is higher, so it loses the tiebreak
 * against an equal-version edition of equal authority with that id and is delivered but not the folded head. Returns
 * the delivered rumor id, edition hash and the delivered wrap, which a restarted engine can be served.
 */
export async function injectBanlist(
  community: ConcordCommunity,
  author: { signer: ISigner; pubkey: string },
  options: { content: string; version: number; prevHash?: string; beat?: string; lose?: string },
): Promise<{ rumorId: string; hash: string; wrap: NostrEvent }> {
  const cid = hexToBytes(community.communityId);
  const eid = banlistLocator(cid);
  let vac: [string, string, string] | undefined;
  if (author.pubkey !== community.material.owner) {
    const grantEid = grantLocator(cid, author.pubkey);
    const grant = community.state$.value.controlVerification?.heads.get(grantEid);
    if (!grant) throw new Error("the injecting author has no verified Grant");
    vac = [grantEid, String(grant.version), grant.hash];
  }
  const template = await EditionFactory.create({
    vsk: VSK.BANLIST,
    eid,
    version: options.version,
    prevHash: options.prevHash,
    content: options.content,
    vac,
  });
  const hash = computeEditionHash({
    vsk: VSK.BANLIST,
    eid,
    version: options.version,
    prevHash: options.prevHash,
    content: options.content,
  });
  if (options.beat === undefined && options.lose === undefined) {
    const { wrap, rumorId } = await wrapForTarget(keysOf(community), { plane: "control" }, author.signer, template, {
      plaintext: true,
    });
    deliverFixture(community, wrap);
    await settle();
    return { rumorId, hash, wrap };
  }
  let delivered = 0;
  for (let nonce = 0; nonce < 20_000; nonce++) {
    const tagged = { ...template, tags: [...template.tags, ["nonce", String(nonce)]] };
    const { wrap, rumorId } = await wrapForTarget(keysOf(community), { plane: "control" }, author.signer, tagged, {
      plaintext: true,
    });
    if (options.beat === undefined ? rumorId <= options.lose! : rumorId >= options.beat) continue;
    deliverFixture(community, wrap);
    await settle();
    if (options.beat === undefined) return { rumorId, hash, wrap };
    if (banlistHead(community)?.edition.rumor.id === rumorId) return { rumorId, hash, wrap };
    // A lower id that still is not the head lost on authority (CORD-04 §1), which no nonce can change.
    if (++delivered >= 3) break;
  }
  throw new Error("could not make the injected Banlist edition the folded head");
}

/** One control edition an engine published, with the fields the tests compare. */
export interface PublishedEdition {
  /** The edition's vsk. */
  vsk: number;
  /** The entity coordinate. */
  eid: string;
  /** The edition's version. */
  version: number;
  /** The `ep` tag, when the edition cites a predecessor. */
  prevHash?: string;
  /** The edition content. */
  content: string;
  /** The decoded rumor. */
  rumor: Rumor;
}

/** Every control edition the engine published through `net`, in publish order. */
export function controlEditionLog(community: ConcordCommunity, net: FakeRelayPool): PublishedEdition[] {
  const planes = keysOf(community).planes;
  const log: PublishedEdition[] = [];
  for (const wrap of net.published) {
    const info = planes.get(wrap.pubkey);
    if (info?.type !== "control") continue;
    const rumor = decodeWrap(structuredClone(wrap), info.convKey)?.rumor;
    if (!rumor || rumor.kind !== 3308) continue;
    const tag = (name: string) => rumor.tags.find((t) => t[0] === name)?.[1];
    log.push({
      vsk: Number(tag("vsk")),
      eid: (tag("eid") ?? "").toLowerCase(),
      version: Number(tag("ev") ?? "1"),
      prevHash: tag("ep"),
      content: rumor.content,
      rumor,
    });
  }
  return log;
}

/** The Banlist editions the engine published so far, oldest first. */
export function banlistEditions(community: ConcordCommunity, net: FakeRelayPool): PublishedEdition[] {
  const eid = banlistLocator(hexToBytes(community.communityId));
  return controlEditionLog(community, net).filter((edition) => edition.vsk === VSK.BANLIST && edition.eid === eid);
}

/** The Grant editions the engine published for `member` so far, oldest first. */
export function grantEditions(community: ConcordCommunity, net: FakeRelayPool, member: string): PublishedEdition[] {
  const eid = grantLocator(hexToBytes(community.communityId), member);
  return controlEditionLog(community, net).filter((edition) => edition.vsk === VSK.GRANT && edition.eid === eid);
}

/** The retained Control history of the engine, as the Banlist writer reads it. */
export async function retainedControl(community: ConcordCommunity): Promise<StoredEnvelope[]> {
  const db = envelopes.get(community);
  if (!db) throw new Error("missing fixture envelope database");
  return await db.rows(community, "control");
}

/** Drive an explicitly constructed Banlist service with a manual clock, independently of the public facade. */
export function useDutyClock(
  community: ConcordCommunity,
): { clock: ManualClock; duties: DutyScope; service: CommunityBanlist } {
  const fixture = serviceFixtures.get(community);
  if (!fixture) throw new Error("missing Banlist service fixture");
  if (fixture.manual) return fixture.manual;
  const clock = new ManualClock({ now: Date.now() });
  const duties = new DutyScope({ clock });
  let closed = false;
  const retained = new Map<string, DecodedEvent>();
  const retainedControl = () => {
    const planes = keysOf(community).planes;
    for (const wrap of [...relayHistory(fixture.net), ...fixture.received]) {
      const plane = planes.get(wrap.pubkey);
      if (plane?.type !== "control" || retained.has(wrap.id)) continue;
      const decoded = decodeReceivedWrap(wrap, plane);
      if (decoded) retained.set(wrap.id, decoded);
    }
    return retained.values();
  };
  const view = () => {
    const material = community.material;
    const baseKeys = deriveBaseKeys(material);
    const state = community.state$.value;
    return { material, baseKeys, state, planes: deriveChannelPlanes(material, state.channels), revision: 0 };
  };
  const refoundingActivity = new RefoundingActivity();
  const service = new CommunityBanlist({
    authority: {
      get current() {
        return view();
      },
      view$: valueStream(view, community.state$.pipe(map(view))),
      controlEvidenceReady: true,
    },
    phase: community.phase$,
    duties,
    evidence: {
      retained: retainedControl,
      current: (record) => record.wrapAuthor === keysOf(community).control.pk,
    },
    editions: community.admin,
    roles: community.admin,
    signer: fixture.signer,
    assertActive: () => {
      if (closed || community.state$.value.dissolved) throw new Error("community is no longer active");
    },
    pending: { load: () => Promise.resolve(null) },
    refounding: {
      refusal: () => Promise.resolve(undefined),
      refound: (options) => community.admin.refound(options),
    },
    refoundingActivity,
  });
  community.disposed$.subscribe(() => {
    closed = true;
    service.dispose();
    duties.dispose();
  });
  fixture.manual = { clock, duties, service, refoundingActivity };
  return fixture.manual;
}

/** Use the public admin by default, or the explicitly selected Banlist service in timing tests. */
export function banlistActions(community: ConcordCommunity): Pick<CommunityBanlist, "ban" | "unban" | "banMembers"> {
  return serviceFixtures.get(community)?.manual?.service ?? community.admin;
}

/** Drive a real Refounding while also notifying the independently tested Banlist service if one is attached. */
export function refoundInServiceFixture(
  community: ConcordCommunity,
  options: Parameters<ConcordCommunity["admin"]["refound"]>[0],
): ReturnType<ConcordCommunity["admin"]["refound"]> {
  const activity = serviceFixtures.get(community)?.manual?.refoundingActivity;
  const operation = () => community.admin.refound(options);
  return activity ? activity.run(operation) : operation();
}

/** A restarted engine over the history another engine of the same account published. */
export interface RestartedEngine {
  /** The fresh engine, started and settled. */
  engine: ConcordCommunity;
  /** Its own fake pool; its `published` list holds only what the restarted engine publishes. */
  net: FakeRelayPool;
  /** The event store behind the engine. */
  store: EventStore;
  /** The ManualClock its duties run on. */
  clock: ManualClock;
  /** Its duty scope. */
  duties: DutyScope;
}

/**
 * A fresh engine for `source.signer`'s account, started over everything `source.net` published plus `extraWraps` (such
 * as a sibling edition that was only ever delivered to the first engine), as an app restart would. Its DutyScope is swapped
 * to a ManualClock before `start()`, so a heal evaluated at start is armed on the manual clock and not dropped.
 */
export async function restartEngine(
  source: { net: FakeRelayPool; signer: ISigner; pubkey: string },
  material: JoinMaterial,
  extraWraps: NostrEvent[] = [],
  beforeStart?: (community: ConcordCommunity, net: FakeRelayPool, history: readonly NostrEvent[]) => void,
): Promise<RestartedEngine> {
  const history = [...relayHistory(source.net), ...extraWraps];
  const { net, deliver } = fixtureRelay(history);
  const store = new EventStore();
  const db = testEnvelopes();
  const engine = new ConcordCommunity({
    storage: memoryStorage(),
    material,
    signer: source.signer,
    pubkey: source.pubkey,
    pool: net.pool,
    eventStore: store,
    relays: ["wss://fake"],
    envelopeDatabaseFactory: db.factory,
  });
  registerFixture(engine, net, deliver, source.signer);
  envelopes.set(engine, db);
  const { clock, duties } = useDutyClock(engine);
  beforeStart?.(engine, net, history);
  await engine.start();
  await settledFixtureReads(engine);
  await dutiesSettled(engine);
  return { engine, net, store, clock, duties };
}

/** The writer belonging to the explicitly constructed Banlist service, never to the facade. */
export function writerOf(community: ConcordCommunity): CommunityBanlist["writer"] {
  const service = serviceFixtures.get(community)?.manual?.service;
  if (!service) throw new Error("Banlist service fixture not selected");
  return service.writer;
}

/** A fresh random 64-hex public key standing in for a roleless member. */
export function randomMember(): string {
  return bytesToHex(generateSecretKey());
}

/**
 * Deliver the wraps `source` published from index `from` onward through the target's receive path, as a relay serving
 * them would, so a second engine sees the first engine's editions. Returns the new index to continue from.
 */
export async function relayInto(source: FakeRelayPool, target: ConcordCommunity, from = 0): Promise<number> {
  for (const wrap of source.published.slice(from)) deliverFixture(target, wrap);
  await settle();
  return source.published.length;
}

/** The selected Banlist service's current re-heal status, including manually clocked services. */
export function banlistStatusOf(community: ConcordCommunity): ValueStream<BanlistReHealStatus> {
  return serviceFixtures.get(community)?.manual?.service.status$ ?? community.banlistStatus$;
}

/** What {@link lostBan} set up. */
export interface LostBan {
  /** The member the banner banned and a sibling then displaced. */
  lost: string;
  /** The member only the winning sibling lists. */
  winner: string;
  /** The banner's own (displaced) version 1 edition. */
  own: PublishedEdition;
  /** The sibling's rumor id, edition hash and delivered wrap; it is the folded head. */
  sibling: { rumorId: string; hash: string; wrap: NostrEvent };
}

/**
 * The common setup of a lost ban: `banner` bans `member` (version 1), then `sibling` delivers a different version 1
 * Banlist edition that wins the equal-version tiebreak, so `member` drops out of the folded Banlist. By default the
 * sibling is the banner's other device, which wins by the lower rumor id. A sibling of another account must hold
 * higher authority (the owner, or a lower Role position) or the same rank, since a junior never beats a senior
 * (CORD-04 §1). With the banner's own key the sibling is also the banner's newest own edition, so a restart or an
 * `unban` that reads retained own history sees the ban as given up; use another account for those paths (D-21).
 */
export async function lostBan(
  banner: Pick<OwnerEngine, "community" | "net" | "signer" | "pubkey">,
  sibling: { signer: ISigner; pubkey: string } = banner,
  member: string = randomMember(),
): Promise<LostBan> {
  await banlistActions(banner.community).ban(member);
  await settle();
  const own = banlistEditions(banner.community, banner.net)[0];
  const winner = randomMember();
  const injected = await injectBanlist(banner.community, sibling, {
    content: JSON.stringify([winner]),
    version: 1,
    beat: getEventHash(own.rumor),
  });
  return { lost: member, winner, own, sibling: injected };
}
