// CORD-04 Control Plane — folding versioned editions into community state.
//
// Every authority action is a kind 3308 edition sealed by the actor's real
// npub. Clients fold the highest-version edition per entity, refuse downgrades,
// and drop editions whose signer isn't authorised. Authority is rooted at the
// owner (proven by community_id) and resolved outward, so the roster is folded
// owner-first to break the apparent circularity (CORD-04 §1).

import { getEventHash } from "./crypto-provider.ts";
import type { EditionVersion, Rumor } from "../types.ts";
import { PERM, VSK } from "../types.ts";
import type {
  ChannelKey,
  ChannelMetadata,
  CommunityMetadata,
  CommunityPauseSignal,
  CommunityState,
  ControlPendingEvidence,
  ControlVerification,
  DecodedEvent,
  EveryoneRole,
  Grant,
  JoinMaterial,
  Role,
  VerifiedControlHead,
  VerifiedGrantEdition,
} from "../types.ts";
import { compareRanks, hasPerm, resolveStanding } from "./permissions.ts";
import { targetSupportReady } from "./authority-support.ts";
import { DESCRIPTION_MAX_BYTES, NAME_MAX_BYTES, utf8ByteLength } from "./caps.ts";
import { isHexKey } from "applesauce-core/helpers/string";
import { hexToBytes } from "@noble/hashes/utils.js";
import {
  banlistLocator,
  controlKeyFor,
  editionBinding,
  everyoneLocator,
  grantLocator,
  inviteLinksLocator,
  pinsLocator,
  signalLocator,
  tenureLocator,
} from "./crypto.ts";
import {
  authorizeChannelOverwrite,
  type ChannelAuthorityEvidence,
  type ChannelAuthorityRoster,
  type ChannelOverwrite,
  parseChannelOverwrite,
} from "./channel-permissions.ts";
import {
  type ChannelSyncDocument,
  type ChannelSyncEdition,
  judgeChannelSync,
  parseChannelSync,
} from "./channel-sync.ts";
import { type CategoryDocument, parseCategory, projectCategories } from "./categories.ts";
import {
  createWritersEditionParser,
  extendsWritersEdition,
  foldWritersLedger,
  type WritersEdition,
  type WritersLedgerState,
} from "./writers.ts";
import {
  isCategoryId,
  isChannelPosition,
  isChannelTopic,
  openChannelMetadataV2,
  parseChannelMetadataV2,
} from "./channel-metadata-v2.ts";
import type { EditionPin } from "./editions.ts";
import { readEditionWire } from "./edition-wire.ts";
import {
  compareEditionVersions as compareVersion,
  offsetEditionVersion as stepVersion,
  parseEditionVersion,
} from "./edition-version.ts";
import {
  parseRosterJson,
  readEveryoneRole,
  readRankedRole,
  readRosterId,
  readTenureEntries,
  type TenureEntry,
} from "./roles-v2.ts";

/** Concord control-plane edition kind (CORD-04). */
export const CONTROL_KIND = 3308;

/** Validate the exact chainless community binding of an authenticated tombstone (CORD-02 §9).
 * Callers must authenticate the enclosing owner-signed plaintext seal first.
 */
export function isDissolution(rumor: Rumor, material: Pick<JoinMaterial, "community_id" | "owner">): boolean {
  try {
    return /^[0-9a-f]{64}$/.test(material.community_id) && material.community_id !== "00".repeat(32) &&
      rumor.kind === CONTROL_KIND && rumor.pubkey === material.owner && rumor.content === "" &&
      rumor.id === getEventHash(rumor) && rumor.tags.length === 2 &&
      rumor.tags.every((tag) => tag.length === 2) &&
      rumor.tags.some((tag) => tag[0] === "vsk" && tag[1] === "10") &&
      rumor.tags.some((tag) => tag[0] === "eid" && tag[1] === material.community_id);
  } catch {
    return false;
  }
}

/** The `signal_id` of the community pause (an Armada extension). */
export const PAUSE_SIGNAL_ID = "pause";

/** The furthest a pause's `until` may sit past its own `created_at` (30 days), catching milliseconds-for-seconds. */
export const MAX_PAUSE_SECONDS: number = 30 * 24 * 60 * 60;

/**
 * The community pause in force at `nowSeconds`, or undefined. While a pause is active, a reader hides non-staff
 * messages created at or after `since`; a pause with `until` lapses on its own (an Armada extension).
 */
export function activePause(
  state: Pick<CommunityState, "pause"> | undefined,
  nowSeconds: number,
): CommunityPauseSignal | undefined {
  const pause = state?.pause;
  if (!pause?.paused) return undefined;
  if (pause.until !== undefined && nowSeconds >= pause.until) return undefined;
  return pause;
}

/** A Community folds only the 100 lowest `role_id`s, ignoring the rest (CORD-04 §2). */
export const MAX_ROLES = 100;

interface Edition {
  vsk: number;
  eid: string;
  version: EditionVersion;
  prev?: string;
  marked: boolean;
  vac?: EditionPin;
  /** edition_hash of THIS edition — what the next edition's `ep` must cite. */
  selfHash: string;
  content: string;
  author: string;
  rumorId: string;
  ms: number;
  /** The decoded stream event this edition arrived in (carries the re-wrappable seal). */
  source: DecodedEvent;
}

function parseEdition(
  d: DecodedEvent,
  binding: string,
  readWire: typeof readEditionWire = readEditionWire,
): Edition | null {
  const r = d.rumor;
  if (typeof r?.id !== "string" || !isKey(d.author)) return null;
  const wire = readWire(d, binding);
  if (!wire || wire.version === 0) return null;
  return {
    vsk: wire.vsk,
    eid: wire.eid,
    version: wire.version,
    prev: wire.prevHash,
    marked: wire.marked,
    vac: wire.vac,
    selfHash: wire.hash,
    content: r.content,
    author: d.author,
    rumorId: r.id,
    ms: d.ms,
    source: d,
  };
}

/** Structural work is reusable across mode passes, never across authority/time invocations. */
interface ControlParsing {
  cid: Uint8Array;
  grant(member: string): string;
  wire: typeof readEditionWire;
  edition(event: DecodedEvent): Edition | null;
  writers: ReturnType<typeof createWritersEditionParser>;
  channel(edition: Edition): ReturnType<typeof parseChannelMetadataV2>;
  openChannel(
    channel: Extract<NonNullable<ReturnType<typeof parseChannelMetadataV2>>, { form: "sealed" }>,
  ): ReturnType<typeof openChannelMetadataV2>;
}

function controlParsing(material: JoinMaterial, cid: Uint8Array, binding: string): ControlParsing {
  const grants = new Map<string, string>();
  const wires = new WeakMap<object, ReturnType<typeof readEditionWire>>();
  const editions = new WeakMap<DecodedEvent, Edition | null>();
  const channels = new WeakMap<Edition, ReturnType<typeof parseChannelMetadataV2>>();
  const opened = new WeakMap<object, ReturnType<typeof openChannelMetadataV2>>();
  const wire: typeof readEditionWire = (event) => {
    if (!wires.has(event)) wires.set(event, readEditionWire(event, binding));
    return wires.get(event);
  };
  return {
    cid,
    grant(member) {
      let id = grants.get(member);
      if (id === undefined) {
        id = grantLocator(cid, member);
        grants.set(member, id);
      }
      return id;
    },
    wire,
    edition(event) {
      if (!editions.has(event)) editions.set(event, parseEdition(event, binding, wire));
      return editions.get(event)!;
    },
    writers: createWritersEditionParser(material.community_id),
    channel(edition) {
      if (!channels.has(edition)) {
        channels.set(
          edition,
          parseChannelMetadataV2(
            { vsk: edition.vsk, eid: edition.eid, prevHash: edition.prev },
            edition.content,
          ),
        );
      }
      return channels.get(edition);
    },
    openChannel(channel) {
      if (!opened.has(channel)) {
        const held = material.channels.find((key) => key.id === channel.channel);
        const exact = held && [held, ...(held.held ?? [])].find((key) => BigInt(key.epoch) === channel.epoch);
        opened.set(
          channel,
          exact && isKey(exact.key)
            ? openChannelMetadataV2(channel, { epoch: exact.epoch, key: hexToBytes(exact.key) })
            : undefined,
        );
      }
      return opened.get(channel);
    },
  };
}

/**
 * Whether authenticated Control Plane events carry the genesis anchor that proves a delivered `community_root` belongs
 * to this Community (CORD-05 §1). Pass only events already opened under the delivered keys. At epoch 0 the anchor is
 * the owner's own metadata edition (`vsk 0`, `eid` the `community_id`). On a rotated plane compaction may leave no
 * owner-signed metadata head, so the anchor is a Community-bound metadata edition plus at least one owner-signed
 * edition. The verdict is drawn from absence: callers must only trust it after a complete read.
 */
export function hasGenesisAnchor(
  material: Pick<JoinMaterial, "community_id" | "owner" | "root_epoch">,
  events: Iterable<DecodedEvent>,
): boolean {
  const anchored = createGenesisAnchorTracker(material);
  let found = false;
  for (const event of events) found = anchored(event);
  return found;
}

/**
 * Incremental {@link hasGenesisAnchor}: feed authenticated Control Plane events one at a time as they arrive; each call
 * returns whether the events fed so far carry the genesis anchor (CORD-05 §1). A `true` verdict never reverts, so a
 * streaming read may stop at the first one; a `false` verdict is only meaningful once a complete read has been fed.
 */
export function createGenesisAnchorTracker(
  material: Pick<JoinMaterial, "community_id" | "owner" | "root_epoch">,
): (event: DecodedEvent) => boolean {
  let metadata = false;
  let ownerMetadata = false;
  let ownerEdition = false;
  const binding = editionBinding(hexToBytes(material.community_id));
  const anchored = () => material.root_epoch === 0 ? ownerMetadata : metadata && ownerEdition;
  return (event) => {
    if (anchored()) return true;
    const edition = parseEdition(event, binding);
    if (edition) {
      const byOwner = edition.author === material.owner;
      const bound = edition.vsk === VSK.METADATA && edition.eid === material.community_id;
      if (bound) metadata = true;
      if (bound && byOwner) ownerMetadata = true;
      if (byOwner) ownerEdition = true;
    }
    return anchored();
  };
}

/**
 * Eligible per-version winners, highest first. CORD-04 §1 permits a fresh fold
 * to bootstrap the highest authority-verified head despite a dangling ep.
 * Only eligible editions reach this selector; tracking continuity is separate.
 */
function headCandidates(editions: Edition[]): Edition[] {
  if (editions.length === 0) return [];
  // Per-version winner: equal version → lower rumor id (deterministic tiebreak).
  const byVersion = new Map<EditionVersion, Edition>();
  for (const e of editions) {
    const w = byVersion.get(e.version);
    if (!w || e.rumorId < w.rumorId) byVersion.set(e.version, e);
  }
  return [...byVersion.keys()].sort((a, b) => compareVersion(b, a)).map((version) => byVersion.get(version)!);
}

// Type-derived channel rules require validation or stripping for every declared field.

/**
 * Keep declared members only. Removing index signatures lets mapped rule
 * tables enforce coverage instead of accepting arbitrary string keys.
 */
export type DeclaredKeysOf<T> = {
  [K in keyof T as string extends K ? never : number extends K ? never : symbol extends K ? never : K]: T[K];
};

/**
 * Declared metadata fields with optionality removed, so even optional fields
 * require a validation rule.
 */
export type ChannelMetadataDeclared = Required<DeclaredKeysOf<ChannelMetadata>>;

/** A runtime type predicate bound to a fold rule's declared field type. */
export type ChannelFieldGuard<V> = (value: unknown) => value is V;

/**
 * One field's fold rule. `guard` is typed {@link ChannelFieldGuard}`<V>`
 * rather than a loose `(v: unknown) => boolean` so a guard asserting the
 * WRONG type for its slot is a compile error — deliberately closing the
 * class Phase 12.3 backlogged as CR5-01 (a rule's `kind` not type-bound to
 * the field it names, found latent-only there) rather than reproducing it
 * here.
 * - `"derived"`: the value never comes from edition JSON (only `channel_id`,
 *   sourced from the fold's own coordinate).
 * - `"required"`: a guard miss rejects the WHOLE edition (`continue` to the
 *   next candidate) — matches the fold's pre-existing `name`/`private`
 *   behavior.
 * - `"optional"`: a guard miss OMITS just this field and keeps the channel —
 *   converting a type-validation miss into a channel-availability miss would
 *   trade CR-01 for a worse bug (D-04's read-side precedent).
 */
export type ChannelFieldRule<V> =
  | { disposition: "derived" }
  | { disposition: "required"; guard: ChannelFieldGuard<V> }
  | { disposition: "optional"; guard: ChannelFieldGuard<V> };

/** A rule table total over {@link ChannelMetadataDeclared}'s members. */
export type ChannelMetadataFoldRules = {
  [K in keyof ChannelMetadataDeclared]: ChannelFieldRule<ChannelMetadataDeclared[K]>;
};

/** A present name over the 64-byte cap (CORD-02 §6). */
function overNameCap(value: unknown): boolean {
  return typeof value === "string" && utf8ByteLength(value) > NAME_MAX_BYTES;
}

function isStringValue(value: unknown): value is string {
  return typeof value === "string";
}

function isBooleanValue(value: unknown): value is boolean {
  return typeof value === "boolean";
}

/**
 * `custom` is declared `Record<string, unknown>` — excluding arrays here is a
 * DELIBERATE strengthening beyond the pre-12-08 check (which only tested
 * `typeof === "object"`): an array passes that bare typeof test while
 * producing numeric indices under `Object.keys`/enumeration, the identical
 * type-lie CR-01 names for a string `custom`.
 */
function isCustomRecord(value: unknown): value is Record<string, unknown> {
  return value !== null && typeof value === "object" && !Array.isArray(value);
}

function isCanonicalUnsigned(value: unknown): value is string {
  return typeof value === "string" && /^(0|[1-9][0-9]*)$/.test(value);
}

function isKey(value: unknown): value is string {
  return typeof value === "string" && isHexKey(value);
}

// CORD-04 §3: u64 decimal masks, plus safe legacy numeric editions.
function permissionMask(value: unknown): string | undefined {
  if (typeof value === "number") {
    return Number.isSafeInteger(value) && value >= 0 ? String(value) : undefined;
  }
  if (!isCanonicalUnsigned(value) || value.length > 20 || BigInt(value) > 0xffffffffffffffffn) return undefined;
  return value;
}

function roleDocument(parsed: Record<string, unknown>, eid: string): Role | undefined {
  // CORD-04 §2/§3: identity, rank and permissions must be valid before insertion.
  const permissions = permissionMask(parsed.permissions);
  if (
    permissions === undefined || typeof parsed.position !== "number" ||
    !Number.isInteger(parsed.position) || parsed.position <= 0 || parsed.position >= 0xffffffff
  ) return undefined;
  if (parsed.role_id !== undefined && (!isKey(parsed.role_id) || parsed.role_id !== eid)) return undefined;
  if (parsed.name !== undefined && typeof parsed.name !== "string") return undefined;
  if (
    parsed.color !== undefined && (typeof parsed.color !== "number" || !Number.isInteger(parsed.color) ||
      parsed.color < 0 || parsed.color > 0xffffffff)
  ) return undefined;
  if (parsed.deleted !== undefined && typeof parsed.deleted !== "boolean") return undefined;
  if (parsed.scope !== undefined) {
    const scope = parsed.scope;
    if (
      !isCustomRecord(scope) || (scope.kind !== "server" && scope.kind !== "channel") ||
      (scope.channel_id !== undefined && !isKey(scope.channel_id)) ||
      (scope.kind === "channel" && !isKey(scope.channel_id))
    ) return undefined;
  }
  // Unknown fields survive; optional legacy display fields stay optional on read.
  return { ...parsed, role_id: eid, permissions } as unknown as Role;
}

/** The per-field validation table (CR-01). */
export const CHANNEL_METADATA_FOLD_RULES: ChannelMetadataFoldRules = {
  channel_id: { disposition: "derived" },
  name: { disposition: "required", guard: isStringValue },
  private: { disposition: "required", guard: isBooleanValue },
  deleted: { disposition: "optional", guard: isBooleanValue },
  custom: { disposition: "optional", guard: isCustomRecord },
  topic: { disposition: "optional", guard: isChannelTopic },
  position: { disposition: "optional", guard: isChannelPosition },
  category: { disposition: "optional", guard: isCategoryId },
};

/**
 * A total classification over every `ChannelKey` field (WR-01). The
 * conditional is the point of the whole type: a `ChannelKey` field that
 * `ChannelMetadata` does not itself declare is not merely EXPECTED to be
 * stripped, it CANNOT be classified any other way — the non-strip escape
 * hatch (`"metadata-field"`) is only reachable for names present in
 * {@link ChannelMetadataDeclared}'s key set.
 */
export type ChannelKeyFoldDisposition = {
  [K in keyof Required<ChannelKey>]: K extends keyof ChannelMetadataDeclared ? "strip" | "metadata-field" : "strip";
};

/**
 * `name` is the one field `ChannelKey` and `ChannelMetadata` share — the
 * metadata rules above validate it, so it must not be stripped. Every other
 * `ChannelKey` field (`id`, `key`, `epoch`, `held`) is key material or a
 * key-material identifier and is stripped, closing WR-01's `held` omission
 * alongside the pre-existing `key`/`epoch` denylist.
 */
export const CHANNEL_KEY_FOLD_DISPOSITION: ChannelKeyFoldDisposition = {
  id: "strip",
  key: "strip",
  epoch: "strip",
  name: "metadata-field",
  held: "strip",
};

/**
 * The strip set, DERIVED at module load from {@link CHANNEL_KEY_FOLD_DISPOSITION}
 * rather than written out as a literal array — a literal would not grow when
 * the table grows, which is the entire defect being closed.
 */
export const CHANNEL_KEY_STRIPPED_FIELDS: readonly string[] = Object.entries(CHANNEL_KEY_FOLD_DISPOSITION)
  .filter(([, disposition]) => disposition === "strip")
  .map(([field]) => field);

/**
 * Build validated metadata, or return `undefined` to try the next candidate.
 * Unknown fields precede declared fields so the derived coordinate wins.
 * `Object.fromEntries` creates data properties without invoking prototype setters.
 */
function foldChannelEdition(parsed: Record<string, unknown>, eid: string): ChannelMetadata | undefined {
  const declaredKeys = Object.keys(CHANNEL_METADATA_FOLD_RULES);
  const passThrough = Object.entries(parsed).filter(
    ([key]) => !CHANNEL_KEY_STRIPPED_FIELDS.includes(key) && !declaredKeys.includes(key),
  );

  const declared: [string, unknown][] = [];
  for (const [key, entry] of Object.entries(CHANNEL_METADATA_FOLD_RULES)) {
    // The only erasure in this function, deliberately contained here:
    // reading a heterogeneous table generically requires one widening step,
    // with the real enforcement living in `ChannelMetadataFoldRules`'s
    // declared type.
    const rule: ChannelFieldRule<unknown> = entry;
    if (rule.disposition === "derived") {
      declared.push([key, eid]);
      continue;
    }
    const raw = parsed[key];
    if (rule.guard(raw)) {
      declared.push([key, raw]);
    } else if (rule.disposition === "required") {
      return undefined;
    }
    // "optional" + guard miss: contribute nothing, keep the channel (D-04's
    // read-side precedent — a validation miss must not become an
    // availability miss).
  }

  return Object.fromEntries([...passThrough, ...declared]) as ChannelMetadata;
}

/**
 * A validated retained candidate. History and current eligibility are separate:
 * a raw matching hash is never itself a provenance certificate.
 */
interface Candidate {
  edition: Edition;
  role?: Role;
  legacyLink?: boolean;
  everyone?: EveryoneRole;
  tenure?: { member: string; entries: TenureEntry[] };
  acl?: ChannelOverwrite;
  category?: CategoryDocument;
  sync?: ChannelSyncDocument;
  writers?: WritersEdition;
  grant?: Grant;
  channel?: ChannelMetadata;
  metadata?: CommunityMetadata;
  values?: string[];
  signal?: { paused: boolean; until?: number };
  pin?: EditionPin;
  pins: Candidate[];
}

interface ResolutionNode {
  candidates: Candidate[];
  historical: boolean;
}

function entityKey(e: Edition): string {
  return "entity:" + (e.vsk === VSK.ROLE_V2 ? VSK.ROLE : e.vsk) + ":" + e.eid;
}

function historyKey(c: Candidate): string {
  const e = c.edition;
  return "history:" + e.eid + ":" + e.version + ":" + e.selfHash + ":" + e.rumorId;
}

function verified(c: Candidate): VerifiedControlHead {
  const e = c.edition;
  return { edition: e.source, vsk: e.vsk, eid: e.eid, version: e.version, hash: e.selfHash, prevHash: e.prev };
}

function candidateOrder(a: Candidate, b: Candidate): number {
  return compareVersion(a.edition.version, b.edition.version) ||
    a.edition.rumorId.localeCompare(b.edition.rumorId) ||
    a.edition.selfHash.localeCompare(b.edition.selfHash) ||
    a.edition.author.localeCompare(b.edition.author);
}

/**
 * Iterative Kosaraju traversal. Each vertex is pushed once per traversal and
 * each edge cursor advances once. Components are returned dependencies first.
 * Explicit stacks keep delegation depth independent of the JS call stack.
 */
function dependencyComponents(graph: Map<string, Set<string>>): string[][] {
  const reverse = new Map([...graph.keys()].map((key) => [key, new Set<string>()]));
  for (const [key, deps] of graph) for (const dep of deps) reverse.get(dep)!.add(key);
  const seen = new Set<string>();
  const finished: string[] = [];
  for (const key of graph.keys()) {
    if (seen.has(key)) continue;
    seen.add(key);
    const stack = [{ key, deps: [...graph.get(key)!], index: 0 }];
    while (stack.length) {
      const frame = stack[stack.length - 1];
      if (frame.index < frame.deps.length) {
        const dep = frame.deps[frame.index++];
        if (seen.has(dep)) continue;
        seen.add(dep);
        stack.push({ key: dep, deps: [...graph.get(dep)!], index: 0 });
      } else {
        finished.push(frame.key);
        stack.pop();
      }
    }
  }
  const assigned = new Set<string>();
  const components: string[][] = [];
  for (const key of finished.reverse()) {
    if (assigned.has(key)) continue;
    assigned.add(key);
    const stack = [key];
    const component: string[] = [];
    while (stack.length) {
      const current = stack.pop()!;
      component.push(current);
      for (const next of reverse.get(current)!) {
        if (assigned.has(next)) continue;
        assigned.add(next);
        stack.push(next);
      }
    }
    components.push(component.sort());
  }
  return components.reverse();
}

/**
 * Fold CORD-04 §§1–5 into deterministic, currently owner-rooted authority.
 *
 * Finite resolution contract:
 * - Candidate states are retained -> validated -> settled or parked. They never
 *   move back. History certificates and current entity nodes are distinct.
 * - Owner candidates are intrinsic anchors. Staff candidates depend on the
 *   exact typed Grant certificate, current actor Grant, ALL possible supporting
 *   Roles (rank and bit can come from different Roles), target predecessors and
 *   relevant author-ban exclusion. Inputs/ties are canonical, not timestamped.
 * - The graph is frozen before evaluation. Process its SCC condensation in
 *   dependency order. A candidate with internal component dependencies is
 *   permanently parked for this generation; independent candidates and owner
 *   anchors still settle. No cycle is allowed to manufacture positive support.
 * - A cited, linked self-empty Grant depends on its verified predecessor and
 *   pre-removal Roles instead of its own post-removal Grant. Its selected
 *   removal floor therefore cannot oscillate back to the positive predecessor.
 * - Every selected staff candidate reads only already settled exterior nodes.
 *   Owner candidates read no authority nodes. Thus later processing cannot
 *   invalidate a witness; rebuilding each projection from these selections
 *   gives one coherent snapshot without prior-pass residue.
 *
 * Termination measure: lexicographic (unvisited graph edges/vertices,
 * unsettled components, unevaluated retained candidates). Graph construction
 * scans finite candidate/pin/Role lists. Kosaraju consumes each edge at most
 * twice and each vertex at most twice; evaluation consumes each component once
 * and each candidate twice at most (history/current). No snapshots, depth cap,
 * roster assignments, state toggles or repeated convergence rounds are used.
 * Graph processing is O(V+E). For N retained candidates and L retained Role
 * references, conservative indexing and predecessor sorting are bounded by
 * O((N+L)^3 + N^2 log N); no whole-roster assignments are enumerated.
 *
 * Cyclic alternatives are deliberately conservative: an independently anchored
 * fallback survives, but staff alternatives requiring that unresolved component
 * stay parked even if one hypothetical assignment would authorize them.
 * The next fold is a new generation and recomputes from retained raw inputs.
 *
 * @param events Retained decoded control editions, including historical pins.
 * @param material Community identity and key material.
 * @param previous Optional same-community verification; continuity consumers
 *   retains display floors and historical proof across store/model compaction.
 * @param options `nowMs` is the Unix-ms time Writers ledger entries are judged against (entries dated over an hour
 *   later are not yet authorized); pass it so the fold is a pure function of its inputs. Omitted, the current time.
 */
export function foldControl(
  events: DecodedEvent[],
  material: JoinMaterial,
  previous?: ControlVerification,
  options: ControlFoldOptions = {},
): CommunityState {
  const nowMs = options.nowMs ?? Date.now();
  const cid = hexToBytes(material.community_id);
  const everyone = everyoneLocator(cid);
  const binding = editionBinding(cid);
  const parsing = controlParsing(material, cid, binding);
  const continuity = previous?.communityId === material.community_id ? previous : undefined;
  const activation = continuity?.activation;
  if (
    activation ||
    events.some((event) => {
      const wire = parsing.wire(event, binding);
      return wire?.eid === everyone && wire.vsk === VSK.ROLE_V2;
    })
  ) {
    // The owner-authored switching edition determines the legacy channel list independently
    // of the roster (CORD-04 §2). Seed that list before folding hundreds of Grants, rather
    // than discovering it at the end and repeating the entire authority graph.
    let legacy = activation?.legacy;
    let origin: Edition | undefined;
    for (const event of events) {
      if (event.author !== material.owner) continue;
      const edition = parsing.edition(event);
      if (
        !edition || edition.vsk !== VSK.ROLE_V2 || edition.eid !== everyone || edition.prev ||
        (origin && (compareVersion(edition.version, origin.version) ||
              edition.rumorId.localeCompare(origin.rumorId)) >= 0)
      ) continue;
      try {
        const body = parseRosterJson(edition.content);
        const document = isCustomRecord(body) && readEveryoneRole(body);
        if (!document) continue;
        origin = edition;
        legacy = document.legacy;
      } catch {
        // A malformed switching candidate must not hide the valid one.
      }
    }
    const modern = foldControlMode(events, material, continuity, nowMs, true, legacy, parsing);
    if (modern.everyone && modern.controlVerification?.activation) {
      const settled = modern.controlVerification.activation.legacy;
      if (
        settled !== legacy &&
        (!settled || !legacy || settled.length !== legacy.length || settled.some((id, i) => id !== legacy[i]))
      ) {
        return foldControlMode(events, material, continuity, nowMs, true, settled, parsing);
      }
      return modern;
    }
    if (activation) return modern; // do not restore legacy authority during a gap
  }
  return foldControlMode(events, material, continuity, nowMs, false, undefined, parsing);
}

/** Inputs to {@link foldControl} beyond the retained evidence. */
export interface ControlFoldOptions {
  /** Unix ms the fold judges time-bounded evidence against; defaults to the current time. */
  nowMs?: number;
}

function foldControlMode(
  events: DecodedEvent[],
  material: JoinMaterial,
  previous: ControlVerification | undefined,
  nowMs: number,
  v2: boolean,
  legacyChannels: readonly string[] | undefined,
  parsing: ControlParsing,
): CommunityState {
  const owner = material.owner;
  const cid = parsing.cid;
  const grantId = parsing.grant;
  const pending = new Map<string, ControlPendingEvidence>();
  const note = (value: ControlPendingEvidence): void => {
    pending.set(JSON.stringify(value), value);
  };
  const continuity = previous?.communityId === material.community_id ? previous : undefined;
  // CORD-04 §1: a tracked edition is a floor, even after raw cache truncation.
  // Historical certificates carry provenance, not a waiver of current standing.
  const restored = continuity
    ? [
      ...continuity.heads.values(),
      ...continuity.removals.values(),
      ...[...continuity.grantHistory.values()].flat(),
      ...(continuity.activation ? [continuity.activation.witness] : []),
      ...(continuity.compactionSupport ?? []),
    ]
      .map((head) => head.edition)
    : [];
  const parsed = [...events, ...restored].map((event) => parsing.edition(event))
    .filter((e): e is Edition => e !== null);
  const served = new Set(events.map((event) => event.author + ":" + event.rumor.id));
  const isServed = (e: Edition | DecodedEvent): boolean =>
    served.has("rumorId" in e ? e.author + ":" + e.rumorId : e.author + ":" + e.rumor.id);
  const everyoneId = everyoneLocator(cid);
  const everyoneKey = "entity:" + VSK.ROLE + ":" + everyoneId;
  const legacyChannelSet = legacyChannels && new Set(legacyChannels);
  let incomplete = false;
  const pauseLocator = signalLocator(cid, PAUSE_SIGNAL_ID);
  const retained = new Map<string, Candidate>();
  let channelPins: Set<string> | undefined;
  for (const edition of parsed) {
    let body: unknown;
    try {
      body = v2 && (edition.vsk === VSK.ROLE_V2 || edition.vsk === VSK.TENURE)
        ? parseRosterJson(edition.content)
        : JSON.parse(edition.content);
    } catch {
      if (
        edition.vsk !== VSK.PINS && !(v2 && (
          edition.vsk === VSK.METADATA || edition.vsk === VSK.CHANNEL || edition.vsk === VSK.CATEGORY
        ))
      ) continue;
    }
    const c: Candidate = { edition, pins: [] };
    switch (edition.vsk) {
      case VSK.PINS:
        // CORD-04 §7: content-level failures never refuse the edition or split its chain.
        channelPins ??= new Set(
          [...new Set(parsed.filter((channel) => channel.vsk === VSK.CHANNEL).map((channel) => channel.eid))]
            .map((eid) => pinsLocator(cid, eid)),
        );
        if (!channelPins.has(edition.eid)) {
          continue;
        }
        break;
      case VSK.ROLE:
        if (!isCustomRecord(body) || overNameCap(body.name)) continue;
        c.role = roleDocument(body, edition.eid);
        if (!c.role) continue;
        if (v2) {
          if (edition.eid === everyoneId) continue;
          c.legacyLink = true;
        }
        break;
      case VSK.ROLE_V2:
        if (!v2 || !isCustomRecord(body)) continue;
        if (edition.eid === everyoneId) {
          c.everyone = readEveryoneRole(body);
          if (!c.everyone) continue;
        } else {
          c.role = readRankedRole(body, edition.eid);
          if (!c.role) continue;
        }
        break;
      case VSK.TENURE: {
        if (!v2 || !isCustomRecord(body)) continue;
        const member = readRosterId(body.member);
        const entries = readTenureEntries(body.sealed);
        if (
          !member || member === edition.author || member === owner || !entries ||
          edition.eid !== tenureLocator(cid, member, edition.author)
        ) continue;
        c.tenure = { member, entries };
        break;
      }
      case VSK.ACL:
        c.acl = parseChannelOverwrite(edition, edition.content, cid);
        if (!c.acl) continue;
        break;
      case VSK.CATEGORY:
        if (
          edition.eid === material.community_id || edition.eid === everyoneId || edition.eid === banlistLocator(cid)
        ) {
          continue;
        }
        c.category = parseCategory(edition, edition.content);
        break;
      case VSK.CHANNEL_SYNC:
        c.sync = parseChannelSync(edition, edition.content, cid);
        if (!c.sync) continue;
        break;
      case VSK.WRITERS:
        c.writers = parsing.writers(edition.source);
        if (!c.writers) continue;
        break;
      case VSK.GRANT:
        if (v2) {
          if (!isCustomRecord(body)) continue;
          const member = readRosterId(body.member);
          const ids = body.role_ids === undefined ? [] : body.role_ids;
          if (
            !member || edition.eid !== grantId(member) || !Array.isArray(ids) ||
            (body.control_wrap !== undefined && typeof body.control_wrap !== "string")
          ) continue;
          const roles = ids.slice(0, 64).map(readRosterId);
          if (roles.some((id) => id === undefined)) continue;
          c.grant = { member, role_ids: roles.filter((id): id is string => !!id && id !== everyoneId) };
          break;
        }
        if (
          !isCustomRecord(body) || !isKey(body.member) ||
          edition.eid !== grantId(body.member) ||
          !Array.isArray(body.role_ids) || !body.role_ids.every(isKey)
        ) continue;
        c.grant = { member: body.member, role_ids: body.role_ids };
        break;
      case VSK.METADATA:
        // CORD-02 §6 caps are read-side rules too, so every client drops the same over-cap edition.
        if (
          edition.eid !== material.community_id || !isCustomRecord(body) || typeof body.name !== "string" ||
          overNameCap(body.name) ||
          (body.description !== undefined &&
            (typeof body.description !== "string" || utf8ByteLength(body.description) > DESCRIPTION_MAX_BYTES))
        ) {
          if (!v2 || edition.eid !== material.community_id) continue;
          break;
        }
        c.metadata = body as unknown as CommunityMetadata;
        break;
      case VSK.CHANNEL:
        if (edition.eid === material.community_id || edition.eid === banlistLocator(cid)) continue;
        if (
          v2 && (edition.eid === everyoneId ||
            (!edition.marked && legacyChannelSet && !legacyChannelSet.has(edition.eid)))
        ) continue;
        if (v2 || (edition.marked && isCustomRecord(body) && body.private === true && "sealed" in body)) {
          const channel = parsing.channel(edition);
          if (channel?.deleted) {
            c.channel = { channel_id: edition.eid, name: "", private: channel.private, deleted: true };
          } else if (channel?.form === "sealed") {
            const details = parsing.openChannel(channel);
            c.channel = {
              ...(details?.fields ?? {}),
              channel_id: edition.eid,
              private: true,
              deleted: false,
              name: details?.name ?? "",
              topic: details?.topic,
              position: details?.position,
              category: details?.category,
              view: details?.view,
              creator: details?.creator,
              public_until: details?.publicUntil,
              sealedEpoch: channel.epoch.toString(),
              metadataReadable: details !== undefined,
            };
          } else if (channel?.form === "plain") {
            const details = channel.details!;
            c.channel = {
              ...details.fields,
              channel_id: edition.eid,
              private: channel.private,
              deleted: false,
              name: details.name,
              topic: details.topic,
              position: details.position,
              category: details.category,
              view: details.view,
              creator: undefined,
              public_until: undefined,
            };
          }
          break;
        }
        if (!isCustomRecord(body)) {
          if (!v2) continue;
          break;
        }
        // A deletion document is terminal even without display metadata.
        if (body.deleted !== true && (typeof body.name !== "string" || !body.name || overNameCap(body.name))) {
          if (!v2) continue;
          break;
        }
        c.channel = body.deleted === true
          ? { channel_id: edition.eid, name: "", private: false, deleted: true }
          : foldChannelEdition(body, edition.eid);
        if (!c.channel) continue;
        break;
      case VSK.BANLIST:
        if (edition.eid !== banlistLocator(cid) || !Array.isArray(body)) continue;
        if (v2) {
          const ids = body.map(readRosterId);
          if (ids.some((id) => id === undefined)) continue;
          c.values = ids as string[];
        } else {
          if (!body.every(isKey)) continue;
          c.values = body;
        }
        break;
      case VSK.SIGNALS: {
        // Only known signal ids have a coordinate, so unknown ones stay invisible.
        if (edition.eid !== pauseLocator || !isCustomRecord(body) || typeof body.paused !== "boolean") continue;
        const until = body.until;
        if (
          until !== undefined &&
          (typeof until !== "number" || !Number.isSafeInteger(until) || until <= 0 ||
            until > edition.source.rumor.created_at + MAX_PAUSE_SECONDS)
        ) continue;
        c.signal = { paused: body.paused, ...(until !== undefined ? { until } : {}) };
        break;
      }
      case VSK.INVITE_REGISTRY:
        if (
          edition.eid !== inviteLinksLocator(cid, edition.author) ||
          !Array.isArray(body) || !body.every(isStringValue)
        ) continue;
        c.values = body;
        break;
      default:
        if (edition.vsk >= VSK.ACL) incomplete = true;
        continue;
    }
    c.pin = edition.vac;
    const identity = entityKey(edition) + ":" + historyKey(c) + ":" + edition.author;
    // A re-wrap changes neither authority nor identity. Pick its retained seal
    // canonically so delivery order cannot choose the compaction source.
    const duplicate = retained.get(identity);
    if (
      !duplicate || (edition.source.seal && !duplicate.edition.source.seal) ||
      (!!edition.source.seal === !!duplicate.edition.source.seal &&
        edition.source.wrapId < duplicate.edition.source.wrapId)
    ) retained.set(identity, c);
  }
  const candidates = [...retained.values()].sort((a, b) =>
    entityKey(a.edition).localeCompare(entityKey(b.edition)) || candidateOrder(a, b)
  );
  const grantCandidates = candidates.filter((c) => c.grant);
  const knownRoles = new Set(candidates.filter((c) => c.role && !c.legacyLink).map((c) => c.edition.eid));
  const needsPin = (c: Candidate): boolean =>
    !v2 ||
    c.edition.vsk === VSK.METADATA || c.edition.vsk === VSK.CHANNEL || c.edition.vsk === VSK.CATEGORY ||
    c.edition.vsk === VSK.PINS || c.edition.vsk === VSK.BANLIST || c.edition.vsk === VSK.WRITERS ||
    c.edition.vsk === VSK.SIGNALS || (!!c.grant && !c.grant.role_ids.some((rid) => knownRoles.has(rid)));
  const tenures = candidates.filter((c) => c.tenure);
  const applicableTenures = new Map<Candidate, Candidate[]>();
  for (const c of candidates) {
    if (c.edition.author === owner || c.legacyLink) continue;
    if (v2 && c.edition.marked) {
      applicableTenures.set(
        c,
        tenures.filter((t) =>
          t.tenure!.member === c.edition.author &&
          t.tenure!.entries.some((entry) => entry.heads.includes(c.edition.selfHash))
        ),
      );
    }
    if (v2) continue; // the settled Grant, not raw sibling history, resolves a v2 citation
    if (c.pin) {
      c.pins = grantCandidates.filter((g) =>
        g.grant!.member === c.edition.author &&
        g.edition.eid === grantId(c.edition.author) &&
        g.edition.eid === c.pin![0] && String(g.edition.version) === c.pin![1] &&
        g.edition.selfHash === c.pin![2]
      );
    }
    if (
      !c.pins.length && c.pin && c.pin[0] === grantId(c.edition.author) &&
      !grantCandidates.some((g) => g.edition.eid === c.pin![0] && String(g.edition.version) === c.pin![1])
    ) {
      // A compacted plane keeps only Grant heads: a citation of a superseded Grant version that is no longer held is
      // answered by the author's later retained Grants, as Armada does. Current standing still decides authority.
      c.pins = grantCandidates.filter((g) =>
        g.grant!.member === c.edition.author && g.edition.eid === c.pin![0] &&
        compareVersion(g.edition.version, c.pin![1]) > 0
      );
    }
    if (!c.pins.length) {
      note({
        eid: c.pin?.[0] ?? grantId(c.edition.author),
        version: c.pin ? parseEditionVersion(c.pin[1]) : undefined,
        hash: c.pin?.[2],
        actor: c.edition.author,
        reason: c.pin && grantCandidates.some((g) =>
            g.edition.eid === c.pin![0] && String(g.edition.version) === c.pin![1]
          )
          ? "pin-mismatch"
          : "missing-pin",
      });
    }
  }

  const nodes = new Map<string, ResolutionNode>();
  for (const c of candidates) {
    const key = entityKey(c.edition);
    const node = nodes.get(key) ?? { candidates: [], historical: false };
    node.candidates.push(c);
    nodes.set(key, node);
    if (c.grant || (c.role && !c.legacyLink)) nodes.set(historyKey(c), { candidates: [c], historical: true });
  }
  const graph = new Map([...nodes.keys()].sort().map((key) => [key, new Set<string>()]));
  const candidateDeps = new Map<string, Map<Candidate, Set<string>>>();
  const banKey = "entity:" + VSK.BANLIST + ":" + banlistLocator(cid);
  const ownerHeads = new Map<string, Edition>();
  for (const [key, node] of nodes) {
    if (node.historical) continue;
    const head = headCandidates(
      node.candidates.filter((c) => c.edition.author === owner && !c.legacyLink).map((c) => c.edition),
    )[0];
    if (head) ownerHeads.set(key, head);
  }
  const canCompete = (c: Candidate): boolean => {
    if (c.channel?.deleted || c.category?.deleted || (v2 && c.role?.deleted) || c.sync || c.writers) return true;
    const head = ownerHeads.get(entityKey(c.edition));
    // CORD-04 §1: authority first, so at the owner's version only the owner's own lowest-id edition competes.
    return !head || compareVersion(c.edition.version, head.version) > 0 ||
      (c.edition.version === head.version && c.edition.author === owner && c.edition.rumorId <= head.rumorId);
  };
  // A lower staff edition can be the required link to a higher owner edition.
  // Verify that link with its own dependencies instead of discarding it merely
  // because it cannot win the entity's current-head competition.
  const extended = new Set(
    candidates.filter((c) => c.edition.prev !== undefined).map((c) =>
      entityKey(c.edition) + ":" + String(BigInt(c.edition.version) - 1n) + ":" + c.edition.prev
    ),
  );
  const supportsChain = (c: Candidate): boolean => {
    const floor = continuity?.heads.get(c.edition.eid);
    return c.edition.version === 1 || floor?.hash === c.edition.selfHash ||
      extended.has(entityKey(c.edition) + ":" + String(c.edition.version) + ":" + c.edition.selfHash);
  };
  const bans = candidates.filter((c) =>
    c.edition.vsk === VSK.BANLIST && canCompete(c) &&
    (v2 || c.edition.author === owner || c.pins.length > 0)
  );
  const memberGrants = new Map<string, Candidate[]>();
  for (const c of grantCandidates) {
    const list = memberGrants.get(c.grant!.member) ?? [];
    list.push(c);
    memberGrants.set(c.grant!.member, list);
  }
  const currentGrantKey = (member: string) => "entity:" + VSK.GRANT + ":" + grantId(member);
  const roleKey = (role: string) => "entity:" + VSK.ROLE + ":" + role;
  // Conservative rank/bit bounds over possible current Role heads. A held Role
  // supplying neither the required bit nor the minimum rank is not a support
  // edge: editing that unrelated lower Role must not create a false self-cycle.
  type Rank = number | string;
  const last = 0xffffffff;
  const higher = (a: Rank, b: Rank): Rank => compareRanks(a, b) < 0 ? a : b;
  const lower = (a: Rank, b: Rank): Rank => compareRanks(a, b) > 0 ? a : b;
  const roleRank = (r?: Role): Rank => r?.rank ?? r?.position ?? last;
  const bounds = new Map<string, { min: Rank; max: Rank; bits: bigint }>();
  for (const [key, node] of nodes) {
    if (node.historical || !node.candidates[0].role) continue;
    const choices = node.candidates.filter((c) => canCompete(c) && !c.legacyLink).map((c) => c.role!);
    const positions = choices.map((r) => r.deleted ? last : roleRank(r));
    bounds.set(node.candidates[0].edition.eid, {
      min: positions.reduce(higher, last),
      max: ownerHeads.has(key) ? positions.reduce(lower, 0) : last,
      bits: choices.reduce((bits, r) => bits | (r.deleted ? 0n : BigInt(r.permissions)), 0n),
    });
  }
  const requiredBit = (c: Candidate): bigint => {
    switch (c.edition.vsk) {
      case VSK.ROLE:
      case VSK.ROLE_V2:
      case VSK.GRANT:
      case VSK.TENURE:
        return PERM.MANAGE_ROLES;
      case VSK.PINS:
        return PERM.PIN_MESSAGES;
      case VSK.METADATA:
        return PERM.MANAGE_METADATA;
      case VSK.CHANNEL:
      case VSK.SIGNALS:
      case VSK.CATEGORY:
      case VSK.WRITERS:
        return PERM.MANAGE_CHANNELS;
      case VSK.BANLIST:
        return PERM.BAN;
      case VSK.INVITE_REGISTRY:
        return PERM.CREATE_INVITE;
      default:
        return 0n;
    }
  };
  const isSelfRemoval = (c: Candidate): boolean =>
    !v2 && !!c.grant &&
    c.grant.member === c.edition.author && c.grant.role_ids.length === 0 &&
    c.pins.some((p) =>
      BigInt(c.edition.version) === BigInt(p.edition.version) + 1n && c.edition.prev === p.edition.selfHash
    );
  const isVerifiedRoleFloor = (c: Candidate): boolean => {
    const floor = continuity?.heads.get(c.edition.eid);
    return !!floor && floor.vsk === c.edition.vsk && floor.version === c.edition.version &&
      floor.hash === c.edition.selfHash && floor.edition.author === c.edition.author &&
      floor.edition.rumor.id === c.edition.rumorId;
  };
  const syncPair = (c: Candidate): [ChannelSyncEdition, Candidate | undefined] => {
    const e = c.edition;
    const preceding = nodes.get(entityKey(e))?.candidates.find((p) =>
      p.sync && p.edition.selfHash === e.prev && BigInt(p.edition.version) + 1n === BigInt(e.version)
    );
    return [asSync(c), preceding];
  };
  const witnessBits = (c: Candidate): bigint => {
    let bits = requiredBit(c);
    if (!v2) return bits;
    if (c.role) bits |= BigInt(c.role.permissions);
    if (c.everyone) bits |= BigInt(c.everyone.permissions);
    if (c.tenure) { for (const entry of c.tenure.entries) bits |= entry.permissions; }
    if (c.acl) bits |= PERM.MANAGE_ROLES | c.acl.allow | c.acl.deny;
    if (c.sync) {
      bits |= PERM.MANAGE_ROLES;
      const scopes = new Set([c.sync.channel, c.sync.sync, syncPair(c)[1]?.sync?.sync]);
      for (const entry of candidates) {
        if (entry.acl && scopes.has(entry.acl.scope)) bits |= entry.acl.allow | entry.acl.deny;
      }
    }
    return bits;
  };
  const asSync = (c: Candidate): ChannelSyncEdition => ({
    edition: {
      vsk: c.edition.vsk,
      eid: c.edition.eid,
      version: c.edition.version,
      hash: c.edition.selfHash,
      prevHash: c.edition.prev,
      marked: c.edition.marked,
    },
    document: c.sync!,
  });
  for (const [key, node] of nodes) {
    const perCandidate = new Map<Candidate, Set<string>>();
    // Intrinsic latest owner anchors cannot be displaced by a lower edition.
    for (const c of node.candidates) {
      const deps = new Set<string>();
      const add = (dep: string): void => {
        if (nodes.has(dep)) deps.add(dep);
      };
      const addRoles = (grants: Candidate[], required?: bigint): void => {
        for (const g of grants) {
          for (const rid of g.grant!.role_ids) {
            const bound = bounds.get(rid);
            if (!bound) continue;
            const otherMaximum = g.grant!.role_ids.filter((r) => r !== rid)
              .reduce<Rank>((position, r) => higher(position, bounds.get(r)?.max ?? last), last);
            if (
              required === undefined || compareRanks(bound.min, otherMaximum) <= 0 || (bound.bits & required) !== 0n
            ) {
              add(roleKey(rid));
            }
          }
        }
      };
      if (
        c.edition.author !== owner && !c.legacyLink && (v2 || c.pins.length > 0) &&
        (node.historical || canCompete(c) || supportsChain(c))
      ) {
        for (const pin of c.pins) add(historyKey(pin));
        addRoles(c.pins, node.historical ? PERM.MANAGE_ROLES : requiredBit(c));
        if (c.role && !v2) {
          // CORD-04 §§3, 5: an edit cannot supply its own target-rank witness.
          for (const prior of nodes.get(entityKey(c.edition))!.candidates) {
            if (
              prior.role && prior.edition.eid === c.edition.eid &&
              BigInt(prior.edition.version) === BigInt(c.edition.version) - 1n &&
              prior.edition.selfHash === c.edition.prev
            ) {
              add(historyKey(prior));
            }
          }
          if (
            c.edition.version !== 1 && !isVerifiedRoleFloor(c) &&
            !nodes.get(entityKey(c.edition))!.candidates.some((prior) =>
              prior.role && prior.edition.eid === c.edition.eid &&
              BigInt(prior.edition.version) === BigInt(c.edition.version) - 1n &&
              prior.edition.selfHash === c.edition.prev
            )
          ) {
            note({
              eid: c.edition.eid,
              version: stepVersion(c.edition.version, -1),
              hash: c.edition.prev,
              reason: "chain-gap",
            });
          }
        }
        if (c.grant) {
          addRoles([c]);
          // The target standing immediately before this transition, rather
          // than the self-referential post-grant rank.
          const earlier = (memberGrants.get(c.grant.member) ?? []).filter((g) =>
            compareVersion(g.edition.version, c.edition.version) < 0 ||
            (g.edition.author === owner && g.edition.version === c.edition.version)
          );
          for (const g of earlier) add(historyKey(g));
          addRoles(earlier, 0n);
        }
        if (!node.historical && (c.grant || c.role)) add(historyKey(c));
        // Role certificates call currentEligible too, so they must wait for
        // exactly the same current actor support and ban exclusion as heads.
        // Historical Grant provenance continues to use its separate pin predicate.
        if (v2 || !node.historical || c.role) {
          if (!isSelfRemoval(c)) {
            add(currentGrantKey(c.edition.author));
            addRoles(memberGrants.get(c.edition.author) ?? [], witnessBits(c));
          }
          if (bans.some((ban) => ban.values!.includes(c.edition.author))) add(banKey);
          if (c.edition.vsk === VSK.BANLIST) {
            for (const target of c.values!) {
              if (target === owner) continue;
              add(currentGrantKey(target));
              addRoles(memberGrants.get(target) ?? [], 0n);
            }
          }
        }
        if (v2) {
          for (const t of applicableTenures.get(c) ?? []) add(entityKey(t.edition));
          if (
            c.edition.vsk === VSK.METADATA || c.edition.vsk === VSK.CHANNEL || c.edition.vsk === VSK.CATEGORY ||
            c.edition.vsk === VSK.PINS || c.edition.vsk === VSK.WRITERS
          ) add(everyoneKey);
        }
      }
      if (c.acl && c.acl.target.kind !== "everyone") {
        const target = c.acl.target;
        if (target.kind === "role") add(roleKey(target.id));
        else {
          add(currentGrantKey(target.id));
          addRoles(memberGrants.get(target.id) ?? []);
          if (bans.some((ban) => ban.values!.includes(target.id))) add(banKey);
        }
      }
      if (c.sync) {
        const scopes = new Set([c.sync.channel, c.sync.sync, syncPair(c)[1]?.sync?.sync]);
        for (const acl of candidates) if (acl.acl && scopes.has(acl.acl.scope)) add(entityKey(acl.edition));
      }
      perCandidate.set(c, deps);
      for (const dep of deps) graph.get(key)!.add(dep);
    }
    candidateDeps.set(key, perCandidate);
  }

  const roles = new Map<string, Role>();
  const grants = new Map<string, string[]>();
  const banlist = new Set<string>();
  const bannedAt = new Map<string, number>();
  const selected = new Map<string, Candidate>();
  const historical = new Set<Candidate>();
  const verifiedRoles = new Set<Candidate>();
  for (const c of grantCandidates) {
    if (
      continuity?.grantHistory.get(c.edition.eid)?.some((entry) =>
        entry.version === c.edition.version && entry.hash === c.edition.selfHash &&
        entry.edition.rumor.id === c.edition.rumorId && entry.edition.author === c.edition.author
      )
    ) historical.add(c);
  }
  const suspended = new Set<string>();
  const removals = new Map<string, VerifiedControlHead>();
  const appliedDocuments = new Map<string, Candidate>();
  const writerLedgers = new Map<string, WritersLedgerState>();
  const compactionSupport = new Map<string, VerifiedControlHead>();
  const policyGaps = new Set<string>();
  const overwritesFor = (scope: string): ChannelOverwrite[] | undefined => {
    if (policyGaps.has(scope)) return undefined;
    return [...selected.values()].flatMap((c) =>
      c.acl?.scope === scope && !suspended.has(c.edition.eid) ? [c.acl] : []
    );
  };
  const everyonePermissions = (): bigint => {
    const current = selected.get(everyoneKey)?.everyone;
    return current && !suspended.has(everyoneId) ? BigInt(current.permissions) : 0n;
  };
  const standing = (member: string) => resolveStanding(member, owner, roles, grants, everyonePermissions());
  const rankOfStanding = (s: ReturnType<typeof standing>): Rank => s.rank ?? s.position;
  const sealsFor = (c: Candidate): TenureEntry[] =>
    (applicableTenures.get(c) ?? []).flatMap((t) =>
      selected.get(entityKey(t.edition)) === t && !suspended.has(t.edition.eid)
        ? t.tenure!.entries.filter((entry) => entry.heads.includes(c.edition.selfHash))
        : []
    );
  const roleSupport = (
    c: Candidate,
    target: Rank,
    seals: readonly TenureEntry[],
  ): { rank: Rank; bits: bigint } => {
    if (c.edition.author === owner) return { rank: 0, bits: (1n << 64n) - 1n };
    let rank: Rank = last;
    let bits = 0n;
    if (!banlist.has(c.edition.author)) {
      for (const id of grants.get(c.edition.author) ?? []) {
        const role = roles.get(id);
        const value = roleRank(role);
        if (!role || role.deleted || compareRanks(value, target) >= 0) continue;
        rank = higher(rank, value);
        bits |= BigInt(role.permissions);
      }
    }
    for (const entry of seals) {
      if (compareRanks(entry.rank, target) >= 0) continue;
      rank = higher(rank, entry.rank);
      bits |= entry.permissions;
    }
    return { rank, bits };
  };
  const confirmedPin = (c: Candidate, seals: readonly TenureEntry[]): boolean => {
    if (seals.length || c.edition.author === owner || c.edition.vsk === VSK.ACL || c.edition.vsk === VSK.CHANNEL_SYNC) {
      return true;
    }
    if (!c.pin && !needsPin(c)) return true;
    const eid = grantId(c.edition.author);
    if (c.pin && c.pin[0] !== eid) return false;
    const actorGrant = selected.get(currentGrantKey(c.edition.author))?.edition;
    const stated = c.pin && BigInt(c.pin[1]);
    if (actorGrant && stated !== undefined && !suspended.has(eid)) {
      const actual = BigInt(actorGrant.version);
      if (actual > stated || (actual === stated && c.pin![2] === actorGrant.selfHash)) return true;
    }
    const exact = actorGrant && stated !== undefined && BigInt(actorGrant.version) === stated;
    note({
      eid,
      actor: c.edition.author,
      version: c.pin ? parseEditionVersion(c.pin[1]) : undefined,
      hash: c.pin?.[2],
      reason: exact ? "pin-mismatch" : "missing-pin",
    });
    return false;
  };
  const pinnedStanding = (c: Candidate) => {
    const pin = c.pins.find((p) => historical.has(p));
    return pin
      ? resolveStanding(c.edition.author, owner, roles, new Map([[c.edition.author, pin.grant!.role_ids]]))
      : undefined;
  };
  const predecessor = (c: Candidate): Candidate | undefined => {
    const prior = (memberGrants.get(c.grant!.member) ?? []).filter((g) =>
      historical.has(g) && compareVersion(g.edition.version, c.edition.version) < 0
    );
    const head = headCandidates(prior.map((g) => g.edition))[0];
    return prior.find((g) => g.edition === head);
  };
  const targetChainReady = (prior: Candidate[]): boolean => {
    if (!prior.length) return true;
    const head = headCandidates(prior.map((g) => g.edition))[0];
    const floor = continuity?.heads.get(head.eid);
    if (
      continuity?.suspended.has(head.eid) &&
      continuity.pending.some((missing) =>
        missing.reason === "chain-gap" && missing.eid === head.eid &&
        !prior.some((g) => g.edition.version === missing.version && g.edition.selfHash === missing.hash)
      )
    ) return false;
    const anchor = floor && compareVersion(floor.version, head.version) <= 0
      ? prior.find((g) => g.edition.selfHash === floor.hash && g.edition.version === floor.version)
      : prior.filter((g) => g.edition.version === 1).sort(candidateOrder)[0];
    // Fresh compacted owner-rooted Grants may bootstrap; retained floors cannot.
    if (!anchor) return !floor || compareVersion(floor.version, head.version) > 0;
    const linked = new Set([anchor]);
    for (const g of [...prior].sort(candidateOrder)) {
      if (g.edition.version === anchor.edition.version && g.edition.prev === anchor.edition.prev) linked.add(g);
      if (
        [...linked].some((p) =>
          BigInt(g.edition.version) === BigInt(p.edition.version) + 1n && g.edition.prev === p.edition.selfHash
        )
      ) {
        linked.add(g);
      }
    }
    return [...linked].some((g) => g.edition === head);
  };
  const grantRank = (c: Candidate, s: ReturnType<typeof standing>): boolean => {
    if (
      !c.grant!.role_ids.every((rid) => {
        const role = roles.get(rid);
        return !!role && !role.deleted && compareRanks(roleRank(role), rankOfStanding(s)) > 0;
      })
    ) return false;
    if (c.grant!.member === c.edition.author) return true;
    const targetCandidates = (memberGrants.get(c.grant!.member) ?? []).filter((g) =>
      historical.has(g) && (compareVersion(g.edition.version, c.edition.version) < 0 ||
        (g.edition.author === owner && g.edition.version === c.edition.version))
    );
    const targetHead = headCandidates(targetCandidates.map((g) => g.edition))[0];
    const prior = targetCandidates.find((g) => g.edition === targetHead);
    if (
      !targetSupportReady(
        targetChainReady(targetCandidates) && (c.edition.version === 1 ||
          (!!prior && BigInt(prior.edition.version) === BigInt(c.edition.version) - 1n &&
            prior.edition.selfHash === c.edition.prev)),
        prior?.grant?.role_ids,
        (rid) => roles.has(rid) && !suspended.has(rid),
      )
    ) return false;
    const target = prior
      ? resolveStanding(c.grant!.member, owner, roles, new Map([[c.grant!.member, prior.grant!.role_ids]]))
      : resolveStanding(c.grant!.member, owner, roles, new Map());
    return compareRanks(rankOfStanding(s), rankOfStanding(target)) < 0;
  };
  const modernTargetRank = (c: Candidate, eligible: Set<Candidate>): Rank => {
    const e = c.edition;
    const same = nodes.get(entityKey(e))!.candidates;
    let rank: Rank = c.role ? roleRank(c.role) : last;
    const grantRank = (g: Candidate): Rank =>
      g.grant!.role_ids.reduce<Rank>((min, id) => higher(min, roleRank(roles.get(id))), last);
    const claim = (p: Candidate): Rank => p.role ? roleRank(p.role) : p.grant ? grantRank(p) : last;
    if (c.grant) rank = grantRank(c);
    // CORD-04 §3: check the newest admitted earlier version independently of the chosen link.
    const prior = same.filter((p) =>
      (eligible.has(p) || (p.edition.author === owner && !p.legacyLink)) &&
      compareVersion(p.edition.version, e.version) < 0
    );
    const previousVersion = prior.reduce<EditionVersion>(
      (version, p) => compareVersion(version, p.edition.version) < 0 ? p.edition.version : version,
      0,
    );
    for (const p of prior) if (p.edition.version === previousVersion) rank = higher(rank, claim(p));
    let predecessor = e.prev;
    for (let version = BigInt(e.version) - 1n; predecessor && version > 0n; version--) {
      const links = same.filter((p) => BigInt(p.edition.version) === version && p.edition.selfHash === predecessor);
      if (!links.length) break;
      for (const p of links) if (!p.legacyLink) rank = higher(rank, claim(p));
      if (links.some((p) => eligible.has(p) || p.legacyLink)) break;
      predecessor = links[0].edition.prev;
    }
    if (c.role?.deleted) {
      for (const p of same) {
        if (
          compareVersion(p.edition.version, e.version) >= 0 &&
          (eligible.has(p) || (p.edition.author === owner && !p.legacyLink))
        ) rank = higher(rank, claim(p));
      }
    }
    return rank;
  };
  const modernEligible = (c: Candidate, stricterRank?: Rank): boolean => {
    if (c.legacyLink) return false;
    const own = c.edition.author === owner;
    if (c.grant?.member === owner) return own && !c.grant.role_ids.includes(everyoneId);
    if (c.grant && c.grant.member === c.edition.author) return false;
    const seals = sealsFor(c);
    if ((!seals.length && banlist.has(c.edition.author)) || !confirmedPin(c, seals)) return false;
    if (c.tenure) {
      return c.tenure.entries.every((entry) =>
        hasPerm(roleSupport(c, entry.rank, seals).bits, entry.permissions | PERM.MANAGE_ROLES)
      );
    }
    if (c.acl || c.sync) {
      const roster: ChannelAuthorityRoster = {
        owner,
        banned: banlist,
        roleRank: (id) => suspended.has(id) || roles.get(id)?.deleted ? undefined : roles.get(id)?.rank,
        memberRank: (id) =>
          suspended.has(grantId(id)) || (grants.get(id) ?? []).some((role) => suspended.has(role))
            ? undefined
            : standing(id).rank ?? null,
      };
      const evidence: ChannelAuthorityEvidence = {
        signer: c.edition.author,
        hash: c.edition.selfHash,
        roles: (grants.get(c.edition.author) ?? []).flatMap((id) => {
          const role = roles.get(id);
          return role?.rank && !role.deleted ? [{ rank: role.rank, permissions: BigInt(role.permissions) }] : [];
        }),
        tenure: seals,
      };
      if (c.acl) return authorizeChannelOverwrite(c.acl, evidence, roster);
      const [head, predecessor] = syncPair(c);
      const result = judgeChannelSync(head, predecessor && asSync(predecessor), overwritesFor, evidence, roster);
      if (result === "pending") {
        policyGaps.add(c.sync!.channel);
        incomplete = true;
        if (c.edition.prev && !predecessor) {
          note({
            eid: c.edition.eid,
            version: stepVersion(c.edition.version, -1),
            hash: c.edition.prev,
            reason: "chain-gap",
          });
        }
      }
      return result === "admitted";
    }
    if (c.role || c.grant || c.everyone) {
      const touched = stricterRank ?? modernTargetRank(c, c.role ? verifiedRoles : historical);
      const support = roleSupport(c, touched, seals);
      const carried = c.role ? BigInt(c.role.permissions) : c.everyone ? BigInt(c.everyone.permissions) : 0n;
      return hasPerm(support.bits, PERM.MANAGE_ROLES | carried);
    }
    if (own) return true;
    const support = roleSupport(c, last, seals);
    const defaults = c.edition.vsk === VSK.BANLIST ? 0n : everyonePermissions();
    const bit = requiredBit(c);
    return bit !== 0n && hasPerm(support.bits | defaults, bit);
  };
  const currentEligible = (c: Candidate): boolean => {
    if (v2) return modernEligible(c);
    if (c.acl || c.sync || c.writers || c.edition.vsk === VSK.CATEGORY) {
      // Marked kinds can exist before activation (e.g. an owner staged migration).
      // A legacy reader only applies owner-authored staging, not v2 authority.
      return c.edition.author === owner && modernEligible(c);
    }
    if (c.edition.author === owner) return true;
    if (banlist.has(c.edition.author) || !c.pins.some((p) => historical.has(p))) return false;
    if (isSelfRemoval(c)) {
      const prior = predecessor(c);
      const s = pinnedStanding(c);
      return !!prior && c.pins.includes(prior) && c.edition.prev === prior.edition.selfHash &&
        historical.has(c) && !!s && hasPerm(s.permissions, PERM.MANAGE_ROLES);
    }
    const s = standing(c.edition.author);
    switch (c.edition.vsk) {
      case VSK.ROLE:
        return hasPerm(s.permissions, PERM.MANAGE_ROLES) && compareRanks(roleRank(c.role), rankOfStanding(s)) > 0 &&
          // A restored exact verified floor already carries the prior transition's
          // proof. Recheck current actor rank/bits; newly received edits need a predecessor.
          (c.edition.version === 1 || isVerifiedRoleFloor(c) ||
            nodes.get(entityKey(c.edition))!.candidates.some((prior) =>
              verifiedRoles.has(prior) && prior.edition.eid === c.edition.eid &&
              BigInt(prior.edition.version) === BigInt(c.edition.version) - 1n &&
              prior.edition.selfHash === c.edition.prev &&
              compareRanks(roleRank(prior.role), rankOfStanding(s)) > 0
            ));
      case VSK.GRANT:
        return historical.has(c) && hasPerm(s.permissions, PERM.MANAGE_ROLES) && grantRank(c, s);
      case VSK.PINS:
        return hasPerm(s.permissions, PERM.PIN_MESSAGES);
      case VSK.METADATA:
        return hasPerm(s.permissions, PERM.MANAGE_METADATA);
      case VSK.CHANNEL:
      case VSK.SIGNALS:
        return hasPerm(s.permissions, PERM.MANAGE_CHANNELS);
      case VSK.BANLIST:
        return hasPerm(s.permissions, PERM.BAN);
      case VSK.INVITE_REGISTRY:
        return hasPerm(s.permissions, PERM.CREATE_INVITE);
      default:
        return false;
    }
  };
  // CORD-04 §1: equal-version siblings resolve by authority (owner, then the lower position), then the lower rumor id.
  const strictRanks = new Map<Edition, Rank>();
  const rankOf = (e: Edition): Rank => {
    if (!v2) return rankOfStanding(standing(e.author));
    const entry = nodes.get(entityKey(e))?.candidates.find((c) => c.edition === e);
    return entry
      ? roleSupport(entry, strictRanks.get(e) ?? last, sealsFor(entry)).rank
      : rankOfStanding(standing(e.author));
  };
  const authorityHead = (editions: Edition[]): Edition | undefined => {
    let head: Edition | undefined;
    for (const e of editions) {
      if (
        !head || compareVersion(e.version, head.version) > 0 ||
        (e.version === head.version &&
          (compareRanks(rankOf(e), rankOf(head)) || e.rumorId.localeCompare(head.rumorId)) < 0)
      ) head = e;
    }
    return head;
  };
  let controlAddress: string | undefined;
  for (const component of dependencyComponents(graph)) {
    const internal = new Set(component);
    for (const key of component) {
      const node = nodes.get(key)!;
      const eligible: Candidate[] = [];
      for (const c of node.candidates) {
        if (!node.historical && c.edition.author !== owner && !canCompete(c) && !supportsChain(c)) continue;
        if ([...candidateDeps.get(key)!.get(c)!].some((dep) => internal.has(dep))) {
          note({
            eid: c.edition.eid,
            version: c.edition.version,
            hash: c.edition.selfHash,
            actor: c.edition.author,
            reason: "support-cycle",
          });
          continue;
        }
        if (node.historical) {
          if (c.role) {
            if (currentEligible(c)) verifiedRoles.add(c);
          } else {
            const s = pinnedStanding(c);
            if (
              v2
                ? modernEligible(c)
                : c.edition.author === owner || (s && hasPerm(s.permissions, PERM.MANAGE_ROLES) && grantRank(c, s))
            ) {
              historical.add(c);
            }
          }
        } else if (currentEligible(c)) eligible.push(c);
      }
      if (node.historical) continue;
      if (v2) {
        const ranks = new Map<EditionVersion, Rank>();
        for (const c of eligible) {
          if (!c.role && !c.grant) continue;
          const touched = modernTargetRank(c, c.role ? verifiedRoles : historical);
          ranks.set(c.edition.version, higher(touched, ranks.get(c.edition.version) ?? last));
        }
        for (let i = eligible.length - 1; i >= 0; i--) {
          const c = eligible[i];
          const touched = ranks.get(c.edition.version);
          if (touched !== undefined) {
            if (!modernEligible(c, touched)) eligible.splice(i, 1);
            else strictRanks.set(c.edition, touched);
          }
        }
      }
      if (node.candidates[0].writers) {
        const entries = node.candidates.filter((c) => c.writers);
        const channel = entries[0].writers!.channelId;
        const address = controlAddress ??= controlKeyFor(material).pk;
        const ledger = foldWritersLedger(entries.map((c) => c.writers!), {
          nowMs,
          authorize: (edition) => eligible.some((entry) => entry.writers === edition),
          floor: continuity?.writerLedgers?.get(channel),
          isCompacted: (edition) =>
            material.root_epoch > 0 && edition.source.wrapAuthor === address &&
            eligible.some((next) =>
              next.writers?.source.wrapAuthor === address &&
              extendsWritersEdition(edition, next.writers)
            ),
          isVoided: (edition) =>
            banlist.has(edition.source.author) &&
            !entries.some((entry) => entry.writers === edition && sealsFor(entry).length),
        });
        if (ledger) writerLedgers.set(channel, ledger);
        const winner = ledger?.authorizedHead && eligible.find((c) => c.writers === ledger.authorizedHead);
        if (winner) selected.set(key, winner);
        if (!ledger?.authorizedHead && entries.length > 0) {
          policyGaps.add(channel);
          incomplete = true;
        }
        continue;
      }
      const deletions = eligible.filter((c) => c.channel?.deleted || c.category?.deleted || (v2 && c.role?.deleted));
      const head = deletions.length
        ? deletions.sort((a, b) =>
          compareVersion(b.edition.version, a.edition.version) || a.edition.rumorId.localeCompare(b.edition.rumorId)
        )[0].edition
        : authorityHead(eligible.map((c) => c.edition));
      let winner = eligible.find((c) => c.edition === head);
      const nodeEdition = node.candidates[0].edition;
      const floor = continuity?.heads.get(nodeEdition.eid);
      // CORD-04 §1: do not exchange a refused tracking head for an arbitrary
      // lower sibling. A real downgrade is justified by the served, signed floor,
      // complete held Roster evidence, and the exact admitted predecessor.
      if (
        v2 && floor && entityKey(nodeEdition) === entityKey({
            ...nodeEdition,
            vsk: floor.vsk,
          }) &&
        !(floor.vsk === VSK.ROLE && nodeEdition.vsk === VSK.ROLE) && !node.candidates[0].acl
      ) {
        const old = node.candidates.find((c) =>
          c.edition.rumorId === floor.edition.rumor.id &&
          c.edition.author === floor.edition.author && c.edition.selfHash === floor.hash
        );
        const banned = banlist.has(floor.edition.author) && (!old || !sealsFor(old).length);
        const floorAdmitted = old && eligible.includes(old);
        const eligibleOwnerAdvance = winner && winner.edition.author === owner &&
          (compareVersion(winner.edition.version, floor.version) > 0 ||
            (winner.edition.version === floor.version && winner.edition.rumorId < floor.edition.rumor.id));
        if (!banned && !floorAdmitted && !eligibleOwnerAdvance && floor.vsk !== VSK.ROLE) {
          const allRosterServed = [...(continuity?.heads.values() ?? [])].every((held) =>
            !(held.vsk === VSK.GRANT || held.vsk === VSK.ROLE_V2 || held.vsk === VSK.TENURE) ||
            isServed(held.edition)
          );
          const preceding = eligible.find((p) =>
            BigInt(p.edition.version) === BigInt(floor.version) - 1n && p.edition.selfHash === floor.prevHash &&
            (p.edition.author === owner || p.edition.version === 1 ||
              node.candidates.some((pp) =>
                isServed(pp.edition) && BigInt(pp.edition.version) + 1n === BigInt(p.edition.version) &&
                pp.edition.selfHash === p.edition.prev
              ))
          );
          if (old && isServed(old.edition) && allRosterServed && (preceding || floor.version === 1)) {
            winner = preceding;
          } else {
            suspended.add(floor.eid);
            if (old) selected.set(key, old);
            if (old?.sync) policyGaps.add(old.sync.channel);
            continue;
          }
        }
      }
      if (!winner) {
        if (
          node.candidates.some((c) =>
            pending.has(JSON.stringify({
              eid: c.edition.eid,
              version: c.edition.version,
              hash: c.edition.selfHash,
              actor: c.edition.author,
              reason: "support-cycle",
            }))
          )
        ) suspended.add(node.candidates[0].edition.eid);
        continue;
      }
      // Reconstruct tracking from an eligible genesis when complete history is
      // retained. A genuinely compacted fresh entity may bootstrap its head.
      let anchor = floor
        ? eligible.find((c) => c.edition.selfHash === floor.hash && c.edition.version === floor.version)
        : eligible.filter((c) => c.edition.version === 1).sort(candidateOrder)[0];
      if (
        !anchor && v2 && floor?.vsk === VSK.ROLE && winner.edition.vsk === VSK.ROLE_V2 &&
        BigInt(winner.edition.version) === BigInt(floor.version) + 1n && winner.edition.prev === floor.hash
      ) anchor = winner;
      if (anchor && !winner.channel?.deleted && !winner.category?.deleted && !(v2 && winner.role?.deleted)) {
        const linked = new Set([anchor]);
        const linkSources = v2
          ? node.candidates.filter((c) => !banlist.has(c.edition.author) || sealsFor(c).length)
          : eligible;
        for (const c of [...linkSources].sort(candidateOrder)) {
          if (c.edition.version === anchor.edition.version && c.edition.prev === anchor.edition.prev) linked.add(c);
          if (
            [...linked].some((p) =>
              BigInt(c.edition.version) === BigInt(p.edition.version) + 1n && c.edition.prev === p.edition.selfHash
            )
          ) {
            linked.add(c);
          }
        }
        const reachableHead = authorityHead([...linked].filter((c) => eligible.includes(c)).map((c) => c.edition));
        anchor = [...linked].find((c) => c.edition === reachableHead)!;
        const anchorVersion = anchor.edition.version;
        const higher = eligible.filter((c) => compareVersion(c.edition.version, anchorVersion) > 0);
        if (higher.length) {
          suspended.add(anchor.edition.eid);
          // Request the exact first missing predecessor on each authorized
          // higher path. Invalid or unauthorized orphans never reach here.
          for (const c of higher) {
            let missing = c;
            while (BigInt(missing.edition.version) > BigInt(anchor.edition.version) + 1n) {
              const predecessor = eligible.find((p) =>
                BigInt(p.edition.version) === BigInt(missing.edition.version) - 1n &&
                p.edition.selfHash === missing.edition.prev
              );
              if (!predecessor) break;
              missing = predecessor;
            }
            note({
              eid: c.edition.eid,
              version: stepVersion(missing.edition.version, -1),
              hash: missing.edition.prev,
              reason: "chain-gap",
            });
          }
        } else if (continuity?.suspended.has(anchor.edition.eid)) {
          // A recreated/truncated cache cannot silently clear a known gap.
          // Clear it only once the exact requested chain evidence is retained.
          for (
            const missing of continuity.pending.filter((p) => p.reason === "chain-gap" && p.eid === anchor!.edition.eid)
          ) {
            if (!eligible.some((c) => c.edition.version === missing.version && c.edition.selfHash === missing.hash)) {
              suspended.add(anchor.edition.eid);
              note(missing);
            }
          }
        }
        winner = anchor;
      }
      selected.set(key, winner);
      if (
        v2 && (winner.edition.vsk === VSK.METADATA || winner.edition.vsk === VSK.CHANNEL ||
          winner.edition.vsk === VSK.CATEGORY)
      ) {
        const hasValue = (candidate: Candidate) => !!(candidate.metadata || candidate.channel || candidate.category);
        if (hasValue(winner)) appliedDocuments.set(key, winner);
        else {
          let prev = winner.edition.prev;
          for (let version = BigInt(winner.edition.version) - 1n; prev && version > 0n; version--) {
            const parent = node.candidates.find((p) =>
              BigInt(p.edition.version) === version && p.edition.selfHash === prev
            );
            if (!parent) break;
            if (eligible.includes(parent) && hasValue(parent)) {
              appliedDocuments.set(key, parent);
              break;
            }
            prev = parent.edition.prev;
          }
        }
      }
      if (winner.acl && suspended.has(winner.edition.eid)) policyGaps.add(winner.acl.scope);
      if (winner.sync) {
        const precursor = syncPair(winner)[1];
        if (precursor) compactionSupport.set(precursor.edition.selfHash, verified(precursor));
        if (suspended.has(winner.edition.eid)) policyGaps.add(winner.sync.channel);
      }
      if (winner.role && !suspended.has(winner.edition.eid)) roles.set(winner.edition.eid, winner.role);
      if (winner.grant && !suspended.has(winner.edition.eid)) {
        grants.set(winner.grant.member, [...winner.grant.role_ids]);
        if (!winner.grant.role_ids.length) removals.set(winner.edition.eid, verified(winner));
      }
      if (winner.edition.vsk === VSK.BANLIST && !suspended.has(winner.edition.eid)) {
        const entitled = (candidate: Candidate, target: string): boolean => {
          if (target === owner) return false;
          const author = candidate.edition.author;
          const s = standing(author);
          if (s.isOwner) return true;
          const ready = targetSupportReady(
            // Only settled Grants and verified suspensions are rank evidence.
            // An unauthorized raw candidate cannot immunize an absent target.
            !suspended.has(grantId(target)),
            grants.get(target),
            (rid) => !suspended.has(rid) && (v2 || roles.has(rid)),
          );
          if (v2) {
            return ready &&
              hasPerm(roleSupport(candidate, rankOfStanding(standing(target)), sealsFor(candidate)).bits, PERM.BAN);
          }
          return ready && compareRanks(rankOfStanding(s), rankOfStanding(standing(target))) < 0;
        };
        // Walk the chain's versions upward carrying the standing list: an edition rewrites only the entries its author
        // may act on and the rest carry over, and an author the standing list bans cannot edit it.
        const byVersion = new Map<EditionVersion, Candidate[]>();
        for (const c of eligible) {
          if (c.edition.vsk !== VSK.BANLIST || compareVersion(c.edition.version, winner.edition.version) > 0) continue;
          byVersion.set(c.edition.version, [...(byVersion.get(c.edition.version) ?? []), c]);
        }
        let standingList = new Set<string>();
        let appliedBanlist: Candidate | undefined;
        for (const version of [...byVersion.keys()].sort(compareVersion)) {
          const group = byVersion.get(version)!.sort((a, b) =>
            compareRanks(rankOf(a.edition), rankOf(b.edition)) ||
            a.edition.rumorId.localeCompare(b.edition.rumorId)
          );
          const editor = version === winner.edition.version
            ? winner
            : group.find((c) => !standingList.has(c.edition.author) || (v2 && sealsFor(c).length));
          if (!editor || (standingList.has(editor.edition.author) && !(v2 && sealsFor(editor).length))) continue;
          const next = new Set(
            editor.values!.filter((target) => entitled(editor, target)).slice(0, v2 ? 500 : Infinity),
          );
          for (const target of next) {
            bannedAt.set(target, Math.max(bannedAt.get(target) ?? 0, editor.edition.source.rumor.created_at));
          }
          if (!v2) { for (const target of standingList) if (!entitled(editor, target)) next.add(target); }
          standingList = next;
          appliedBanlist = editor;
        }
        if (v2 && appliedBanlist) selected.set(key, appliedBanlist);
        for (const target of standingList) banlist.add(target);
      }
      if (winner.channel?.deleted) removals.set(winner.edition.eid, verified(winner));
    }
  }

  const heads = new Map<string, DecodedEvent>();
  const verifiedHeads = new Map<string, VerifiedControlHead>();
  const channels: ChannelMetadata[] = [];
  const inviteLinks = new Set<string>();
  let metadata: CommunityMetadata | undefined;
  let pause: CommunityPauseSignal | undefined;
  let everyone: EveryoneRole | undefined;
  let activation = v2 ? continuity?.activation : undefined;
  const displayRoles: Role[] = [];
  const displayGrants = new Map<string, string[]>();
  const categories: CategoryDocument[] = [];
  const channelOverwrites = new Map<string, ChannelOverwrite[]>();
  const channelSync = new Map<string, string>();
  const claims = new Map<string, number>();
  for (const c of selected.values()) claims.set(c.edition.eid, (claims.get(c.edition.eid) ?? 0) + 1);
  for (const [key, c] of [...selected].sort(([a], [b]) => a.localeCompare(b))) {
    if (
      (c.edition.vsk === VSK.CHANNEL || c.edition.vsk === VSK.CATEGORY) && (claims.get(c.edition.eid) ?? 0) > 1
    ) continue;
    if (v2 && c.grant && banlist.has(c.grant.member)) continue;
    heads.set(c.edition.eid, c.edition.source);
    verifiedHeads.set(c.edition.eid, verified(c));
    if (c.role) displayRoles.push(c.role);
    if (c.grant) displayGrants.set(c.grant.member, [...c.grant.role_ids]);
    if (c.everyone) {
      const origin = candidates.filter((entry) =>
        entry.everyone && entry.edition.author === owner && !entry.edition.prev
      ).sort(candidateOrder)[0];
      const legacy = origin ? origin.everyone!.legacy : activation ? activation.legacy : c.everyone.legacy;
      activation = { witness: verified(c), ...(legacy !== undefined ? { legacy } : {}) };
      everyone = { permissions: c.everyone.permissions, ...(legacy !== undefined ? { legacy } : {}) };
    }
    const applied = appliedDocuments.get(key) ?? c;
    if (applied.metadata) metadata = applied.metadata;
    if (c.signal) {
      pause = { ...c.signal, since: c.edition.source.rumor.created_at, by: c.edition.author };
    }
    if (applied.channel && !applied.channel.deleted) channels.push(applied.channel);
    if (applied.category) categories.push(applied.category);
    if (c.acl && !suspended.has(c.edition.eid)) {
      const entries = channelOverwrites.get(c.acl.scope) ?? [];
      entries.push(c.acl);
      channelOverwrites.set(c.acl.scope, entries);
    }
    if (c.sync?.sync && !suspended.has(c.edition.eid)) channelSync.set(c.sync.channel, c.sync.sync);
    if (c.edition.vsk === VSK.INVITE_REGISTRY) { for (const value of c.values!) inviteLinks.add(value); }
  }
  if (v2 && activation && !everyone) {
    suspended.add(everyoneId);
    incomplete = true;
    everyone = { permissions: "0", ...(activation.legacy !== undefined ? { legacy: activation.legacy } : {}) };
  }
  let projectedRoles = displayRoles.sort((a, b) => a.role_id.localeCompare(b.role_id));
  if (v2) {
    const excess = new Set(projectedRoles.filter((role) => !role.deleted).slice(MAX_ROLES).map((role) => role.role_id));
    projectedRoles = projectedRoles.filter((role) => !excess.has(role.role_id));
    for (const [member, ids] of displayGrants) {
      if (banlist.has(member)) displayGrants.delete(member);
      else displayGrants.set(member, ids.filter((id) => !excess.has(id)));
    }
  } else projectedRoles = projectedRoles.slice(0, MAX_ROLES);
  const grantHistory = new Map<string, VerifiedGrantEdition[]>();
  for (const c of [...historical].sort(candidateOrder)) {
    const history = grantHistory.get(c.edition.eid) ?? [];
    history.push({ ...verified(c), member: c.grant!.member, roleIds: [...c.grant!.role_ids] });
    grantHistory.set(c.edition.eid, history);
  }
  // Historical proof may survive a tracking caller's raw-store compaction.
  // It never reintroduces a current Grant or changes current enforcement here.
  if (previous?.communityId === material.community_id) {
    for (const [eid, history] of previous.grantHistory) {
      const current = grantHistory.get(eid) ?? [];
      for (const entry of history) {
        if (
          !current.some((e) =>
            e.hash === entry.hash && e.version === entry.version &&
            e.edition.rumor.id === entry.edition.rumor.id
          )
        ) current.push(entry);
      }
      grantHistory.set(
        eid,
        current.sort((a, b) =>
          compareVersion(a.version, b.version) ||
          a.edition.rumor.id.localeCompare(b.edition.rumor.id)
        ),
      );
    }
  }
  return {
    material,
    metadata,
    channels,
    // CORD-04 §2: only the 100 lowest role_ids among the authorized Roles fold, so unauthorized spam cannot evict one.
    roles: projectedRoles.sort((a, b) => compareRanks(roleRank(a), roleRank(b)) || a.role_id.localeCompare(b.role_id)),
    ...(everyone ? { everyone } : {}),
    ...(v2 || categories.length ? { categories: projectCategories(categories) } : {}),
    ...(v2 ? { channelOverwrites, channelSync, suspendedChannelPolicy: policyGaps } : {}),
    grants: new Map([...displayGrants].sort(([a], [b]) => a.localeCompare(b))),
    banlist,
    bannedAt,
    inviteLinks,
    members: new Set(),
    dissolved: false,
    ...(pause ? { pause } : {}),
    heads,
    controlVerification: {
      communityId: material.community_id,
      heads: verifiedHeads,
      grantHistory: new Map([...grantHistory].sort(([a], [b]) => a.localeCompare(b))),
      suspended,
      pending: [...pending.values()].sort((a, b) => JSON.stringify(a).localeCompare(JSON.stringify(b))),
      removals,
      ...(activation ? { activation } : {}),
      ...(incomplete ? { incomplete } : {}),
      ...(compactionSupport.size ? { compactionSupport: [...compactionSupport.values()] } : {}),
      ...(writerLedgers.size ? { writerLedgers } : {}),
    },
  };
}
