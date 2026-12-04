import { BehaviorSubject, type Observable } from "rxjs";
import { hexToBytes } from "@noble/hashes/utils.js";
import { CONTROL_KIND } from "../../helpers/control.ts";
import { channelGroupKey } from "../../helpers/crypto.ts";
import { isRumorExpired } from "../../helpers/expiration.ts";
import { JOIN_LEAVE_KIND, KICK_KIND, SNAPSHOT_CHUNK, SNAPSHOT_KIND } from "../../helpers/guestbook.ts";
import { vacVerifier } from "../../helpers/permissions.ts";
import { parseMs, rumorMs } from "../../helpers/stream.ts";
import type { WriterDepartureSpan } from "../../helpers/channel-chat.ts";
import { type CommunityState, type DecodedEvent, type JoinMaterial, PERM } from "../../types.ts";
import {
  type Envelope,
  type EnvelopeSource,
  type EnvelopeWriteReceipt,
  StaleEnvelopeCursorError,
  type StoredEnvelope,
} from "../storage/envelopes/database.ts";
import { decodedFromEnvelope, sourceKey } from "../storage/envelopes/evidence.ts";
import { valueBytes } from "../storage/envelopes/query.ts";
import type { ConcordEnvelopePartition, PartitionEnvelopeScope } from "../storage/envelopes/store.ts";
import { controlPairScope, controlPkFor } from "../../helpers/keys.ts";
import { readEnvelopeSource } from "../sync/history-evidence.ts";
import { CHANNELS_PARTITION, guestbookPartition } from "../storage/envelopes/partitions.ts";

const HOUR = 3_600_000;
const HEX = /^[\da-f]{64}$/i;

/** CORD-02 §5: retained Chat may be read across sibling roots, but only accepted-lineage activity proves presence. */
export function membershipActivityEligibility(
  lineage: readonly JoinMaterial[],
  visible: (row: StoredEnvelope, source: EnvelopeSource) => boolean,
): NonNullable<MembershipAuthority["activityEligible"]> {
  const roots = new Map(lineage.map((entry) => [entry.root_epoch, hexToBytes(entry.community_root)]));
  const pairs = new Map(lineage.map((entry) => [entry.root_epoch, [controlPairScope(entry), controlPkFor(entry)]]));
  const publicReads = new Map<string, string>();
  return (row) => {
    const id = row.plane.channelId;
    if (!("projection" in row) || !id || !HEX.test(id)) return false;
    return row.sources.some((source) => {
      const epoch = source.rootEpoch;
      const address = source.readAddress;
      if (!address) return false;
      if (row.partition === CHANNELS_PARTITION && source.controlAddress === undefined) {
        const root = roots.get(epoch);
        if (
          !root || source.readEpoch !== epoch || source.rootId !== readEnvelopeSource("channel", epoch, address).rootId
        ) {
          return false;
        }
        const coordinate = `${epoch}:${id}`;
        let key = publicReads.get(coordinate);
        if (key === undefined) {
          key = channelGroupKey(root, hexToBytes(id), epoch).pk;
          if (publicReads.size < 512) publicReads.set(coordinate, key);
        }
        if (address !== key) return false;
      } else {
        const pair = pairs.get(epoch);
        if (!pair || source.rootId !== pair[0] || source.controlAddress !== pair[1]) return false;
      }
      return visible(row as StoredEnvelope, source);
    });
  };
}

/** CORD-02 §5: one authenticated Guestbook coordinate and the Refounder who minted it. */
export interface AcceptedGuestbook {
  readonly address: string;
  readonly source: EnvelopeSource;
  readonly refounder?: string;
  readonly refoundedAtMs?: number;
}

/** Coherent, replaceable authority and activity eligibility, never raw latest authors. */
export interface MembershipAuthority {
  readonly owner: string;
  readonly nowMs: number;
  /** Optional live clock sampled once per revision. A caller should still signal future/expiry boundaries. */
  readonly clock?: () => number;
  readonly acceptedGuestbooks: readonly AcceptedGuestbook[];
  readonly currentGuestbook?: AcceptedGuestbook;
  readonly isBanned: (member: string) => boolean;
  readonly bannedAt?: ReadonlyMap<string, number>;
  readonly authorizesKick: (event: DecodedEvent, target: string) => boolean;
  /** Must exclude held/flagged and non-accepted source rows; never include by raw store presence. */
  readonly activityEligible?: (row: Envelope) => boolean;
  /** Exact activity inputs required for whole posting membership; omit while this set is not known. */
  readonly activityPartitions?: readonly string[];
}

/** Snapshot declarations use existing CORD-02 §5 wire fields only. */
export interface SnapshotIdentity {
  readonly id: string;
  readonly ms: number;
  readonly parts: number;
}

/** Upstream exact-source proof. A complete observed ID, by itself, cannot identify a missing base. */
export interface MembershipCoverage {
  readonly guestbook: AcceptedGuestbook;
  readonly caughtUp: boolean;
  /** An independently established base (e.g. an original local refounding publication). */
  readonly base?: SnapshotIdentity;
}

/** Chunks held under one exact lineage, author, and declaration. */
export interface MembershipSnapshot extends SnapshotIdentity {
  readonly guestbook: AcceptedGuestbook;
  readonly received: ReadonlySet<number>;
  readonly complete: boolean;
  readonly conflicted: boolean;
}

/** Local replay is distinct from transport coverage, and from snapshot omission proof. */
export type MembershipLocalStatus = "provisional" | "ready" | "incomplete";
export type MembershipInput = "guestbook" | "activity";

/** All projections belong to the same authority revision. Sets/maps are never subsequently mutated. */
export interface MembershipProjectionView {
  readonly revision: number;
  readonly members: ReadonlySet<string>;
  readonly postingMembers: ReadonlySet<string>;
  readonly departures: ReadonlyMap<string, readonly WriterDepartureSpan[]>;
  readonly observed: ReadonlyMap<string, number>;
  readonly snapshots: readonly MembershipSnapshot[];
  readonly coverage: ReadonlyMap<string, MembershipCoverage>;
  readonly guestbookStatus: MembershipLocalStatus;
  readonly activityStatus: MembershipLocalStatus;
  readonly snapshotAbsenceProven: boolean;
  /** Exact current Guestbook catch-up and, after Refounding, the complete identified base/addenda. */
  readonly currentGuestbookComplete: boolean;
  /** Exact catch-up on accepted Guestbooks, including history that may affect archived writer windows. */
  readonly departureComplete: boolean;
  /** Full locally eligible posting membership, including authors without a Join. */
  readonly writerComplete: boolean;
  readonly complete: boolean;
}

/** Hard resident, per-page and per-replay bounds. A truncated prefix cannot establish completeness. */
export interface MembershipProjectionOptions {
  readonly maxRows?: number;
  readonly maxBytes?: number;
  readonly maxPartitions?: number;
  readonly pageRows?: number;
  readonly pageBytes?: number;
  readonly maxPages?: number;
}

function oneTag(tags: string[][], key: string, length: number): string[] | undefined {
  let found: string[] | undefined;
  for (const tag of tags) {
    if (tag[0] !== key) continue;
    if (found || tag.length !== length) return;
    found = tag;
  }
  return found;
}

/** CORD-04 §§4–6: Ban voids its signer's Guestbook authority; a BAN holder can write the ban-lift departure. */
export function authorizesMembershipKick(state: CommunityState): MembershipAuthority["authorizesKick"] {
  const kick = vacVerifier(state, PERM.KICK);
  const ban = vacVerifier(state, PERM.BAN);
  const owner = state.material.owner;
  return ({ author, rumor }, target) => {
    if (target === owner || (author !== owner && state.banlist.has(author))) return false;
    if (author === owner) return true;
    const tag = oneTag(rumor.tags, "vac", 4);
    if (!tag) return false;
    const vac: [string, string, string] = [tag[1], tag[2], tag[3]];
    return kick(author, vac, target) || ban(author, vac, target);
  };
}

/** Stable identity for transport and snapshot proofs; beforeMs is a bound, not a source ID. */
export function membershipGuestbookKey(guestbook: AcceptedGuestbook): string {
  return JSON.stringify([guestbook.address, sourceKey(guestbook.source), guestbook.refounder]);
}

interface Chunk extends SnapshotIdentity {
  readonly part: number;
}

function validTime({ rumor, ms }: Pick<DecodedEvent, "rumor" | "ms">): boolean {
  const tag = rumor.tags.find(([name]) => name === "ms");
  return Number.isSafeInteger(ms) && ms >= 0 && ms === rumorMs(rumor) &&
    (tag === undefined || parseMs(tag[1]) !== null);
}

/** Read one CORD-02 §5 snapshot chunk without inferring base, source or publication authority. */
export function readMembershipSnapshotChunk(
  event: Pick<DecodedEvent, "rumor" | "ms">,
): { identity: SnapshotIdentity; part: number; members: readonly string[] } | undefined {
  const { rumor, ms } = event;
  if (rumor.kind !== SNAPSHOT_KIND || !validTime(event)) return;
  const tag = oneTag(rumor.tags, "snap", 4);
  if (!tag || !tag[1] || !/^[1-9]\d*$/.test(tag[2]) || !/^[1-9]\d*$/.test(tag[3])) return;
  const part = Number(tag[2]);
  const parts = Number(tag[3]);
  if (!Number.isSafeInteger(parts) || part > parts) return;
  try {
    const body: unknown = JSON.parse(rumor.content);
    if (
      !Array.isArray(body) || body.length > SNAPSHOT_CHUNK ||
      !body.every((member: unknown): member is string => typeof member === "string" && HEX.test(member))
    ) return;
    return {
      identity: { id: tag[1], ms, parts },
      part,
      members: [...new Set(body.map((member) => member.toLowerCase()))],
    };
  } catch {
    // Malformed snapshot supplies neither positive membership nor proof of a received part.
    return undefined;
  }
}

interface Candidate {
  readonly row: Envelope;
  readonly bytes: number;
  readonly members: readonly string[];
  readonly verb?: "join" | "leave" | "kick" | "snapshot";
  readonly chunk?: Chunk;
}

interface Motion {
  readonly verb: NonNullable<Candidate["verb"]>;
  readonly ms: number;
  readonly id: string;
  readonly current: boolean;
}

type Departure = WriterDepartureSpan & { readonly kicks?: readonly number[] };

function sameValues<T>(left: ReadonlySet<T>, right: ReadonlySet<T>): boolean {
  if (left.size !== right.size) return false;
  for (const value of left) if (!right.has(value)) return false;
  return true;
}

function sameEntries<K, V>(
  left: ReadonlyMap<K, V>,
  right: ReadonlyMap<K, V>,
  equal: (a: V, b: V) => boolean = Object.is,
): boolean {
  if (left.size !== right.size) return false;
  for (const [key, value] of left) {
    const other = right.get(key);
    if (other === undefined || !equal(value, other)) return false;
  }
  return true;
}

function sameSpans(left: readonly Departure[], right: readonly Departure[]): boolean {
  return left.length === right.length && left.every(({ from, to, kickedAt, kicks }, i) => {
    const other = right[i];
    return from === other.from && to === other.to && kickedAt === other.kickedAt &&
      kicks?.length === other.kicks?.length && (kicks?.every((at, k) => at === other.kicks?.[k]) ?? true);
  });
}

function positive(value: number): number {
  if (!Number.isSafeInteger(value) || value <= 0) throw new RangeError("Invalid membership projection budget");
  return value;
}

function candidate(row: Envelope, input: MembershipInput): Candidate | undefined {
  const { rumor, author } = row;
  if (author !== rumor.pubkey || !HEX.test(author) || !validTime(row)) return;
  if (input === "activity") {
    // CORD-03 §1: writer-address posts/edits are not presence, even when admitted to history.
    if (
      row.plane.type !== "channel" || row.plane.writerEpoch !== undefined || rumor.kind === CONTROL_KIND ||
      rumor.tags.some(([name]) => name === "wepoch") || (rumor.kind >= 20000 && rumor.kind < 30000)
    ) return;
    return { row, bytes: valueBytes(row), members: [author] };
  }
  if (row.plane.type !== "guestbook") return;
  if (rumor.kind === JOIN_LEAVE_KIND) {
    const verb = rumor.content.trim();
    if (verb === "join" || verb === "leave") return { row, bytes: valueBytes(row), members: [author], verb };
  } else if (rumor.kind === KICK_KIND) {
    const target = oneTag(rumor.tags, "p", 2)?.[1];
    if (target && HEX.test(target)) {
      return { row, bytes: valueBytes(row), members: [target.toLowerCase()], verb: "kick" };
    }
  } else if (rumor.kind === SNAPSHOT_KIND) {
    const chunk = readMembershipSnapshotChunk(row);
    if (chunk) {
      const { identity, part, members } = chunk;
      return { row, bytes: valueBytes(row), members, verb: "snapshot", chunk: { ...identity, part } };
    }
  }
  return undefined;
}

function compareMotion(a: Motion, b: Motion): number {
  return a.ms - b.ms || Number(b.verb === "snapshot") - Number(a.verb === "snapshot") ||
    (a.id === b.id ? 0 : a.id < b.id ? 1 : -1);
}

function exactSource(row: Envelope, book: AcceptedGuestbook): EnvelopeSource | undefined {
  if (row.wrapAddress !== book.address || row.plane.epoch !== book.source.rootEpoch) return;
  const key = sourceKey(book.source);
  return row.sources.find((source) =>
    sourceKey(source) === key && row.ms < Math.min(source.beforeMs ?? Infinity, book.source.beforeMs ?? Infinity)
  );
}

interface Bucket {
  readonly rows: Map<string, Candidate>;
  bytes: number;
  status: MembershipLocalStatus;
  coverage?: { generation: string; revision: number };
}

interface ChunkGroup extends SnapshotIdentity {
  readonly identity: string;
  readonly guestbook: AcceptedGuestbook;
  readonly received: Map<number, Candidate>;
  conflicted: boolean;
}

const emptyBucket = (status: MembershipLocalStatus): Bucket => ({ rows: new Map(), bytes: 0, status });

/** Bounded authenticated evidence; ordinary arrivals re-evaluate only the affected members. */
export class MembershipProjections {
  private readonly subject: BehaviorSubject<MembershipProjectionView>;
  private readonly buckets = { guestbook: new Map<string, Bucket>(), activity: new Map<string, Bucket>() };
  private readonly byMember = new Map<string, Set<Candidate>>();
  private readonly chunks = new Set<Candidate>();
  private readonly coverage = new Map<string, MembershipCoverage>();
  private readonly working = new Map<string, AbortController>();
  private readonly members = new Set<string>();
  private readonly posting = new Set<string>();
  private readonly departures = new Map<string, readonly WriterDepartureSpan[]>();
  private readonly observed = new Map<string, number>();
  private readonly maxRows: number;
  private readonly maxBytes: number;
  private readonly maxPartitions: number;
  private readonly pageRows: number;
  private readonly pageBytes: number;
  private readonly maxPages: number;
  private readonly overflow = new Set<MembershipInput>();
  private rows = 0;
  private bytes = 0;
  private stagedRows = 0;
  private stagedBytes = 0;
  private books = new Map<string, AcceptedGuestbook>();
  private currentBookKey?: string;
  private activityPartitions?: ReadonlySet<string>;
  private nowMs = 0;
  private snapshots: MembershipSnapshot[] = [];
  private omission?: { ms: number; listed: Set<string> };
  private archiveUntilMs?: number;
  private disposed = false;

  /** Revisioned projection, available before relay catch-up and local hydration. */
  readonly view$: Observable<MembershipProjectionView>;

  constructor(private authority: MembershipAuthority, options: MembershipProjectionOptions = {}) {
    this.maxRows = positive(options.maxRows ?? 8192);
    this.maxBytes = positive(options.maxBytes ?? 32 * 1024 * 1024);
    this.maxPartitions = positive(options.maxPartitions ?? 256);
    this.pageRows = positive(options.pageRows ?? 32);
    this.pageBytes = positive(options.pageBytes ?? 1024 * 1024);
    this.maxPages = positive(options.maxPages ?? 512);
    this.indexAuthority();
    this.posting.add(authority.owner);
    this.subject = new BehaviorSubject(this.readView(0));
    this.view$ = this.subject.asObservable();
  }

  get current(): MembershipProjectionView {
    return this.subject.value;
  }

  /** A new Roster can retract a winner, or uncover an older candidate or a previously unauthorized Kick. */
  updateAuthority(authority: MembershipAuthority): void {
    if (this.disposed || authority === this.authority) return;
    const previousOwner = this.authority.owner;
    const previousCurrent = this.currentBookKey;
    this.authority = authority;
    this.indexAuthority();
    this.recompute(undefined, true, previousOwner !== authority.owner || previousCurrent !== this.currentBookKey);
  }

  /** Record separately verified transport catch-up/base evidence, never inferred from cursor exhaustion. */
  setCoverage(coverage: MembershipCoverage): void {
    const key = membershipGuestbookKey(coverage.guestbook);
    const book = this.books.get(key);
    if (
      this.disposed || !book || book.source.beforeMs !== coverage.guestbook.source.beforeMs ||
      book.refoundedAtMs !== coverage.guestbook.refoundedAtMs
    ) return;
    const previous = this.coverage.get(key);
    if (
      previous?.caughtUp === coverage.caughtUp && previous.base?.id === coverage.base?.id &&
      previous.base?.ms === coverage.base?.ms && previous.base?.parts === coverage.base?.parts
    ) return;
    this.coverage.set(key, coverage);
    // Coverage does not change activity candidates. recompute still rebuilds snapshot
    // proofs and expands to every member if their omission boundary changes.
    this.recompute(new Set());
  }

  addGuestbook(row: Envelope): void {
    this.add(row, "guestbook");
  }

  addActivity(row: Envelope): void {
    this.add(row, "activity");
  }

  /**
   * Replace one bounded local resident read. `localComplete` belongs to the very same rows/revision;
   * an independently emitted stale hydration flag must not attest a newer row set.
   */
  replaceGuestbook(partition: string, rows: Iterable<Envelope>, localComplete: boolean): void {
    this.replace(partition, "guestbook", rows, localComplete);
  }

  replaceActivity(partition: string, rows: Iterable<Envelope>, localComplete: boolean): void {
    this.replace(partition, "activity", rows, localComplete);
  }

  /** Apply exact activity effects only to a complete, matching-generation baseline; otherwise request replay. */
  applyActivityReceipt(receipt: EnvelopeWriteReceipt): boolean {
    if (this.disposed) return false;
    const bucket = this.buckets.activity.get(receipt.lease.partition);
    const coverage = bucket?.coverage;
    if (!bucket || bucket.status !== "ready" || !coverage || coverage.generation !== receipt.lease.generation) {
      return false;
    }
    if (receipt.revision <= coverage.revision) return true;
    if (receipt.complete === false || receipt.previousRevision !== coverage.revision) return false;
    const updates = new Map<string, Candidate | undefined>();
    for (const removed of receipt.removed ?? []) updates.set(removed.wrapId, undefined);
    for (const row of receipt.rows) {
      if (row.partition !== receipt.lease.partition) return false;
      updates.set(row.wrapId, candidate(structuredClone(row), "activity"));
    }
    let count = this.rows;
    let bytes = this.bytes;
    for (const [id, item] of updates) {
      const previous = bucket.rows.get(id);
      count += Number(!!item) - Number(!!previous);
      bytes += (item?.bytes ?? 0) - (previous?.bytes ?? 0);
    }
    if (count > this.maxRows || bytes > this.maxBytes) return false;
    const touched = new Set<string>();
    for (const [id, item] of updates) {
      const previous = bucket.rows.get(id);
      if (previous) {
        this.unindex(previous);
        for (const member of previous.members) touched.add(member);
        bucket.bytes -= previous.bytes;
        bucket.rows.delete(id);
      }
      if (item) {
        bucket.rows.set(id, item);
        bucket.bytes += item.bytes;
        this.index(item);
        for (const member of item.members) touched.add(member);
      }
    }
    coverage.revision = receipt.revision;
    this.recompute(touched);
    return true;
  }

  /** Fence a potentially destructive change immediately; consumers must not use the old proof while replaying. */
  invalidate(partition: string, input: MembershipInput): void {
    if (this.disposed) return;
    this.cancel(partition, input);
    if (input === "guestbook") {
      for (const book of this.books.values()) {
        if (partition === guestbookPartition(book.source.rootEpoch)) this.coverage.delete(membershipGuestbookKey(book));
      }
    }
    this.install(partition, input, emptyBucket("provisional"));
  }

  /** Strict, cancellable, bounded replay; concurrent changes cannot certify an old cursor prefix. */
  async replay(
    partition: Pick<ConcordEnvelopePartition, "lease" | "envelopes">,
    input: MembershipInput,
    scope?: PartitionEnvelopeScope,
    signal?: AbortSignal,
  ): Promise<void> {
    if (this.disposed || signal?.aborted) return;
    const name = partition.lease.partition;
    if (!this.canOpen(name, input)) return;
    const key = JSON.stringify([input, name]);
    // The active strict scan already retries concurrent mutations from the head.
    // Do not queue one replacement operation per notification.
    if (this.working.has(key)) return;
    const controller = new AbortController();
    const abort = () => controller.abort();
    signal?.addEventListener("abort", abort, { once: true });
    this.working.set(key, controller);
    const current = this.buckets[input].get(name) ?? emptyBucket("provisional");
    current.status = "provisional";
    current.coverage = undefined;
    this.buckets[input].set(name, current);
    // Starting a read changes readiness, not the retained candidates. Guestbook
    // readiness may still withdraw omission proof and therefore reproject members.
    this.recompute(new Set(), input === "guestbook");
    try {
      let remaining = this.maxPages;
      for (let tries = 0; tries < 3 && remaining > 0; tries++) {
        const next = emptyBucket("incomplete");
        let cursor: string | undefined;
        let revision: number | undefined;
        try {
          while (remaining-- > 0) {
            const page = await partition.envelopes(
              {},
              { cursor, limit: this.pageRows, maxBytes: this.pageBytes, consistency: "strict" },
              { ...scope, planeType: input === "guestbook" ? "guestbook" : "channel" },
              { signal: controller.signal, priority: input === "guestbook" ? "authority" : "background" },
            );
            if (controller.signal.aborted) return;
            if (page.changed || (revision !== undefined && revision !== page.revision)) {
              throw new StaleEnvelopeCursorError();
            }
            revision = page.revision;
            const before = next.rows.size;
            const beforeBytes = next.bytes;
            let retained: boolean;
            try {
              retained = this.collect(name, input, next, page.rows, this.pageRows, true);
            } finally {
              this.stagedRows += next.rows.size - before;
              this.stagedBytes += next.bytes - beforeBytes;
            }
            if (!retained) break;
            if (!page.cursor) {
              // A narrowed read can seed positives but cannot attest the entire partition.
              if (!scope || Object.keys(scope).length === 0) {
                next.status = "ready";
                next.coverage = { generation: partition.lease.generation, revision };
              }
              break;
            }
            if (page.cursor === cursor) throw new StaleEnvelopeCursorError();
            cursor = page.cursor;
          }
          this.install(name, input, next);
          return;
        } catch (error) {
          if (controller.signal.aborted) return;
          if (!(error instanceof StaleEnvelopeCursorError)) break;
        } finally {
          this.stagedRows -= next.rows.size;
          this.stagedBytes -= next.bytes;
        }
      }
      if (!controller.signal.aborted) {
        // The cursor was unstable or inaccessible, so even a former positive may
        // have been removed. Do not republish it under the new storage revision.
        this.install(name, input, emptyBucket("incomplete"));
      }
    } finally {
      signal?.removeEventListener("abort", abort);
      if (this.working.get(key) === controller) this.working.delete(key);
    }
  }

  dispose(): void {
    this.disposed = true;
    for (const work of this.working.values()) work.abort();
    this.working.clear();
    this.buckets.guestbook.clear();
    this.buckets.activity.clear();
    this.byMember.clear();
    this.chunks.clear();
    this.subject.complete();
  }

  private cancel(partition: string, input: MembershipInput): void {
    const key = JSON.stringify([input, partition]);
    this.working.get(key)?.abort();
    this.working.delete(key);
  }

  private indexAuthority(): void {
    const previous = this.books;
    this.books = new Map(this.authority.acceptedGuestbooks.map((book) => [membershipGuestbookKey(book), book]));
    this.currentBookKey = undefined;
    if (this.authority.currentGuestbook) {
      const book = this.authority.currentGuestbook;
      this.currentBookKey = membershipGuestbookKey(book);
      this.books.set(this.currentBookKey, book);
    }
    this.activityPartitions = this.authority.activityPartitions && new Set(this.authority.activityPartitions);
    for (const key of this.coverage.keys()) {
      const book = this.books.get(key);
      const before = previous.get(key);
      if (!book || book.source.beforeMs !== before?.source.beforeMs || book.refoundedAtMs !== before?.refoundedAtMs) {
        this.coverage.delete(key);
      }
    }
  }

  private canOpen(partition: string, input: MembershipInput): boolean {
    if (
      this.buckets[input].has(partition) ||
      this.buckets.guestbook.size + this.buckets.activity.size < this.maxPartitions
    ) return true;
    if (!this.overflow.has(input)) {
      this.overflow.add(input);
      this.recompute();
    }
    return false;
  }

  private add(row: Envelope, input: MembershipInput): void {
    if (this.disposed) return;
    const item = candidate(row, input);
    if (!item || !this.canOpen(row.partition, input)) return;
    const bucket = this.buckets[input].get(row.partition) ?? emptyBucket("provisional");
    const previous = bucket.rows.get(row.wrapId);
    if (previous && JSON.stringify(previous.row) === JSON.stringify(row)) return;
    this.cancel(row.partition, input);
    bucket.coverage = undefined;
    this.buckets[input].set(row.partition, bucket);
    if (
      this.rows + (previous ? 0 : 1) > this.maxRows ||
      this.bytes + item.bytes - (previous?.bytes ?? 0) > this.maxBytes
    ) {
      bucket.status = "incomplete";
      this.recompute();
      return;
    }
    const touched = new Set(item.members);
    if (previous) {
      for (const member of previous.members) touched.add(member);
      this.unindex(previous);
    }
    bucket.rows.set(row.wrapId, item);
    bucket.bytes += item.bytes - (previous?.bytes ?? 0);
    this.index(item);
    this.recompute(touched, !!item.chunk || !!previous?.chunk);
  }

  private replace(partition: string, input: MembershipInput, rows: Iterable<Envelope>, localComplete: boolean): void {
    if (this.disposed || !this.canOpen(partition, input)) return;
    this.cancel(partition, input);
    const next = emptyBucket(localComplete ? "ready" : "provisional");
    if (!this.collect(partition, input, next, rows, this.maxRows)) next.status = "incomplete";
    this.install(partition, input, next);
  }

  private collect(
    name: string,
    input: MembershipInput,
    bucket: Bucket,
    rows: Iterable<Envelope>,
    limit: number,
    staging = false,
  ): boolean {
    const old = this.buckets[input].get(name);
    const availableRows = Math.min(
      this.maxRows - this.rows + (old?.rows.size ?? 0),
      staging ? this.maxRows - this.stagedRows + bucket.rows.size : Infinity,
    );
    const availableBytes = Math.min(
      this.maxBytes - this.bytes + (old?.bytes ?? 0),
      staging ? this.maxBytes - this.stagedBytes + bucket.bytes : Infinity,
    );
    let scanned = 0;
    for (const row of rows) {
      if (++scanned > limit) return false;
      if (row.partition !== name) continue;
      const item = candidate(row, input);
      if (!item) continue;
      const previous = bucket.rows.get(row.wrapId);
      const bytes = bucket.bytes + item.bytes - (previous?.bytes ?? 0);
      if (bucket.rows.size + (previous ? 0 : 1) > availableRows || bytes > availableBytes) return false;
      bucket.rows.set(row.wrapId, item);
      bucket.bytes = bytes;
    }
    return true;
  }

  private install(name: string, input: MembershipInput, next: Bucket): void {
    if (!this.canOpen(name, input)) return;
    // Other partitions may have used the remaining capacity while this replay awaited a page.
    const old = this.buckets[input].get(name);
    if (
      this.rows - (old?.rows.size ?? 0) + next.rows.size > this.maxRows ||
      this.bytes - (old?.bytes ?? 0) + next.bytes > this.maxBytes
    ) next = emptyBucket("incomplete");
    const touched = new Set<string>();
    let snapshotsChanged = false;
    for (const item of old?.rows.values() ?? []) {
      this.unindex(item);
      for (const member of item.members) touched.add(member);
      snapshotsChanged ||= !!item.chunk;
    }
    this.buckets[input].set(name, next);
    for (const item of next.rows.values()) {
      this.index(item);
      for (const member of item.members) touched.add(member);
      snapshotsChanged ||= !!item.chunk;
    }
    this.recompute(touched, snapshotsChanged || input === "guestbook");
  }

  private index(item: Candidate): void {
    this.rows++;
    this.bytes += item.bytes;
    if (item.chunk) this.chunks.add(item);
    for (const member of item.members) {
      const candidates = this.byMember.get(member) ?? new Set();
      candidates.add(item);
      this.byMember.set(member, candidates);
    }
  }

  private unindex(item: Candidate): void {
    this.rows--;
    this.bytes -= item.bytes;
    this.chunks.delete(item);
    for (const member of item.members) {
      const candidates = this.byMember.get(member);
      candidates?.delete(item);
      if (!candidates?.size) this.byMember.delete(member);
    }
  }

  private banned(member: string): boolean {
    return member !== this.authority.owner && this.authority.isBanned(member);
  }

  private admissible({ row }: Candidate): boolean {
    return row.ms <= this.nowMs + HOUR && !this.banned(row.author);
  }

  private rebuildSnapshots(): void {
    const groups = new Map<string, ChunkGroup>();
    const declarations = new Map<string, number>();
    for (const item of this.chunks) {
      if (!this.admissible(item)) continue;
      const { row } = item;
      const chunk = item.chunk!;
      for (const [key, book] of this.books) {
        if (row.author !== book.refounder || !exactSource(row, book)) continue;
        const identity = JSON.stringify([key, chunk.id]);
        const groupKey = JSON.stringify([key, chunk.id, chunk.ms, chunk.parts]);
        let group = groups.get(groupKey);
        if (!group) {
          group = { ...chunk, identity, guestbook: book, received: new Map(), conflicted: false };
          groups.set(groupKey, group);
          declarations.set(identity, (declarations.get(identity) ?? 0) + 1);
        }
        const previous = group.received.get(chunk.part);
        if (previous && previous.row.rumorId !== row.rumorId) group.conflicted = true;
        group.received.set(chunk.part, item);
      }
    }
    this.snapshots = [...groups.values()].map(({ id, ms, parts, identity, guestbook, received, conflicted }) => ({
      id,
      ms,
      parts,
      guestbook,
      received: new Set([...received.keys()].sort((a, b) => a - b)),
      conflicted: conflicted || declarations.get(identity)! > 1,
      complete: !conflicted && declarations.get(identity) === 1 && received.size === parts,
    })).sort((a, b) =>
      membershipGuestbookKey(a.guestbook).localeCompare(membershipGuestbookKey(b.guestbook)) ||
      a.ms - b.ms || a.id.localeCompare(b.id) || a.parts - b.parts
    );
    this.omission = undefined;
    const book = this.authority.currentGuestbook;
    this.archiveUntilMs = book?.refoundedAtMs;
    if (!book) return;
    const key = membershipGuestbookKey(book);
    const proof = this.coverage.get(key);
    if (!proof?.base) return;
    const current = this.snapshots.filter((snapshot) => membershipGuestbookKey(snapshot.guestbook) === key);
    const base = current.find(({ id, ms, parts }) =>
      id === proof.base!.id && ms === proof.base!.ms && parts === proof.base!.parts
    );
    if (!base?.complete) return;
    this.archiveUntilMs ??= base.ms;
    if (!this.localGuestbookReady(book) || !proof.caughtUp || current.some((snapshot) => !snapshot.complete)) return;
    const listed = new Set<string>();
    for (const snapshot of current) {
      for (
        const item of groups.get(JSON.stringify([key, snapshot.id, snapshot.ms, snapshot.parts]))!.received.values()
      ) {
        for (const member of item.members) listed.add(member);
      }
    }
    this.omission = { ms: book.refoundedAtMs ?? proof.base.ms, listed };
  }

  private recompute(touched?: Set<string>, snapshotsChanged = true, force = false): void {
    this.nowMs = this.authority.clock?.() ?? this.authority.nowMs;
    const previous = this.omission;
    const previousBound = this.archiveUntilMs;
    if (snapshotsChanged) this.rebuildSnapshots();
    // A coverage/omission change can affect a member who did not appear in any incoming chunk.
    if (
      previousBound !== this.archiveUntilMs || previous?.ms !== this.omission?.ms ||
      (previous && this.omission && !sameValues(previous.listed, this.omission.listed))
    ) touched = undefined;
    if (!touched) {
      this.members.clear();
      this.posting.clear();
      this.departures.clear();
      this.observed.clear();
    }
    for (const member of touched ?? this.byMember.keys()) this.projectMember(member);
    this.posting.add(this.authority.owner);
    const view = this.current;
    const next = this.readView(view.revision + 1);
    const sameCoverage = sameEntries(view.coverage, next.coverage);
    const sameMembers = sameValues(view.members, next.members);
    const samePosting = sameValues(view.postingMembers, next.postingMembers);
    const sameDepartures = sameEntries(view.departures, next.departures, sameSpans);
    const sameObserved = sameEntries(view.observed, next.observed);
    const sameSnapshots = view.snapshots.length === next.snapshots.length && view.snapshots.every((before, i) => {
      const after = next.snapshots[i];
      return before.id === after.id && before.ms === after.ms && before.parts === after.parts &&
        before.conflicted === after.conflicted &&
        membershipGuestbookKey(before.guestbook) === membershipGuestbookKey(after.guestbook) &&
        sameValues(before.received, after.received);
    });
    if (
      force || view.guestbookStatus !== next.guestbookStatus || view.activityStatus !== next.activityStatus ||
      view.departureComplete !== next.departureComplete ||
      view.currentGuestbookComplete !== next.currentGuestbookComplete ||
      view.snapshotAbsenceProven !== next.snapshotAbsenceProven ||
      !sameCoverage || !sameMembers || !samePosting || !sameObserved || !sameDepartures || !sameSnapshots
    ) {
      this.subject.next({
        ...next,
        coverage: sameCoverage ? view.coverage : next.coverage,
        members: sameMembers ? view.members : next.members,
        postingMembers: samePosting ? view.postingMembers : next.postingMembers,
        departures: sameDepartures ? view.departures : next.departures,
        observed: sameObserved ? view.observed : next.observed,
        snapshots: sameSnapshots ? view.snapshots : next.snapshots,
      });
    }
  }

  private projectMember(member: string): void {
    this.members.delete(member);
    this.posting.delete(member);
    this.departures.delete(member);
    this.observed.delete(member);
    if (this.banned(member)) return;
    const motions: Motion[] = [];
    const activity: Envelope[] = [];
    for (const item of this.byMember.get(member) ?? []) {
      if (!this.admissible(item)) continue;
      const { row, verb } = item;
      if (!verb) {
        activity.push(row);
        continue;
      }
      for (const [key, book] of this.books) {
        const current = key === this.currentBookKey;
        const source = exactSource(row, book);
        if (!source || (verb === "snapshot" && row.author !== book.refounder)) continue;
        // An already identified successor base also bounds archived evidence: an
        // old key cannot produce new membership motions on the installed epoch.
        if (!current && row.ms >= (this.archiveUntilMs ?? Infinity)) continue;
        if (
          verb === "kick" &&
          (member === this.authority.owner || !this.authority.authorizesKick(decodedFromEnvelope(row, source), member))
        ) continue;
        motions.push({ verb, ms: row.ms, id: row.rumorId, current });
      }
    }
    motions.sort(compareMotion);
    const spans: Departure[] = [];
    let away: { from: number; kickedAt?: number; kicks?: number[] } | undefined;
    let latest: Motion | undefined;
    const omission = this.omission && !this.omission.listed.has(member) ? this.omission : undefined;
    for (const motion of motions) {
      const { ms, verb, current } = motion;
      if (!this.omission || current) latest = motion;
      if (member === this.authority.owner) continue;
      if (verb === "join" || verb === "snapshot") {
        // Even an away span closed by a stronger same-ms Join must preserve a
        // Kick as a permanent stop for the writer epoch (CORD-03 §1).
        if (away && (away.from < ms || away.kickedAt !== undefined)) spans.push({ ...away, to: ms });
        away = undefined;
      } else if (!away) {
        away = { from: ms, ...(verb === "kick" ? { kickedAt: ms } : {}) };
      } else if (verb === "kick") {
        const last = away.kicks?.at(-1) ?? away.kickedAt;
        if (last === undefined) away.kickedAt = ms;
        else if (last !== ms) (away.kicks ??= [last]).push(ms);
      }
    }
    if (away) spans.push(away);
    if (spans.length) this.departures.set(member, spans);
    const ban = this.authority.bannedAt?.get(member);
    const cutoff = Math.max(ban === undefined ? -Infinity : ban * 1000, omission?.ms ?? -Infinity);
    const explicitlyPresent = !!latest && (latest.verb === "join" || latest.verb === "snapshot") &&
      (ban === undefined || latest.ms > ban * 1000);
    let observed = -Infinity;
    let eligibleForPosting = -Infinity;
    for (const row of activity) {
      if (
        row.ms <= cutoff || row.ms > this.nowMs || isRumorExpired(row.rumor, this.nowMs / 1000) ||
        !this.authority.activityEligible?.(row)
      ) continue;
      observed = Math.max(observed, row.ms);
      if (!spans.some(({ from, to }) => row.ms >= from && row.ms < (to ?? Infinity))) {
        eligibleForPosting = Math.max(eligibleForPosting, row.ms);
      }
    }
    if (observed !== -Infinity) this.observed.set(member, observed);
    if (explicitlyPresent || observed > (latest && !explicitlyPresent ? latest.ms : -Infinity)) {
      this.members.add(member);
    }
    if (
      !away && (explicitlyPresent || eligibleForPosting > (latest && !explicitlyPresent ? latest.ms : -Infinity))
    ) this.posting.add(member);
  }

  private status(input: MembershipInput): MembershipLocalStatus {
    const buckets = this.buckets[input];
    if (this.overflow.has(input)) return "incomplete";
    const required = input === "activity" ? this.activityPartitions : undefined;
    let ready = input === "activity" ? required !== undefined : buckets.size > 0;
    for (const partition of required ?? buckets.keys()) {
      const status = buckets.get(partition)?.status;
      if (status === "incomplete") return "incomplete";
      if (status !== "ready") ready = false;
    }
    return ready ? "ready" : "provisional";
  }

  private localGuestbookReady(book: AcceptedGuestbook): boolean {
    return this.buckets.guestbook.get(guestbookPartition(book.source.rootEpoch))?.status === "ready";
  }

  private readView(revision: number): MembershipProjectionView {
    const guestbookStatus = this.status("guestbook");
    const activityStatus = this.status("activity");
    const snapshotAbsenceProven = this.omission !== undefined;
    const book = this.authority.currentGuestbook;
    const currentGuestbookComplete = !!book && this.localGuestbookReady(book) &&
      this.coverage.get(this.currentBookKey!)?.caughtUp === true &&
      (book.source.rootEpoch === 0 || snapshotAbsenceProven);
    const departureComplete = currentGuestbookComplete &&
      [...this.books].every(([key, book]) => this.coverage.get(key)?.caughtUp && this.localGuestbookReady(book));
    const writerComplete = currentGuestbookComplete && activityStatus === "ready";
    return {
      revision,
      members: new Set(this.members),
      postingMembers: new Set(this.posting),
      departures: new Map(this.departures),
      observed: new Map(this.observed),
      snapshots: this.snapshots,
      coverage: new Map(this.coverage),
      guestbookStatus,
      activityStatus,
      snapshotAbsenceProven,
      currentGuestbookComplete,
      departureComplete,
      writerComplete,
      complete: writerComplete,
    };
  }
}
