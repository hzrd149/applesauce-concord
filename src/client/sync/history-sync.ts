import { bytesToHex, hexToBytes } from "@noble/hashes/utils.js";
import { EventStore } from "applesauce-core";
import type { NostrEvent } from "applesauce-core/helpers/event";
import { addSeenRelay, getSeenRelays } from "applesauce-core/helpers/relays";
import type { ISigner } from "applesauce-signers";
import { type Observable, Subject, Subscription } from "rxjs";
import { canonicalJson } from "../../helpers/community-list.ts";
import { isDissolution } from "../../helpers/control.ts";
import { controlKeyFor, epochKeyCommitment, type GroupKey } from "../../helpers/crypto.ts";
import { GIFT_WRAP_KIND } from "../../helpers/gift-wrap.ts";
import { type ConcordKeys, deriveChannelKeys, deriveConcordKeys, type PlaneInfo } from "../../helpers/keys.ts";
import { parseRekeyResult, ROOT_SCOPE_HEX } from "../../helpers/rekey.ts";
import type { CommunityState, ControlVerification, DecodedEvent, JoinMaterial } from "../../types.ts";
import { StreamSigners } from "../runtime/auth.ts";
import type { CommunityRuntime } from "../runtime/community-runtime.ts";
import type { EnvelopeChange } from "../storage/envelopes/database.ts";
import { sourceKey } from "../storage/envelopes/evidence.ts";
import type { ConcordEnvelopeStore } from "../storage/envelopes/store.ts";
import { acceptedPredecessor } from "./capabilities.ts";
import { acceptedForkEdges, stageDeepCorrection } from "./deep-correction.ts";
import { historyEnvelopeSource, historyProofPartitions, readHistoryEvidence } from "./history-evidence.ts";
import {
  archiveChannelPlane,
  archiveChannels,
  archiveCoordinate,
  archiveDisplacedTip,
  archiveMaterial,
  controlPairScope,
  explicitAncestors,
} from "./historical.ts";
import {
  type ExactHistoryRead,
  historyControlSources,
  type HistoryCorrectionStage,
  historyDigest,
  historyForkProof,
  type HistoryProofEvidence,
  projectHistoryControl,
  sameHistoryAuthority,
  sameHistoryPair,
} from "./history-proof.ts";
import { decodeReceivedWrap } from "./receive.ts";
import type { PlaneIngress, SyncRead } from "./context.ts";
import type { SyncScheduler } from "./scheduler.ts";
import { proofWireSize, streamAuthorIngress, SyncIngressOverflow, SyncStreamError } from "./sync-stream.ts";

/** A retained prior root of committed material. */
export type HeldRoot = NonNullable<JoinMaterial["held_roots"]>[number];
type Channels = CommunityState["channels"];

const SOURCE_ROWS = 512;
const SOURCE_BYTES = 4 * 1024 * 1024;
const ATTEMPT_ROWS = 4096;
const ATTEMPT_BYTES = 16 * 1024 * 1024;
const PROOF_SOURCES = 128;
const MAX_DATA_BATCH = 32;
const MAX_RETRIES = 3;
const ADJACENT_PROOF_DEADLINE_MS = 8_000;
const SIGNER_DEADLINE_MS = 30_000;
const ARCHIVE_LIMIT = 64;

/** The community facts history reads; each read composes one coherent {@link HistoryView}. */
export type HistoryRuntime = Pick<CommunityRuntime, "material" | "authority" | "authorityPhase" | "lifecycle">;

/** The settled Control floor, owned by composition alongside the runtime. */
export type HistoryFloors = Pick<HistoryView, "settled" | "floorRevision" | "unresolved">;

/** A coherent view composed after the accepted material/Control install. */
export interface HistoryView {
  material: JoinMaterial;
  state: CommunityState;
  active: boolean;
  live: boolean;
  settled?: ControlVerification;
  floorRevision: number;
  unresolved: boolean;
}

/** Transport, ingress, and material-lane boundaries; ranking and staging remain in this engine. */
export interface HistorySyncOptions {
  mode: "background" | "off";
  eventStore: EventStore;
  /** Durable proof recovery; no plaintext or preferred-rumor projection supplies proof. */
  envelopes?: ConcordEnvelopeStore;
  /** The held community transport; each read snapshots its live relay set. */
  transport: SyncRead;
  /** Routes recovered evidence into the community stores. */
  ingress: PlaneIngress;
  scheduler: SyncScheduler;
  /** CurrentSync may already own this exact predecessor's handoff transport. */
  predecessorAcquired?: (author: string) => boolean;
  signer: ISigner;
  self: string;
  runtime: HistoryRuntime;
  /** The settled Control floor the view pairs with. */
  floors(): HistoryFloors;
  /** Submit staged data to the ledger with `stage.proofCurrent` as a synchronous validation predicate. */
  commit(next: ConcordKeys, initial: JoinMaterial, stage: HistoryCorrectionStage): Promise<boolean>;
  /** The current/data transport owns route admission and coverage; it must use the supplied exact descriptors. */
  data(authors: string[], planes: ReadonlyMap<string, PlaneInfo>): Promise<void>;
  log?(format: string, ...args: unknown[]): void;
}

interface Attempt {
  id: string;
  controller: AbortController;
  pending?: Promise<void>;
  timer?: ReturnType<typeof setTimeout>;
  count: number;
  done: boolean;
  /** Evidence from this source was frozen into a proof; late verified arrivals now invalidate the attempt. */
  frozen: Map<string, ExactSource>;
  durable: Map<string, DurableReceipt>;
}

interface DurableReceipt {
  partition: string;
  author: string;
  source?: string;
  ids?: ReadonlySet<string>;
}

interface ExactSource {
  author: string;
  info: PlaneInfo;
  predecessor?: { epoch: bigint; commitment: string };
}

/** A selected adjacent candidate staged in isolation, to be checked against the latest rekey selection at commit. */
export interface PreparedHistorySibling {
  next: ConcordKeys;
  stage: HistoryCorrectionStage;
}

interface SiblingAttempt extends Attempt {
  relays: string;
  value?: PreparedHistorySibling;
}

function attempt(id: string, count = 1): Attempt {
  return { id, controller: new AbortController(), count, done: false, frozen: new Map(), durable: new Map() };
}

function cancel(job?: Attempt): void {
  if (!job) return;
  clearTimeout(job.timer);
  job.controller.abort();
}

function sortedRoots(material: JoinMaterial): HeldRoot[] {
  return [...material.held_roots ?? []].filter((root) => root.epoch <= material.root_epoch)
    .sort((a, b) => b.epoch - a.epoch);
}

/**
 * The retired public roots of `material` whose Control pair is unambiguous. An ambiguous or tentative Control pair
 * cannot tighten a public plane's retirement bound.
 *
 * @param material The committed material.
 * @returns Its retired roots with an unambiguous Control pair, newest first.
 */
export function retiredPublicRoots(material: JoinMaterial): HeldRoot[] {
  const groups = new Map<string, HeldRoot[]>();
  for (const held of sortedRoots(material)) {
    if (held.candidate_id !== undefined) continue;
    const id = canonicalJson([held.epoch, held.key]);
    let group = groups.get(id);
    if (!group) groups.set(id, group = []);
    group.push(held);
  }
  const retired: HeldRoot[] = [];
  for (const group of groups.values()) {
    try {
      const pairs = new Set(group.map((root) => controlKeyFor(archiveMaterial(material, root)).pk));
      if (pairs.size === 1) retired.push(...group.filter((root) => Number.isSafeInteger(root.retired_at)));
    } catch { /* A malformed/conflicting pair cannot tighten an irreversible fence. */ }
  }
  return retired;
}

function archiveInput(root: HeldRoot): unknown[] {
  return [
    root.epoch,
    root.key,
    root.control_pk,
    root.control_root,
    root.prev_root,
    root.refounder,
    root.retired_at,
    root.candidate_id,
  ];
}

function rootInput(material: JoinMaterial): unknown[] {
  return [
    material.community_id,
    material.owner,
    material.owner_salt,
    material.root_epoch,
    material.community_root,
    material.control_pk,
    material.control_root,
    material.prev_root,
    material.refounder,
  ];
}

function authorityInput(a: HistoryView, b: HistoryView): boolean {
  // Membership and equivalently rebuilt Control views must not cancel the writes
  // that produced them; only enforced authority and the accepted floor receipt matter.
  return a.floorRevision === b.floorRevision && a.unresolved === b.unresolved && sameHistoryAuthority(a.state, b.state);
}

function wireSize(wrap: NostrEvent): number {
  return proofWireSize(wrap) ?? Infinity;
}

function exactSource(keys: ConcordKeys, author: string): ExactSource {
  const info = keys.planes.get(author)!;
  if (info.type !== "rekey") return { author, info };
  const epoch = BigInt(keys.material.root_epoch);
  const commitment = bytesToHex(epochKeyCommitment(epoch, hexToBytes(keys.material.community_root)));
  return { author, info, predecessor: { epoch, commitment } };
}

function exactEvent(wrap: NostrEvent, source: ExactSource): DecodedEvent | null {
  if (proofWireSize(wrap) === undefined) return null;
  const event = decodeReceivedWrap(wrap, source.info);
  return event && matchesSource(event, source) ? event : null;
}

function matchesSource(event: DecodedEvent, source: ExactSource): boolean {
  if (!source.predecessor) return true;
  const parsed = parseRekeyResult(event);
  const { epoch, commitment } = source.predecessor;
  return parsed.kind === "parsed" && parsed.value.scopeIdHex === ROOT_SCOPE_HEX &&
    parsed.value.prevEpoch === epoch && parsed.value.prevCommit === commitment && parsed.value.newEpoch === epoch + 1n;
}

/** Optional historical capability replay and branch correction; never a current-read readiness barrier. */
export class HistorySync {
  readonly #options: HistorySyncOptions;
  readonly #changes = new Subject<void>();
  readonly #sub = new Subscription();
  readonly #scope = new AbortController();
  readonly #cache: EventStore;
  readonly #archives = new Map<string, Channels>();
  readonly #covered = new Map<string, string>();
  #archive?: Attempt;
  #deep?: Attempt;
  #deepView?: HistoryView;
  #sibling?: SiblingAttempt;
  #siblingView?: HistoryView;
  #local?: Promise<void>;
  #terminal?: Promise<void>;
  #data?: Promise<void>;
  #adjacent?: Attempt;
  #planes?: { input: string; value: Map<string, PlaneInfo>; signers: GroupKey[] };
  #proofNotifyQueued = false;
  #capabilities?: { input: string; keys: ConcordKeys[] };
  #rootCache?: { material: JoinMaterial; identity: string };

  /** Changes that can alter a historical rekey readiness decision. */
  readonly changes$: Observable<void> = this.#changes.asObservable();

  /** Cancellation boundary for historical calls and signer work. */
  get signal(): AbortSignal {
    return this.#scope.signal;
  }

  /** A live adjacent proof may still change the writer-history attribution boundary. */
  get siblingPending(): boolean {
    const job = this.#sibling;
    return this.#active() && !!job && !job.controller.signal.aborted && !job.done &&
      (job.value?.stage.proofCurrent() ?? true);
  }

  constructor(options: HistorySyncOptions) {
    this.#options = options;
    this.#cache = options.eventStore;
    const changed = (wrap: NostrEvent, removed: boolean) => {
      if (wrap.kind !== GIFT_WRAP_KIND || this.signal.aborted) return;
      const frozen = (job?: Attempt) => {
        for (const source of job?.frozen.values() ?? []) {
          if (source.author !== wrap.pubkey) continue;
          const event = exactEvent(wrap, source);
          if (!event) continue;
          if (!removed && source.info.type === "dissolved") void this.#routeTerminal(source.info, event, wrap);
          return true;
        }
        return false;
      };
      const siblingChanged = !!frozen(this.#sibling);
      if (siblingChanged) cancel(this.#sibling);
      const deepEvidence = this.deepRekeyKeys().some((keys) => {
        const author = keys.nextBaseRekey.key.pk;
        return author === wrap.pubkey && !!exactEvent(wrap, exactSource(keys, author));
      });
      const deepChanged = !!frozen(this.#deep) || (deepEvidence && !this.#deep?.pending);
      if (deepChanged) cancel(this.#deep);
      if (deepChanged || siblingChanged) this.#notify();
    };
    this.#sub.add(this.#cache.insert$.subscribe((wrap) => changed(wrap, false)));
    this.#sub.add(this.#cache.remove$.subscribe((wrap) => changed(wrap, true)));
    if (options.envelopes) {
      this.#sub.add(options.envelopes.changes$.subscribe((change) => this.#durableChanged(change)));
    }
  }

  #view(): HistoryView {
    const { material, authority, authorityPhase, lifecycle } = this.#options.runtime;
    return {
      material: material.value,
      state: authority.current.state,
      live: authorityPhase.value === "live",
      active: lifecycle.active,
      ...this.#options.floors(),
    };
  }

  #durableChanged(change: EnvelopeChange): void {
    if (this.signal.aborted || change.evidenceChanged === false) return;
    const jobs = [this.#deep, this.#sibling];
    let invalidated = false;
    for (const job of jobs) {
      if (!job || job.controller.signal.aborted) continue;
      for (const receipt of job.durable.values()) {
        if (change.partition && change.partition !== receipt.partition) continue;
        if (change.wrapAddress && change.wrapAddress !== receipt.author) continue;
        if (receipt.source && change.sourceKeys && !change.sourceKeys.includes(receipt.source)) continue;
        // A proposal's own persistence adds its already captured exact signed input, not new authority.
        if (
          change.wrapIds?.length && receipt.ids &&
          (change.type === "inserted" || change.type === "updated") &&
          change.wrapIds.every((id) => receipt.ids!.has(id))
        ) continue;
        if (
          change.type === "removed" && change.wrapIds?.length && receipt.ids &&
          change.wrapIds.every((id) => !receipt.ids!.has(id))
        ) continue;
        cancel(job);
        invalidated = true;
        break;
      }
    }
    if (invalidated) this.#notify();
  }

  #notify(): void {
    if (this.#proofNotifyQueued || this.signal.aborted) return;
    this.#proofNotifyQueued = true;
    queueMicrotask(() => {
      this.#proofNotifyQueued = false;
      if (this.signal.aborted) return;
      this.start();
      this.#changes.next();
    });
  }

  #rootIdentity(material: JoinMaterial): string {
    if (this.#rootCache?.material === material) return this.#rootCache.identity;
    const identity = historyDigest([
      rootInput(material),
      sortedRoots(material).map(archiveInput).map(canonicalJson).sort(),
    ]);
    this.#rootCache = { material, identity };
    return identity;
  }

  #relayIdentity(): string {
    return canonicalJson([...new Set(this.#options.transport.relays)].sort());
  }

  /** Re-evaluate dependency selectors, not whole-state emissions or rolling membership. */
  start(): void {
    if (this.signal.aborted) return;
    const view = this.#view();
    if (!view.active) {
      cancel(this.#adjacent);
      cancel(this.#archive);
      cancel(this.#deep);
      cancel(this.#sibling);
      return;
    }
    const root = this.#rootIdentity(view.material);
    const relays = this.#relayIdentity();
    this.#startAdjacent(view, historyDigest([rootInput(view.material), relays]));
    const sibling = this.#sibling;
    if (
      sibling && !sibling.controller.signal.aborted && this.#siblingView &&
      (!authorityInput(view, this.#siblingView) || root !== this.#rootIdentity(this.#siblingView.material) ||
        relays !== sibling.relays)
    ) {
      cancel(sibling);
      this.#notify();
    }
    const runArchive = view.live && this.#options.mode === "background";
    const archiveId = historyDigest([root, relays]);
    if (this.#archive && (!runArchive || this.#archive.id !== archiveId)) cancel(this.#archive);
    if (runArchive && !this.#archive?.pending && (!this.#archive || this.#archive.controller.signal.aborted)) {
      const job = this.#archive = attempt(archiveId);
      this.#collectArchives(view, job);
    }
    if (runArchive) this.#enqueueData();
    const runDeep = view.live && !view.unresolved && !!this.#options.signer.nip44 && this.deepRekeyKeys().length > 0;
    const deepId = historyDigest([root, this.#options.mode === "off" ? null : relays]);
    const prior = this.#deep;
    if (prior && (!runDeep || prior.id !== deepId || (this.#deepView && !authorityInput(view, this.#deepView)))) {
      cancel(prior);
    }
    if (!runDeep || prior?.pending || (prior && !prior.controller.signal.aborted && (prior.done || prior.timer))) {
      return;
    }
    const job = this.#deep = attempt(deepId, prior && !prior.controller.signal.aborted ? prior.count + 1 : 1);
    this.#deepView = view;
    this.#runDeep(view, job);
  }

  /** Terminal cancellation does not dispose the shared transport or material ledger. */
  dispose(): void {
    this.#scope.abort();
    this.#sub.unsubscribe();
    cancel(this.#archive);
    cancel(this.#adjacent);
    cancel(this.#deep);
    cancel(this.#sibling);
    this.#changes.complete();
  }

  /** Await the finite owners, including already admitted ingress and proposal acknowledgments. */
  async drain(): Promise<void> {
    await Promise.allSettled([
      this.#local,
      this.#terminal,
      this.#data,
      this.#archive?.pending,
      this.#adjacent?.pending,
      this.#deep?.pending,
      this.#sibling?.pending,
      ...this.#network,
    ]);
  }

  /** Keep exact adjacent rekey proof live even when bulk history is disabled. */
  #startAdjacent(view: HistoryView, id: string): void {
    if (this.#options.mode !== "off") return; // The archive owner already reads this exact plane.
    const previous = this.#adjacent;
    if (previous?.id === id && (previous.done || !previous.controller.signal.aborted)) return;
    cancel(previous);
    if (!view.live) return;
    const material = acceptedPredecessor(view.material);
    if (!material) return;
    const job = this.#adjacent = attempt(id);
    const keys = deriveConcordKeys(material, []);
    const author = keys.nextBaseRekey.key.pk;
    if (this.#options.predecessorAcquired?.(author)) return;
    const deadline = new AbortController();
    const timer = setTimeout(() => deadline.abort(), ADJACENT_PROOF_DEADLINE_MS);
    job.pending = this.#fetch(keys, author, job, "first", deadline.signal, true)
      .then(() => {
        if (!job.controller.signal.aborted) job.done = true;
        cancel(job);
        this.#notify();
      })
      .finally(() => {
        clearTimeout(timer);
        job.pending = undefined;
      });
  }

  /** An observed delegated adjacent candidate may need exact predecessor Control (CORD-04 §5). */
  async recoverPredecessorControl(keys: ConcordKeys, signal: AbortSignal): Promise<boolean> {
    const view = this.#view();
    const prior = acceptedPredecessor(view.material);
    if (!prior || !sameHistoryPair(prior, keys.material) || !this.#active() || signal.aborted) return false;
    const job = attempt(controlPairScope(keys.material));
    const deadline = new AbortController();
    const timer = setTimeout(() => deadline.abort(), ADJACENT_PROOF_DEADLINE_MS);
    try {
      return await this.#fetch(keys, keys.control.pk, job, "first", AbortSignal.any([signal, deadline.signal]), true);
    } finally {
      clearTimeout(timer);
      cancel(job);
    }
  }

  /** Held capabilities may support reads without constituting an accepted lineage. */
  historicalRoots(): HeldRoot[] {
    return sortedRoots(this.#view().material);
  }

  /** Only this staging lane reads before the immediate predecessor. */
  deepRekeyKeys(): ConcordKeys[] {
    const material = this.#view().material;
    const input = this.#rootIdentity(material);
    if (input !== this.#capabilities?.input) {
      const keys = acceptedForkEdges(material).slice(1).map(({ parent }) => deriveConcordKeys(parent, []));
      this.#capabilities = { input, keys };
    }
    return this.#capabilities.keys;
  }

  /** Exact adjacent rekey plane, never an arbitrary or tentative historical root. */
  predecessorPlane(author: string): PlaneInfo | undefined {
    const prior = acceptedPredecessor(this.#view().material);
    if (!prior) return;
    try {
      const keys = deriveConcordKeys(prior, []);
      return keys.nextBaseRekey.key.pk === author ? keys.planes.get(author) : undefined;
    } catch {
      return;
    }
  }

  /** A local correction remains possible when optional network backfill is disabled. */
  replayLocalPredecessor(): Promise<void> {
    if (this.#local || this.signal.aborted) return this.#local ?? Promise.resolve();
    const material = this.#view().material;
    const prior = acceptedPredecessor(material);
    if (!prior) return Promise.resolve();
    const keys = deriveConcordKeys(prior, []);
    const author = keys.nextBaseRekey.key.pk;
    const route = this.#options.ingress.route;
    this.#local = (async () => {
      const rows = await this.#replay(keys, author, this.signal);
      if (!rows) return;
      for (const { wrap, decoded } of rows) {
        const info = this.predecessorPlane(author);
        if (!info || !sameHistoryPair(material, this.#view().material) || !this.#active()) return;
        await route(info, decoded, undefined, wrap);
      }
    })().finally(() => this.#local = undefined);
    return this.#local;
  }

  /** Exact bounded local Control evidence for a predecessor authority check. */
  cachedControl(keys: ConcordKeys): DecodedEvent[] {
    return this.#localRows(keys, keys.control.pk)?.map(({ decoded }) => decoded) ?? [];
  }

  #active(): boolean {
    return !this.signal.aborted && this.#view().active;
  }

  #routeTerminal(info: PlaneInfo, event: DecodedEvent, wrap?: NostrEvent): Promise<void> {
    if (this.#terminal) return this.#terminal;
    if (!this.#active()) return Promise.resolve();
    const terminal = Promise.resolve().then(async () => {
      if (this.#active()) await this.#options.ingress.route(info, event, undefined, wrap);
    }).catch((cause) => {
      if (this.#active()) this.#options.log?.("historical dissolution delivery failed: %O", cause);
    }).finally(() => this.#terminal = undefined);
    this.#terminal = terminal;
    return terminal;
  }

  #localRows(keys: ConcordKeys, author: string): ExactHistoryRead["events"] | undefined {
    const info = keys.planes.get(author);
    if (!info) return;
    const source = exactSource(keys, author);
    const events = this.#cache.getByFilters({ authors: [author], kinds: [GIFT_WRAP_KIND], limit: SOURCE_ROWS + 1 });
    if (events.length > SOURCE_ROWS) {
      this.#options.log?.("historical exact source row budget exhausted");
      return;
    }
    const decoded: Array<ExactHistoryRead["events"][number]> = [];
    let bytes = 0;
    for (const wrap of events) {
      bytes += wireSize(wrap);
      if (bytes > SOURCE_BYTES) {
        this.#options.log?.("historical exact source byte budget exhausted");
        return;
      }
      if (wrap.pubkey !== author) continue;
      const event = exactEvent(wrap, source);
      if (event) decoded.push({ wrap, decoded: event });
    }
    return decoded;
  }

  async #replay(
    keys: ConcordKeys,
    author: string,
    signal: AbortSignal,
  ): Promise<ExactHistoryRead["events"] | undefined> {
    const store = this.#options.envelopes;
    const info = keys.planes.get(author);
    if (!info) return;
    const durable = store
      ? await readHistoryEvidence(store, keys, author, info, { rows: SOURCE_ROWS, bytes: SOURCE_BYTES }, signal)
      : [];
    signal.throwIfAborted();
    const local = this.#localRows(keys, author);
    if (!durable || !local) return;
    const rows = new Map(local.map((row) => [row.wrap.id, row]));
    const source = exactSource(keys, author);
    let bytes = local.reduce((total, { wrap }) => total + wireSize(wrap), 0);
    for (const wrap of durable) {
      const existing = rows.get(wrap.id);
      if (existing) {
        for (const relay of getSeenRelays(wrap) ?? []) addSeenRelay(existing.wrap, relay);
        continue;
      }
      if (rows.size >= SOURCE_ROWS || (bytes += wireSize(wrap)) > SOURCE_BYTES) return;
      const decoded = decodeReceivedWrap(wrap, source.info);
      if (!decoded) return; // A durable proof row that cannot be authenticated is not complete evidence.
      if (!matchesSource(decoded, source)) continue;
      rows.set(wrap.id, { wrap, decoded });
    }
    return [...rows.values()];
  }

  readonly #network = new Set<Promise<unknown>>();

  #fetch(
    keys: ConcordKeys,
    author: string,
    job: Attempt,
    policy: "all" | "first" | "settled",
    acquisition?: AbortSignal,
    ingress = false,
  ): Promise<boolean> {
    const info = keys.planes.get(author)!;
    // Snapshot the live relay set so the request and its coverage verdict agree.
    const base = { ...this.#options.transport };
    // AUTH and replay are isolated to the exact stage. Start with a bounded local snapshot, not the full signed cache.
    const local = this.#localRows(keys, author);
    if (!local) return Promise.resolve(false);
    const eventStore = new EventStore();
    const known = new Set<string>();
    const source = exactSource(keys, author);
    let bytes = 0;
    for (const { wrap } of local) {
      known.add(wrap.id);
      bytes += wireSize(wrap);
    }
    const signers = new StreamSigners();
    signers.register([keys.nextBaseRekey.key, keys.dissolved, ...(keys.control.signing ? [keys.control.signing] : [])]);
    const controller = new AbortController();
    const signal = AbortSignal.any([
      controller.signal,
      job.controller.signal,
      this.signal,
      ...(acquisition ? [acquisition] : []),
    ]);
    let complete!: (value: boolean) => void;
    const threshold = new Promise<boolean>((resolve) => complete = resolve);
    const run = () => {
      const stream = streamAuthorIngress(
        {
          ...base,
          eventStore,
          signers,
          signal: AbortSignal.any([signal, base.signal]),
          route: (plane, event, report, wrap) => {
            if (signal.aborted || !this.#active()) return;
            if (plane.type === "dissolved") return this.#routeTerminal(plane, event, wrap);
            if (ingress && (plane.type === "control" || this.predecessorPlane(author))) {
              return this.#options.ingress.route(plane, event, report, wrap);
            }
          },
          onRouteAdmission: (_plane, event, wrap) => {
            if (signal.aborted) return;
            if (!known.has(event.wrapId)) {
              bytes += wireSize(wrap);
              if (known.size >= SOURCE_ROWS || bytes > SOURCE_BYTES) {
                controller.abort(new SyncIngressOverflow("Historical proof exceeds its source budget"));
                return;
              }
              known.add(wrap.id);
            }
            // Only the stage proof owns this exact signed input; do not route
            // candidate Control or rekey into the active material.
            const stored = this.#cache.add(wrap);
            if (stored) { for (const relay of getSeenRelays(wrap) ?? []) addSeenRelay(stored, relay); }
          },
        },
        [author],
        new Map([[author, info]]),
        {
          requireAcknowledgment: ingress,
          proof: { select: (event) => matchesSource(event, source), maxScannedPerRelay: SOURCE_ROWS * 2 },
        },
        "incoming",
      );
      const clean = stream.events$.subscribe((event) => {
        if (event.type === "clean-relay" && policy === "first" && !signal.aborted) complete(true);
      });
      return stream.settled.finally(() => clean.unsubscribe());
    };
    let running: ReturnType<typeof run> | undefined;
    const pending = this.#options.scheduler.schedule(
      policy === "all" ? "history" : "authority",
      (transportSignal) => {
        const stop = () => controller.abort();
        transportSignal.addEventListener("abort", stop, { once: true });
        running = run();
        // Like incomingCore, track the two bounded sibling tails after a clean source
        // but release scheduler capacity for unrelated current authority.
        return (policy === "first" ? Promise.race([running, threshold]) : running)
          .finally(() => transportSignal.removeEventListener("abort", stop));
      },
      signal,
    ).then(async ({ result }) => {
      await result;
      const batch = await running!;
      const outcomes = Object.values(batch.relays);
      return policy !== "all"
        ? outcomes.some(({ state }) => state === "complete")
        : batch.complete && new Set(base.relays).size === outcomes.length;
    }).catch((cause) => {
      if (
        cause instanceof SyncStreamError && policy !== "all" && !signal.aborted &&
        cause.batch.persistenceFailed === 0 && cause.batch.unclassified === 0 &&
        !cause.errors.some((error) => error instanceof SyncIngressOverflow)
      ) {
        return Object.values(cause.batch.relays).some(({ state }) => state === "complete");
      }
      return false;
    }).then((clean) => complete(!signal.aborted && clean)).finally(() => eventStore.dispose());
    this.#network.add(pending);
    void pending.finally(() => this.#network.delete(pending));
    return threshold;
  }

  #arena(job: Attempt, policy: "all" | "first" | "settled" | "local", signal?: AbortSignal) {
    const sources = new Map<string, Promise<ExactHistoryRead | undefined>>();
    const evidence: HistoryProofEvidence[] = [];
    let rows = ATTEMPT_ROWS;
    let bytes = ATTEMPT_BYTES;
    const acquire = (keys: ConcordKeys, author: string, local = false): Promise<ExactHistoryRead | undefined> => {
      const info = keys.planes.get(author);
      if (!info || job.controller.signal.aborted || signal?.aborted) return Promise.resolve(undefined);
      const source = `${info.type}:${author}:${info.type === "dissolved" ? "" : controlPairScope(keys.material)}`;
      let running = sources.get(source);
      if (running) return running;
      if (sources.size >= PROOF_SOURCES) return Promise.resolve(undefined);
      running = (async () => {
        const clean = local || policy === "local" || await this.#fetch(keys, author, job, policy, signal);
        if (job.controller.signal.aborted || signal?.aborted) return;
        const receipts = this.#options.envelopes
          ? historyProofPartitions(info).map((partition) => ({
            partition,
            author,
            source: partition === "dissolved" ? undefined : sourceKey(historyEnvelopeSource(keys, author, info)),
            ids: undefined as ReadonlySet<string> | undefined,
          }))
          : [];
        for (const receipt of receipts) job.durable.set(`${receipt.partition}:${source}`, receipt);
        const work = signal ? AbortSignal.any([signal, job.controller.signal]) : job.controller.signal;
        const exact = await this.#replay(keys, author, work);
        if (work.aborted) return;
        if (!exact) return;
        for (const { wrap } of exact) {
          if (--rows < 0 || (bytes -= wireSize(wrap)) < 0) {
            this.#options.log?.("historical exact attempt evidence budget exhausted");
            return;
          }
        }
        if (info.type === "control" || info.type === "rekey") {
          for (const row of exact) evidence.push({ material: keys.material, ...row });
        }
        const ids = historyDigest([source, exact.map(({ wrap }) => wrap.id).sort()]);
        job.frozen.set(source, exactSource(keys, author));
        for (const receipt of receipts) receipt.ids = new Set(exact.map(({ wrap }) => wrap.id));
        return {
          events: exact,
          complete: clean,
          proof: { id: ids, current: () => !job.controller.signal.aborted && this.#active() },
        };
      })();
      sources.set(source, running);
      return running;
    };
    return { acquire, evidence };
  }

  #current(captured: HistoryView, job: Attempt, requireLive: boolean, relays: string | undefined): boolean {
    const current = this.#view();
    return this.#active() && !job.controller.signal.aborted && (!requireLive || current.live) &&
      this.#rootIdentity(current.material) === this.#rootIdentity(captured.material) &&
      authorityInput(captured, current) && (relays === undefined || relays === this.#relayIdentity());
  }

  #retry(job: Attempt, retry: () => void, canRetry: boolean): void {
    if (job.controller.signal.aborted || !this.#active()) return;
    if (!canRetry || job.count >= MAX_RETRIES) {
      job.done = true;
      return;
    }
    job.timer = setTimeout(() => {
      job.timer = undefined;
      retry();
    }, job.count * 1000);
  }

  #runDeep(view: HistoryView, job: Attempt): void {
    const { material, state, settled } = view;
    const local = this.#options.mode === "off";
    const relays = local ? undefined : this.#relayIdentity();
    const alive = () => this.#current(view, job, true, relays);
    const deadline = new AbortController();
    const signal = AbortSignal.any([job.controller.signal, deadline.signal]);
    const timer = setTimeout(() => deadline.abort(), SIGNER_DEADLINE_MS);
    const { acquire, evidence } = this.#arena(job, local ? "local" : "all", signal);
    const keys = deriveConcordKeys(material, []);
    job.pending = (async () => {
      const dissolved = await acquire(keys, keys.dissolved.pk);
      const tombstone = dissolved?.events.find(({ decoded }) => isDissolution(decoded.rumor, material));
      if (tombstone && alive()) {
        await this.#routeTerminal(
          keys.planes.get(keys.dissolved.pk)!,
          tombstone.decoded,
          tombstone.wrap,
        );
        return false;
      }
      const stage = await stageDeepCorrection(historyForkProof({
        accepted: material,
        edges: acceptedForkEdges(material),
        captured: state,
        settled,
        self: this.#options.self,
        signer: this.#options.signer,
        signal,
        alive,
        acquire,
      }));
      clearTimeout(timer);
      if (!alive()) {
        // A changed authority receipt can be observed before its view
        // notification (for example, while an invalidated save restores).
        // Retire this capture; do not latch it as a completed attempt.
        cancel(job);
        return false;
      }
      if (stage.kind === "dissolved") {
        const wrap = this.#cache.getEvent(stage.event.wrapId);
        await this.#routeTerminal(keys.planes.get(keys.dissolved.pk)!, stage.event, wrap);
        return false;
      }
      if (stage.kind !== "ready") {
        if (stage.kind === "parked") this.#options.log?.("historical continuation parked: %s", stage.reason);
        return stage.kind === "parked" || stage.kind === "cancelled";
      }
      if (
        stage.divergence.child.root_epoch >= material.root_epoch ||
        stage.final.material.root_epoch < material.root_epoch
      ) {
        return false;
      }
      const nextMaterial = archiveDisplacedTip({ ...stage.final.material, channels: material.channels }, material);
      const next = deriveConcordKeys(nextMaterial, stage.projection.state.channels, stage.final);
      const committed = await this.#options.commit(next, material, {
        ...stage.projection,
        state: { ...stage.projection.state, material: nextMaterial },
        evidence,
        proofCurrent: () => alive() && stage.proofCurrent(),
      });
      if (!committed && !alive()) cancel(job);
      return !committed;
    })().catch((cause) => {
      if (alive()) this.#options.log?.("historical continuation unavailable: %O", cause);
      return true;
    }).then((retry) => {
      clearTimeout(timer);
      job.pending = undefined;
      if (job.controller.signal.aborted) this.#notify();
      else this.#retry(job, () => this.start(), retry && !local);
    });
  }

  /** Nonblocking staging for the exact adjacent candidate delivered by root-rekey ranking. */
  prepareSibling(
    candidate: ConcordKeys,
    initial: JoinMaterial,
    state: CommunityState,
    events: readonly DecodedEvent[],
    ownerCorrection = false,
  ): PreparedHistorySibling | undefined {
    const view = this.#view();
    if (
      !this.#active() || view.unresolved || (!view.live && !ownerCorrection) || !sameHistoryPair(view.material, initial)
    ) return;
    const relays = this.#relayIdentity();
    const id = historyDigest([
      this.#rootIdentity(initial),
      rootInput(candidate.material),
      events.map(({ wrapId }) => wrapId).sort(),
      relays,
      ownerCorrection,
    ]);
    const previous = this.#sibling;
    const unchanged = previous?.id === id && this.#siblingView && authorityInput(view, this.#siblingView) &&
      !previous.controller.signal.aborted;
    if (!unchanged) cancel(previous);
    if (unchanged && previous.value?.stage.proofCurrent()) return previous.value;
    if (previous?.pending || (unchanged && (previous.timer || previous.done))) return;
    const job: SiblingAttempt = this.#sibling = { ...attempt(id, unchanged ? previous.count + 1 : 1), relays };
    this.#siblingView = view;
    const alive = () => this.#current(view, job, !ownerCorrection, relays);
    const next = deriveConcordKeys(archiveDisplacedTip(candidate.material, initial), []);
    // Incoming owner correction waits for a clean participating relay, not every slow peer.
    // Its detached tails can invalidate the receipt. A delegated correction remains a finite read.
    const transport = new AbortController();
    const { acquire, evidence } = this.#arena(job, ownerCorrection ? "first" : "settled", transport.signal);
    const predecessor = acceptedPredecessor(initial);
    if (predecessor) {
      const keys = deriveConcordKeys(predecessor, []);
      const author = keys.nextBaseRekey.key.pk;
      job.frozen.set(`predecessor:${author}`, exactSource(keys, author));
    }
    job.pending = (async () => {
      const dissolved = await acquire(next, next.dissolved.pk);
      if (!alive()) return;
      const tombstone = dissolved?.events.find(({ decoded }) => isDissolution(decoded.rumor, initial));
      if (tombstone) {
        await this.#routeTerminal(
          next.planes.get(next.dissolved.pk)!,
          tombstone.decoded,
          tombstone.wrap,
        );
        return;
      }
      if (!dissolved?.complete) return;
      const ancestors = explicitAncestors(next.material).map((parent) => deriveConcordKeys(parent, []));
      const sources = historyControlSources(next, ancestors);
      const prior: DecodedEvent[] = [];
      let tip: DecodedEvent[] = [];
      const receipts = [dissolved.proof];
      for (const source of sources) {
        // Do not turn optional ancestor acquisition into a startup barrier. A missing positive floor parks adoption.
        const historical = source !== sources.at(-1);
        const batch = await acquire(source, source.control.pk, historical);
        if (!alive() || !batch?.complete) return;
        receipts.push(batch.proof);
        const decoded = batch.events.map(({ decoded }) => decoded);
        if (historical) { for (const event of decoded) prior.push(event); }
        else tip = decoded;
      }
      const proofCurrent = () => alive() && receipts.every((receipt) => receipt.current());
      // A completed read with no verified winner Control does not justify
      // replacing a currently readable authority projection with an empty one.
      if (!tip.length && (state.everyone || state.metadata)) return;
      const stage = projectHistoryControl(next, tip, prior, [], view.settled, proofCurrent, false);
      if (stage && proofCurrent() && state.material.community_id === initial.community_id) {
        const prior = predecessor && deriveConcordKeys(predecessor, []);
        if (prior && !await acquire(prior, prior.nextBaseRekey.key.pk, true)) return;
        if (proofCurrent()) job.value = { next, stage: { ...stage, evidence } };
      }
    })().catch((cause) => {
      if (alive()) this.#options.log?.("historical sibling unavailable: %O", cause);
    }).finally(() => {
      job.pending = undefined;
      if (!job.value) transport.abort();
      if (job.value || job.controller.signal.aborted) this.#notify();
      else this.#retry(job, () => this.#notify(), true);
      if (job.done) this.#notify();
    });
    return undefined;
  }

  #collectArchives(view: HistoryView, job: Attempt): void {
    const { material } = view;
    const signal = job.controller.signal;
    const alive = () => this.#active() && !signal.aborted;
    const roots = sortedRoots(material);
    const requested = roots.slice(0, ARCHIVE_LIMIT);
    const coordinates = new Set(requested.map(archiveCoordinate));
    let changed = false;
    for (const key of this.#archives.keys()) {
      if (!coordinates.has(key)) changed = this.#archives.delete(key) || changed;
    }
    if (changed) this.#planes = undefined;
    job.pending = (async () => {
      const prior = acceptedPredecessor(material);
      if (prior) {
        const keys = deriveConcordKeys(prior, []);
        const author = keys.nextBaseRekey.key.pk;
        await this.#fetch(keys, author, job, "all", undefined, true);
      }
      for (const held of requested) {
        if (!alive()) return;
        const id = archiveCoordinate(held);
        try {
          const archive = archiveMaterial(material, held);
          const keys = deriveConcordKeys(archive, []);
          await this.#fetch(keys, keys.control.pk, job, "all", undefined, true);
          if (!alive()) return;
          const rows = await this.#replay(keys, keys.control.pk, signal);
          if (!rows) continue;
          this.#archives.set(id, archiveChannels(archive, rows.map(({ decoded }) => decoded)));
          this.#planes = undefined;
          this.#enqueueData();
          this.#notify();
        } catch (cause) {
          if (alive()) this.#options.log?.("historical channel discovery unavailable: %O", cause);
        }
      }
      if (roots.length > ARCHIVE_LIMIT) this.#options.log?.("historical channel discovery scope exceeds budget");
    })().catch((cause) => {
      if (alive()) this.#options.log?.("historical replay unavailable: %O", cause);
    }).finally(() => {
      job.pending = undefined;
      if (signal.aborted) this.#notify();
    });
  }

  #enqueueData(): void {
    if (this.#data || !this.#active()) return;
    const relays = this.#relayIdentity();
    const planes = this.historicalChannelPlanes(true);
    for (const author of this.#covered.keys()) if (!planes.has(author)) this.#covered.delete(author);
    const picked = new Map<string, PlaneInfo>();
    const inputs = new Map<string, string>();
    for (const [author, info] of planes) {
      const id = canonicalJson([relays, info.retiredAt, info.beforeMs]);
      if (this.#covered.get(author) === id) continue;
      picked.set(author, info);
      inputs.set(author, id);
      if (picked.size >= MAX_DATA_BATCH) break;
    }
    if (!picked.size) return;
    for (const [author, id] of inputs) this.#covered.set(author, id);
    // One bounded history data producer. Failures remain covered for this exact attempt only; a new relay or
    // cutoff scope retries them while avoiding a reconnect loop on a consistently unavailable peer.
    this.#data = this.#options.data([...picked.keys()], picked).catch((cause) => {
      if (this.#active()) this.#options.log?.("historical data incomplete: %O", cause);
    }).finally(() => {
      this.#data = undefined;
      if (this.#active() && this.#view().live) this.#enqueueData();
    });
  }

  /** Read descriptors include the strictest accepted archival retirement and conversion bounds. */
  historicalChannelPlanes(register = false): Map<string, PlaneInfo> {
    const { material, state: { channels } } = this.#view();
    const input = historyDigest([
      this.#rootIdentity(material),
      channels.map((c) => [c.channel_id, c.private, c.public_until]),
    ]);
    if (this.#planes?.input !== input) {
      const planes = new Map<string, PlaneInfo>();
      const signers: GroupKey[] = [];
      const fallback = channels.filter((channel) => !channel.private);
      const converted = new Map(
        channels.filter((channel) => channel.private && Number.isSafeInteger(channel.public_until))
          .map((channel) => [channel.channel_id, channel]),
      );
      const retired = new Map<string, number>();
      for (const root of this.retiredPublicRoots(material)) {
        const coordinate = canonicalJson([root.epoch, root.key]);
        retired.set(coordinate, Math.min(retired.get(coordinate) ?? Infinity, root.retired_at!));
      }
      const roots = sortedRoots(material);
      if (converted.size) {
        roots.push({
          key: material.community_root,
          epoch: material.root_epoch,
          control_pk: material.control_pk,
          control_root: material.control_root,
        });
      }
      for (const root of roots) {
        try {
          const definitions = new Map(fallback.map((channel) => [channel.channel_id, channel]));
          for (const [id, channel] of converted) definitions.set(id, { ...channel, private: false });
          for (const channel of this.#archives.get(archiveCoordinate(root)) ?? []) {
            definitions.set(channel.channel_id, channel);
          }
          const keys = deriveConcordKeys(archiveMaterial(material, root), [...definitions.values()]);
          for (const [id, key] of keys.channels) {
            if (root.epoch === material.root_epoch && !converted.has(id)) continue;
            const plane = archiveChannelPlane(keys, key.pk, retired.get(canonicalJson([root.epoch, root.key])))!;
            const cutoff = converted.get(id)?.public_until;
            if (typeof cutoff === "number") plane.beforeMs = cutoff;
            const old = planes.get(key.pk);
            if ((old?.retiredAt ?? Infinity) < (plane.retiredAt ?? Infinity)) continue;
            planes.set(key.pk, plane);
            signers.push(key);
          }
        } catch { /* Malformed archive reads must not block the accepted tip. */ }
      }
      this.#planes = { input, value: planes, signers };
    }
    if (register) this.#options.transport.signers.register(this.#planes.signers);
    return this.#planes.value;
  }

  /** An ambiguous or tentative Control pair cannot tighten a public plane's retirement bound. */
  retiredPublicRoots(material: JoinMaterial = this.#view().material): HeldRoot[] {
    return retiredPublicRoots(material);
  }

  /** Reconstruct historical cutoff descriptors even for channels deleted from today's Control. */
  channelCutoffs(id: string, material: JoinMaterial = this.#view().material): Map<string, PlaneInfo> {
    const planes = new Map<string, PlaneInfo>();
    for (const held of this.retiredPublicRoots(material)) {
      try {
        const keys = deriveConcordKeys(archiveMaterial(material, held), [{ channel_id: id, name: "", private: false }]);
        const author = keys.channels.get(id)?.pk;
        if (!author) continue;
        const plane = archiveChannelPlane(keys, author, held.retired_at)!;
        if ((planes.get(author)?.retiredAt ?? Infinity) > plane.retiredAt!) planes.set(author, plane);
      } catch { /* Malformed records do not create a cutoff. */ }
    }
    const key = material.channels.find((key) => key.id === id);
    if (key) {
      try {
        for (const [author, plane] of deriveChannelKeys(material, key).planes) {
          if (plane.type === "channel" && plane.retiredAt !== undefined) planes.set(author, plane);
        }
      } catch { /* Malformed records do not create a cutoff. */ }
    }
    return planes;
  }

  /** Earliest valid bound for the existing scan/retention owner. */
  earliestChannelCutoff(material: JoinMaterial = this.#view().material): number | undefined {
    let earliest = Infinity;
    for (const held of [...this.retiredPublicRoots(material), ...material.channels.flatMap((key) => key.held ?? [])]) {
      if (Number.isSafeInteger(held.retired_at) && held.retired_at! >= 0) {
        earliest = Math.min(earliest, held.retired_at!);
      }
    }
    return Number.isFinite(earliest) ? earliest : undefined;
  }

  /** Opaque selector identity, not a source of authority. */
  channelCutoffRevision(material: JoinMaterial = this.#view().material): string {
    return historyDigest(
      [
        ...this.retiredPublicRoots(material).map(archiveInput),
        ...material.channels.flatMap((channel) =>
          (channel.held ?? []).flatMap((held) =>
            Number.isSafeInteger(held.retired_at) ? [[channel.id, held.epoch, held.key, held.retired_at]] : []
          )
        ),
      ].map(canonicalJson).sort(),
    );
  }
}
