// Exact historical proof reads (CORD-04 §5, CORD-06 §§2–3): bounded local, durable and network acquisition of one
// exact source plane (a predecessor rekey, an archived Control pair or a dissolution plane), isolated from the
// active material. Ranking and staging stay with the history engine.
import { bytesToHex, hexToBytes } from "@noble/hashes/utils.js";
import { EventStore } from "applesauce-core";
import type { NostrEvent } from "applesauce-core/helpers/event";
import { addSeenRelay, getSeenRelays } from "applesauce-core/helpers/relays";
import { epochKeyCommitment } from "../../helpers/crypto.ts";
import { GIFT_WRAP_KIND } from "../../helpers/gift-wrap.ts";
import { type ConcordKeys, deriveConcordKeys, type PlaneInfo } from "../../helpers/keys.ts";
import { parseRekeyResult, ROOT_SCOPE_HEX } from "../../helpers/rekey.ts";
import type { DecodedEvent, JoinMaterial } from "../../types.ts";
import { StreamSigners } from "../runtime/auth.ts";
import { sourceKey } from "../storage/envelopes/evidence.ts";
import type { ConcordEnvelopeStore } from "../storage/envelopes/store.ts";
import { acceptedPredecessor } from "./capabilities.ts";
import type { PlaneIngress, SyncRead } from "./context.ts";
import { historyEnvelopeSource, historyProofPartitions, readHistoryEvidence } from "./history-evidence.ts";
import { controlPairScope } from "./historical.ts";
import { type ExactHistoryRead, historyDigest, type HistoryProofEvidence } from "./history-proof.ts";
import { decodeReceivedWrap } from "./receive.ts";
import type { SyncScheduler } from "./scheduler.ts";
import { proofWireSize, streamAuthorIngress, SyncIngressOverflow, SyncStreamError } from "./sync-stream.ts";

const SOURCE_ROWS = 512;
const SOURCE_BYTES = 4 * 1024 * 1024;
const ATTEMPT_ROWS = 4096;
const ATTEMPT_BYTES = 16 * 1024 * 1024;
const PROOF_SOURCES = 128;

/** One cancellable history job and the exact evidence it froze into a proof. */
export interface Attempt {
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

/** A durable partition read whose later change invalidates the attempt. */
export interface DurableReceipt {
  partition: string;
  author: string;
  source?: string;
  ids?: ReadonlySet<string>;
}

/** One exact source plane; a rekey source is bound to its predecessor coordinate. */
export interface ExactSource {
  author: string;
  info: PlaneInfo;
  predecessor?: { epoch: bigint; commitment: string };
}

/** How a network acquisition completes: every relay, the first clean relay, or any settled clean relay. */
export type FetchPolicy = "all" | "first" | "settled";

/**
 * @param id The attempt's selector identity.
 * @param count Its retry count.
 * @returns A fresh attempt.
 */
export function attempt(id: string, count = 1): Attempt {
  return { id, controller: new AbortController(), count, done: false, frozen: new Map(), durable: new Map() };
}

/** Cancel an attempt and its retry timer. */
export function cancel(job?: Attempt): void {
  if (!job) return;
  clearTimeout(job.timer);
  job.controller.abort();
}

function wireSize(wrap: NostrEvent): number {
  return proofWireSize(wrap) ?? Infinity;
}

/**
 * @param keys The source's keys.
 * @param author The source plane address.
 * @returns The exact source, bound to its predecessor coordinate for a rekey plane.
 */
export function exactSource(keys: ConcordKeys, author: string): ExactSource {
  const info = keys.planes.get(author)!;
  if (info.type !== "rekey") return { author, info };
  const epoch = BigInt(keys.material.root_epoch);
  const commitment = bytesToHex(epochKeyCommitment(epoch, hexToBytes(keys.material.community_root)));
  return { author, info, predecessor: { epoch, commitment } };
}

/**
 * @param wrap A signed wrap.
 * @param source The exact source.
 * @returns The verified event when it belongs to the exact source.
 */
export function exactEvent(wrap: NostrEvent, source: ExactSource): DecodedEvent | null {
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

/** What a {@link PredecessorProofReader} reads through. */
export interface PredecessorProofReaderOptions {
  /** The held community transport; its event store is the signed-wrap cache. */
  transport: SyncRead;
  /** Routes recovered predecessor and dissolution evidence into the community stores. */
  ingress: PlaneIngress;
  /** Durable proof recovery; no plaintext or preferred-rumor projection supplies proof. */
  envelopes?: ConcordEnvelopeStore;
  scheduler: SyncScheduler;
  /** The history engine's cancellation. */
  signal: AbortSignal;
  /** Whether the engine's committed view is still active. */
  active: () => boolean;
  /** The accepted material, for the exact adjacent predecessor plane. */
  material: () => JoinMaterial;
  log?(format: string, ...args: unknown[]): void;
}

/** A frozen per-attempt acquisition arena: deduplicated exact sources within one row and byte budget. */
export interface ProofArena {
  acquire: (keys: ConcordKeys, author: string, local?: boolean) => Promise<ExactHistoryRead | undefined>;
  evidence: HistoryProofEvidence[];
}

/** Bounded exact proof reads for one history engine; it never routes candidate Control into the active material. */
export class PredecessorProofReader {
  readonly #options: PredecessorProofReaderOptions;
  readonly #cache: EventStore;
  readonly #network = new Set<Promise<unknown>>();
  #terminal?: Promise<void>;

  constructor(options: PredecessorProofReaderOptions) {
    this.#options = options;
    this.#cache = options.transport.eventStore;
  }

  /** Network acquisitions and the terminal delivery still running. */
  pending(): Promise<unknown>[] {
    return [this.#terminal, ...this.#network].filter((work): work is Promise<unknown> => work !== undefined);
  }

  #active(): boolean {
    return !this.#options.signal.aborted && this.#options.active();
  }

  /** Exact adjacent rekey plane, never an arbitrary or tentative historical root. */
  predecessorPlane(author: string): PlaneInfo | undefined {
    const prior = acceptedPredecessor(this.#options.material());
    if (!prior) return;
    try {
      const keys = deriveConcordKeys(prior, []);
      return keys.nextBaseRekey.key.pk === author ? keys.planes.get(author) : undefined;
    } catch {
      return;
    }
  }

  /** Exact bounded local Control evidence for a predecessor authority check. */
  cachedControl(keys: ConcordKeys): DecodedEvent[] {
    return this.localRows(keys, keys.control.pk)?.map(({ decoded }) => decoded) ?? [];
  }

  /** CORD-02 §9: deliver one verified dissolution at a time while the engine is active. */
  routeTerminal(info: PlaneInfo, event: DecodedEvent, wrap?: NostrEvent): Promise<void> {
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

  /** The exact source's verified rows in the signed cache, or undefined past its row or byte budget. */
  localRows(keys: ConcordKeys, author: string): ExactHistoryRead["events"] | undefined {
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

  /** Local and durable exact rows, or undefined when either is incomplete or exceeds its budget. */
  async replay(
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
    const local = this.localRows(keys, author);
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

  /**
   * Acquire one exact source from the network into the signed cache.
   * @param jobSignal The owning attempt's cancellation.
   * @param ingress Route recovered Control and adjacent predecessor evidence into the community stores.
   * @returns Whether the acquisition met its policy's clean-coverage threshold.
   */
  fetch(
    keys: ConcordKeys,
    author: string,
    jobSignal: AbortSignal,
    policy: FetchPolicy,
    acquisition?: AbortSignal,
    ingress = false,
  ): Promise<boolean> {
    const info = keys.planes.get(author)!;
    // Snapshot the live relay set so the request and its coverage verdict agree.
    const base = { ...this.#options.transport };
    // AUTH and replay are isolated to the exact stage. Start with a bounded local snapshot, not the full signed cache.
    const local = this.localRows(keys, author);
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
      jobSignal,
      this.#options.signal,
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
            if (plane.type === "dissolved") return this.routeTerminal(plane, event, wrap);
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

  /**
   * Open an acquisition arena for one attempt: each exact source is read once, frozen into the attempt and charged to
   * its shared row and byte budget.
   */
  arena(job: Attempt, policy: FetchPolicy | "local", signal?: AbortSignal): ProofArena {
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
        const clean = local || policy === "local" ||
          await this.fetch(keys, author, job.controller.signal, policy, signal);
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
        const exact = await this.replay(keys, author, work);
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
}
