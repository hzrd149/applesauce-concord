import { errorMessage } from "../../logger.ts";
// CORD-04 §7 Pins (Interaction with deletion): when a pinned message's own author deletes it, a curator with
// PIN_MESSAGES republishes the Pin List without that entry so every reader, not only readers who saw the deletion,
// stops seeing it. Phase 1 duty ownership (D-09): the single owner of every timer and retry here is the community's
// DutyScope; this module creates no timer of its own and stores no duty. Duties are derived from verified state each
// time the head, the channel inputs or the authority change, keyed by channel, selected head hash and cutoff revision,
// so a new head or a cutoff revision supersedes old work. Internal: not exported from any barrel.
import { BehaviorSubject, distinctUntilChanged, map, merge, type Observable, type Subscription } from "rxjs";
import type { Rumor } from "applesauce-core/helpers/event";

import { describePinList, encodePinList, type PinListRead, type PinProof } from "../../helpers/pins.ts";
import { type PinUpkeepPlan, planPinUpkeep } from "../../helpers/pin-upkeep.ts";
import type { CommunityState, ConcordSyncPhase } from "../../types.ts";
import { logger } from "../../logger.ts";
import { DutyCancelledError, type DutyOptions, type DutyScope } from "../runtime/lifecycle.ts";
import { asValueStream, type ValueStream } from "../runtime/value-stream.ts";
import type { ChannelEffects } from "../channels/envelope-timeline.ts";
import type { PinListPublisher, PinListReader, PinListSealKey } from "./pin-list.ts";

/**
 * The default window a witness (a holder who did not pin the message) waits before acting, in milliseconds, so the
 * pinner usually publishes first and the witnesses' re-check finds a moved head.
 */
export const PIN_UPKEEP_WITNESS_DELAY_MS: { min: number; max: number } = { min: 5_000, max: 30_000 };
/** Extra lifetime a duty gets beyond its delay: the duty scope measures lifetime from the first request. */
export const PIN_UPKEEP_GRACE_MS = 30_000;
/**
 * The most upkeep publications one channel may make inside a sliding window, so a hostile holder replaying heads cannot
 * turn upkeep into a publication storm. Upkeep beyond it is deferred, never dropped.
 */
export const PIN_UPKEEP_RATE_LIMIT: { max: number; windowMs: number } = { max: 4, windowMs: 600_000 };
/** The most message ids {@link PinMaintainer.notePinned} keeps per channel (a Pin List holds at most 25 entries). */
const MAX_PINNED_IDS = 25;
/** The most channels {@link PinMaintainer.notePinned} keeps ids for; the oldest channel is dropped first. */
const MAX_PINNED_CHANNELS = 256;
/** The most channels {@link PinMaintainer.noteRotation} keeps a mark for; the oldest channel is dropped first. */
const MAX_ROTATED_CHANNELS = 256;
const log = logger.extend("pin-upkeep");

/** Options an app passes to turn automatic Pin List upkeep off. */
export interface ConcordPinUpkeepOptions {
  /**
   * Automatic pin upkeep: omitting a self-deleted pin from the Pin List, refreshing a pinned message's edit proof and
   * refreshing a private channel's Pin List after a rekey. On by default; `false` disables it. `pins$` and `pins()` are
   * unaffected and keep hiding self-deleted pins locally.
   */
  pinUpkeep?: boolean;
}

/** Unresolved automatic upkeep for a channel's selected head; absence means no known obstacle. */
export type ConcordPinUpkeepStatus =
  & {
    readonly channelId: string;
    readonly headHash: string;
  }
  & (
    | { readonly status: "deferred"; readonly reason: "rate-limited"; readonly retryAt: number }
    | { readonly status: "blocked"; readonly reason: "private-era-list" }
    | { readonly status: "skipped"; readonly reason: "over-cap" }
    /** The last failed publication; the duty's bounded retry budget may already be exhausted. */
    | { readonly status: "error"; readonly error: unknown }
  );

/** Pin-domain inputs and the duty scope used by the upkeep worker. */
export interface PinMaintainerHost {
  /** The community's duty scope: the only owner of timers and retries. */
  duties(): DutyScope;
  /** The local user's pubkey. */
  self: string;
  /** The coherent projection; every revision, including a key-only one, re-derives the watched set. */
  view: ValueStream<{ readonly state: CommunityState }>;
  /** The community sync phase, which gates mutation readiness. */
  phase: ValueStream<ConcordSyncPhase>;
  /** Whether the local user may publish a Pin List now: not disposed or sealed, can sign Control, holds PIN_MESSAGES. */
  canWrite(): boolean;
  /**
   * A channel's admitted inputs, with the Edit proofs built from their retained, cutoff-checked rows; emits after a
   * cutoff advances, even if surviving rumor ids are unchanged.
   */
  channelInputs(channelId: string): Observable<ChannelEffects>;
  /** The community's Pin List reads: selected verified head, opened list, memoized verification and held keys. */
  reader: Pick<
    PinListReader,
    "pinList" | "headHash" | "headContent" | "verify" | "privateChannelKey" | "keyEpochs"
  >;
  /** Publishes a Pin List edition through the guarded required-acknowledgment path. */
  publisher: Pick<PinListPublisher, "publish">;
}

/** Tuning for {@link PinMaintainer}. */
export interface PinMaintainerOptions {
  /** Window a witness waits before acting, in milliseconds; defaults to {@link PIN_UPKEEP_WITNESS_DELAY_MS}. */
  witnessDelayMs?: { min: number; max: number };
  /** Most upkeep publications per channel in a sliding window; defaults to {@link PIN_UPKEEP_RATE_LIMIT}. */
  rateLimit?: { max: number; windowMs: number };
}

interface Watch {
  head: string;
  epochs: string;
  rumors: Rumor[];
  editProofs?: ReadonlyMap<string, PinProof>;
  /** Reconciliation of a retired source fences duties planned from earlier channel inputs. */
  cutoffRevision: number;
  waitingForInputs: boolean;
  sub?: Subscription;
}

/**
 * Keeps a community's Pin Lists free of messages their authors deleted and carrying the newest provable Edit of each
 * pinned message (CORD-04 §7).
 */
export class PinMaintainer {
  private readonly status = new BehaviorSubject<readonly ConcordPinUpkeepStatus[]>([]);
  /** Current channel/head obstacles, never an event history; retryAt uses Unix milliseconds. */
  readonly status$: ValueStream<readonly ConcordPinUpkeepStatus[]> = asValueStream(this.status);

  private clearFailure(channelId: string, headHash?: string): void {
    const failures = this.status.value.filter((failure) =>
      failure.channelId !== channelId || (headHash !== undefined && failure.headHash !== headHash)
    );
    if (failures.length !== this.status.value.length) this.status.next(failures);
  }

  private clearDeferral(channelId: string, headHash: string): void {
    if (this.status.value.some((value) => value.channelId === channelId && value.status === "deferred")) {
      this.clearFailure(channelId, headHash);
    }
  }

  private fail(failure: ConcordPinUpkeepStatus): void {
    if (this.disposed) return;
    this.status.next([...this.status.value.filter((value) => value.channelId !== failure.channelId), failure]);
  }
  private readonly watched = new Map<string, Watch>();
  private readonly subscription: Subscription;
  private readonly reader: PinMaintainerHost["reader"];
  private readonly witnessDelayMs: { min: number; max: number };
  private readonly rateLimit: { max: number; windowMs: number };
  /** Message ids this client pinned itself, per channel, insertion ordered so the oldest channel drops first. */
  private readonly pinned = new Map<string, Set<string>>();
  /** Times of this client's successful upkeep publications, per channel, within the rate-limit window. */
  private readonly published = new Map<string, number[]>();
  /** Channels this client just rekeyed, insertion ordered; the mark makes the next reseal of the channel immediate. */
  private readonly rotated = new Set<string>();
  private cutoffRevision = 0;
  private disposed = false;

  constructor(private readonly host: PinMaintainerHost, options: PinMaintainerOptions = {}) {
    this.reader = host.reader;
    this.witnessDelayMs = options.witnessDelayMs ?? PIN_UPKEEP_WITNESS_DELAY_MS;
    this.rateLimit = options.rateLimit ?? PIN_UPKEEP_RATE_LIMIT;
    // Re-derive the watched set only when something it depends on changed, not on every chat-driven state emission.
    this.subscription = merge(this.host.view, this.host.phase).pipe(
      map(() => this.signature()),
      distinctUntilChanged(),
    ).subscribe(() => this.reconcile());
  }

  /**
   * Stop watching and release every subscription. Armed duties belong to the scope; they stop being eligible here and
   * the scope drops them at once.
   */
  dispose(): void {
    if (this.disposed) return;
    this.disposed = true;
    this.subscription.unsubscribe();
    for (const watch of this.watched.values()) watch.sub?.unsubscribe();
    this.watched.clear();
    this.rotated.clear();
    this.host.duties().reevaluate();
    this.status.next([]);
    this.status.complete();
  }

  /** Calls {@link dispose} so `using` declarations release this at scope exit. */
  [Symbol.dispose](): void {
    this.dispose();
  }

  /**
   * Fence work planned from the old input snapshot of a channel whose source was retired, including a deletion
   * omission already in signing. The host must next emit its cutoff-filtered inputs, even if the rumor ids did not
   * change (an alternate source can keep the same Edit visible with a different seal).
   */
  invalidateChannelInputSource(channelId: string): void {
    if (this.disposed) return;
    const watch = this.watched.get(channelId);
    if (!watch) return;
    watch.cutoffRevision = ++this.cutoffRevision;
    watch.waitingForInputs = true;
    this.clearDeferral(channelId, watch.head);
    this.host.duties().reevaluate();
  }

  /**
   * Record that this client just rekeyed a private channel, so the reseal of its Pin List is a rotation duty that acts
   * at once instead of after the witness delay (CORD-04 §7: a Rotator SHOULD republish under the new key). The mark is
   * consumed by the next reseal request for the channel, holds at most 256 channels and is lost on restart, which only
   * costs latency.
   */
  noteRotation(channelId: string): void {
    this.rotated.delete(channelId);
    this.rotated.add(channelId);
    while (this.rotated.size > MAX_ROTATED_CHANNELS) {
      const oldest = this.rotated.values().next().value;
      if (oldest === undefined) break;
      this.rotated.delete(oldest);
    }
  }

  /**
   * Record the messages this client just pinned through `setPins` (D-08), so their deletion is upkept at once like a
   * pin this client authored. The record merges with the channel's previous one, keeping earlier ids only while they
   * are still in `present` (the message ids of the list just published), so a later `setPins` that adds a pin does not
   * forget this client's earlier ones. It keeps at most the 25 newest ids and 256 channels and is lost on restart,
   * which only costs latency.
   */
  notePinned(channelId: string, ids: readonly string[], present: ReadonlySet<string>): void {
    const merged = [...(this.pinned.get(channelId) ?? [])].filter((id) => present.has(id) && !ids.includes(id));
    merged.push(...ids);
    this.pinned.delete(channelId);
    this.pinned.set(channelId, new Set(merged.slice(-MAX_PINNED_IDS)));
    while (this.pinned.size > MAX_PINNED_CHANNELS) {
      const oldest = this.pinned.keys().next().value;
      if (oldest === undefined) break;
      this.pinned.delete(oldest);
    }
  }

  /** How many ids {@link notePinned} holds for a channel; for the bounded-record tests. */
  pinnedCount(channelId: string): number {
    return this.pinned.get(channelId)?.size ?? 0;
  }

  /** How many channels {@link notePinned} holds ids for; for the bounded-record tests. */
  pinnedChannelCount(): number {
    return this.pinned.size;
  }

  /** A terminal skip or blocked plan, retained only for this selected head. */
  private reportSkip(reason: "over-cap" | "private-era-list", channelId: string, headHash: string): void {
    const previous = this.status.value.find((value) => value.channelId === channelId);
    if (previous?.headHash === headHash && "reason" in previous && previous.reason === reason) return;
    this.fail(
      reason === "over-cap"
        ? { channelId, headHash, status: "skipped", reason }
        : { channelId, headHash, status: "blocked", reason },
    );
    log("Pin upkeep %s for channel %s", reason, channelId);
  }

  /** When the next upkeep publication may run for a channel, as a delay from now: 0 while the window has room. */
  private rateLimitDelay(channelId: string): number {
    const now = this.host.duties().clock.now();
    const stamps = (this.published.get(channelId) ?? []).filter((at) => at > now - this.rateLimit.windowMs);
    this.published.set(channelId, stamps);
    if (stamps.length < this.rateLimit.max) return 0;
    return stamps[stamps.length - this.rateLimit.max] + this.rateLimit.windowMs - now;
  }

  /**
   * Everything {@link reconcile} and the plans read from the host, cheaply: phase, authority, per channel head, current
   * key and held key epochs (an older held key can make a sealed list readable), and the ban list (which decides the
   * local Edits a plan may bundle).
   */
  private signature(): string {
    const live = this.host.phase.value === "live" && this.host.canWrite();
    const state = this.host.view.value.state;
    const channels = state.channels.map(({ channel_id: id, private: isPrivate }) => {
      const keys = isPrivate
        ? `${this.reader.privateChannelKey(id)?.epoch ?? "none"}/${this.reader.keyEpochs(id)}`
        : "public";
      return [id, this.reader.headHash(id) ?? "", keys].join(":");
    }).join("|");
    return `${live}:${channels}#${[...state.banlist].sort().join(",")}`;
  }

  private reconcile(): void {
    if (this.disposed) return;
    // Superseded/removed resources are obsolete, not a successful recovery of another channel.
    for (const status of this.status.value) {
      if (
        !this.host.view.value.state.channels.some((channel) => channel.channel_id === status.channelId) ||
        this.reader.headHash(status.channelId) !== status.headHash
      ) this.clearFailure(status.channelId, status.headHash);
    }
    const wanted = new Set<string>();
    if (this.host.phase.value === "live" && this.host.canWrite()) {
      for (const channel of this.host.view.value.state.channels) {
        if (this.reader.headHash(channel.channel_id) === undefined) continue;
        const list = this.reader.pinList(channel.channel_id);
        if (list.available && list.entries.length > 0) wanted.add(channel.channel_id);
      }
    }
    for (const [channelId, watch] of [...this.watched]) {
      if (
        wanted.has(channelId) && watch.head === this.reader.headHash(channelId) &&
        watch.epochs === this.reader.keyEpochs(channelId)
      ) continue;
      watch.sub?.unsubscribe();
      this.watched.delete(channelId);
      this.clearDeferral(channelId, watch.head);
    }
    for (const channelId of wanted) {
      if (this.watched.has(channelId)) continue;
      const watch: Watch = {
        head: this.reader.headHash(channelId)!,
        epochs: this.reader.keyEpochs(channelId),
        rumors: [],
        cutoffRevision: this.cutoffRevision,
        waitingForInputs: true,
      };
      this.watched.set(channelId, watch);
      watch.sub = this.host.channelInputs(channelId).subscribe(({ rumors, complete, editProofs }) => {
        watch.rumors = complete ? rumors : [];
        watch.editProofs = complete ? editProofs : undefined;
        watch.waitingForInputs = !complete;
        if (!complete) {
          this.clearDeferral(channelId, watch.head);
          this.host.duties().reevaluate();
        }
        this.evaluate(channelId);
      });
    }
    for (const channelId of this.watched.keys()) this.evaluate(channelId);
  }

  /** Plan from current state; used both to decide a request and to re-plan at fire time. */
  private plan(channelId: string): { plan: PinUpkeepPlan; list: PinListRead; key: PinListSealKey | undefined } {
    const channel = this.host.view.value.state.channels.find((value) => value.channel_id === channelId);
    const now = this.host.duties().clock.now() / 1000;
    const list = this.reader.pinList(channelId);
    const key = channel?.private ? this.reader.privateChannelKey(channelId) : undefined;
    const plan = channel
      ? planPinUpkeep({
        channelId,
        list,
        headForm: describePinList(this.reader.headContent(channelId)),
        channelPrivate: channel.private,
        sealKeyEpoch: key?.epoch,
        rumors: this.watched.get(channelId)?.rumors ?? [],
        // Only proofs read with the current inputs count: they come from retained rows that passed every cutoff.
        editProof: (_pin, edit) => this.watched.get(channelId)?.editProofs?.get(edit.id),
        now,
        isBanned: (pubkey) => this.host.view.value.state.banlist.has(pubkey),
        verify: (entry, id) => this.reader.verify(entry, id),
      })
      : { kind: "none" as const };
    return { plan, list, key };
  }

  private evaluate(channelId: string): void {
    if (this.disposed) return;
    const watch = this.watched.get(channelId);
    if (!watch || watch.waitingForInputs) return;
    const cutoffRevision = watch.cutoffRevision;
    const headHash = this.reader.headHash(channelId);
    if (headHash === undefined) return;
    const { plan, list, key } = this.plan(channelId);
    // A blocked plan (a sealed head on a now-public channel) is never re-formed as public: no duty is requested.
    if (plan.kind === "blocked") return this.reportSkip(plan.reason, channelId, headHash);
    if (plan.kind !== "rewrite") {
      // The planner also returns none when a private channel lacks its current sealing key; that is not recovery.
      const missingSealKey = !key &&
        this.host.view.value.state.channels.some((channel) => channel.channel_id === channelId && channel.private);
      if (plan.kind === "none" && !missingSealKey) this.clearFailure(channelId, headHash);
      return;
    }
    // The pinner is an entry's proven author or the client that pinned it through setPins (D-08).
    const recorded = this.pinned.get(channelId);
    const own = list.available && list.entries.some((entry) => {
      const verified = this.reader.verify(entry, channelId);
      return verified !== undefined && plan.affected.includes(verified.rumor.id) &&
        (verified.rumor.pubkey === this.host.self || recorded?.has(verified.rumor.id) === true);
    });
    const duties = this.host.duties();
    const { min, max } = this.witnessDelayMs;
    // The pinner and a reseal's rotator act at once; every other holder waits a bounded random delay and re-checks
    // the head first.
    const rotating = plan.stage === "pin-rekey-refresh" && this.rotated.has(channelId);
    const witnessDelayMs = own || rotating ? 0 : min + Math.floor(duties.clock.random() * (max - min));
    // A channel that already made its share of publications waits for the window to free; the duty is deferred, not lost.
    const limitDelayMs = this.rateLimitDelay(channelId);
    const delayMs = Math.max(witnessDelayMs, limitDelayMs);
    const currentHead = () =>
      !this.disposed && this.host.phase.value === "live" && this.host.canWrite() &&
      this.host.view.value.state.channels.some((value) => value.channel_id === channelId) &&
      this.reader.headHash(channelId) === headHash;
    const request: DutyOptions = {
      key: `pin-upkeep:${channelId}:${headHash}`,
      slot: `pin-upkeep:${channelId}`,
      stage: plan.stage,
      delayMs,
      lifetimeMs: delayMs + PIN_UPKEEP_GRACE_MS,
      eligible: () =>
        currentHead() && this.watched.get(channelId) === watch && !watch.waitingForInputs &&
        watch.cutoffRevision === cutoffRevision,
      run: async (context) => {
        this.clearDeferral(channelId, headHash);
        // Nothing to publish at fire time (an Edit expired or lost its seal, a key went missing) is a cancellation,
        // not a success: settling would make every later request for this head answer quiet and drop new due work.
        const current = this.plan(channelId);
        if (current.plan.kind !== "rewrite") throw new DutyCancelledError("pin upkeep no longer due");
        const { plan: rewrite, key } = current;
        // One key snapshot seals the content; a missing key was already refused by the planner.
        const sealing = rewrite.form === "sealed" ? key : undefined;
        if (rewrite.form === "sealed" && !sealing) throw new DutyCancelledError("pin upkeep has no sealing key");
        let content: string;
        try {
          content = encodePinList(rewrite.entries, sealing);
        } catch {
          // The rewrite cannot be encoded within the ceiling, now or on any retry of this head: report it once and
          // settle the key instead of rethrowing into retries that could only fail the same way.
          return this.reportSkip("over-cap", channelId, headHash);
        }
        context.assertAlive();
        try {
          await this.host.publisher.publish(channelId, content, rewrite.stage, {
            expectedHead: headHash,
            check: () => context.assertAlive(),
          });
          if (context.alive()) this.clearFailure(channelId, headHash);
        } catch (error) {
          if (context.alive() && !(error instanceof DutyCancelledError)) {
            this.fail({ channelId, headHash, status: "error", error });
            log("Pin upkeep publication failed for channel %s: %s", channelId, errorMessage(error));
          }
          throw error;
        }
        const stamps = this.published.get(channelId) ?? [];
        stamps.push(duties.clock.now());
        this.published.set(channelId, stamps);
      },
    };
    // A newly reconciled snapshot must not coalesce with a superseded attempt still inside a signer.
    if (cutoffRevision !== 0) request.key += `:${cutoffRevision}`;
    const result = duties.request(request);
    // The mark covers one reseal request, whether it armed a duty or coalesced into an armed one.
    if (rotating) this.rotated.delete(channelId);
    if (result === "armed" && limitDelayMs > 0) {
      this.fail({
        channelId,
        headHash,
        status: "deferred",
        reason: "rate-limited",
        retryAt: duties.clock.now() + delayMs,
      });
    }
  }
}
