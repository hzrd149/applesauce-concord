import { emptyUnread, scanUnread, type UnreadResult, type UnreadView } from "./unread.ts";
import type { ChannelReadState } from "./read-boundary.ts";
import type { AttentionContext } from "../../helpers/attention.ts";
import type { Rumor } from "applesauce-core/helpers/event";
import type { Filter } from "applesauce-core/helpers/filter";
import {
  combineLatest,
  defer,
  EMPTY,
  filter,
  finalize,
  firstValueFrom,
  map,
  merge,
  Observable,
  shareReplay,
  type Subscription,
  takeUntil,
  tap,
} from "rxjs";
import { isAuthorDeleted } from "../../helpers/author-deletion.ts";
import { EDIT_KIND, newestValidEdit } from "../../helpers/edit.ts";
import { isRumorExpired, rumorExpiration, TIMER_NOTICE_KIND } from "../../helpers/expiration.ts";
import type { PlaneInfo } from "../../helpers/keys.ts";
import { type PinEntry, type PinProof, verifyPinEntry } from "../../helpers/pins.ts";
import { rumorMs } from "../../helpers/stream.ts";
import { StaleEnvelopeCursorError } from "../storage/envelopes/database.ts";
import { binding, matchesRumor, valueBytes } from "../storage/envelopes/query.ts";
import { scheduleEnvelopeTimer } from "../storage/envelopes/scheduler.ts";
import type { ChannelVisibilityQuery, ChannelVisibilityWindow, ChannelVisibleRow } from "./channel-visibility.ts";
import type { ConcordChannelMessage } from "./messages.ts";
import { type ModerationAuthority, moderatorDeleted } from "./timeline.ts";
import { additiveContent, channelContinuity, readinessOnly } from "./channel-invalidation.ts";
import { logWindowFailure } from "./window-diagnostics.ts";
import { TimelineResidentQueries } from "./timeline-resident-queries.ts";

const DEFAULT_ROWS = 50;
const MAX_ROWS = 128;
const CANDIDATES = 12;
const PAGE_BYTES = 256 * 1024;
const WINDOW_BYTES = 1024 * 1024;
const MAX_CANDIDATE_PAGES = 8;
const MAX_EFFECT_PAGES = 6;
const MAX_EFFECT_ROWS = 192;
const MAX_TARGETS = 64;
const TARGET_WORKERS = 4;
const MAX_STALE_RETRIES = 3;
const WINDOW_RETRY_DELAYS = [250, 500];
const MAX_DELAY = 2_147_483_647;
const MESSAGE_KINDS = [9, 11, 1111];

/** A currently readable, generation-fenced public or historical-private partition. */
export interface ChannelTimelineSource {
  readonly changes$: Observable<unknown>;
  read(query: ChannelVisibilityQuery, current: () => boolean): Promise<ChannelVisibilityWindow | undefined>;
  /** Optional exact raw authenticated proof lookup, without a visibility or ban filter. */
  retained?(ids: readonly string[], origin?: PlaneInfo): Promise<readonly Rumor[]>;
  /** Build a disclosure proof with the exact still-readable origin capability, never a current-key guess. */
  pinProof?(row: ChannelVisibleRow): PinProof | undefined;
}

/** Bounded targeted Chat evidence, including private history, never a raw channel store. */
export interface ChannelEvidenceQueries {
  forChannel(channelId: string): Pick<EnvelopeChannelTimeline, "effects" | "effects$" | "retainedTargets">;
}

/** Current reversible display policy, captured independently of transport or retention. */
export interface ChannelDisplayPolicy {
  canManageMetadata(author: string): boolean;
  canModerate: ModerationAuthority;
}

/** Continuation is a signed protocol coordinate, not a relay or database offset. */
export interface ChannelWindowOptions {
  limit?: number;
  before?: { ms: number; id: string };
  /** Only rows created at or after this unix time (seconds); the read stops there instead of paging older history. */
  since?: number;
}

/** A bounded visible local window; completeness never implies relay coverage. */
export interface ChannelWindow<T> {
  readonly rows: T[];
  /** A bounded read has not settled for the current scope and policy yet. */
  readonly provisional?: boolean;
  /** A provisional window whose local read exhausted its retries. Later changes can still yield a settled window. */
  readonly readFailure?: {
    /** Where the last attempt failed, without storage errors or message data. */
    readonly stage: "candidates" | "effects" | "projection";
    /** Number of failed attempts, including the initial read. */
    readonly attempts: number;
  };
  readonly complete: boolean;
  readonly next?: NonNullable<ChannelWindowOptions["before"]>;
}

/** Explicitly indicates when targeted evidence could not be exhausted within its fixed budget. */
export interface ChannelEffects {
  readonly rumors: Rumor[];
  readonly complete: boolean;
  readonly editProofs?: ReadonlyMap<string, PinProof>;
}

type Snapshot = readonly [readonly ChannelTimelineSource[] | null, ChannelDisplayPolicy];
type ReadContext = {
  stage: NonNullable<ChannelWindow<unknown>["readFailure"]>["stage"];
  readonly sources: readonly ChannelTimelineSource[];
  readonly policy: ChannelDisplayPolicy;
  readonly messages: Map<string, { row: WindowRow; value: ConcordChannelMessage }>;
  readonly rows: Map<string, WindowRow>;
  current(): boolean;
};
type WindowRow = { rumor: Rumor; effects: Rumor[]; silent: boolean; proof?: PinProof };
const projectedBytes = new WeakMap<WindowRow, number>();
type Lane = {
  source: ChannelTimelineSource;
  cursor?: string;
  done: boolean;
  failed?: boolean;
  rows: WindowRow[];
  scannedThrough?: NonNullable<ChannelWindowOptions["before"]>;
};

function compare(a: Rumor, b: Rumor): number {
  return rumorMs(b) - rumorMs(a) || (a.id < b.id ? -1 : a.id > b.id ? 1 : 0);
}

function coordinate(rumor: Rumor): NonNullable<ChannelWindowOptions["before"]> {
  return { ms: rumorMs(rumor), id: rumor.id };
}

function after(rumor: Rumor, before: NonNullable<ChannelWindowOptions["before"]>): boolean {
  const ms = rumorMs(rumor);
  return ms < before.ms || (ms === before.ms && rumor.id > before.id);
}

/** A sparse scan may advance only as far as every unfinished source has actually checked. */
function sparseFrontier(lanes: readonly Lane[]): ChannelWindowOptions["before"] {
  let frontier: ChannelWindowOptions["before"];
  for (const lane of lanes) {
    if (lane.failed) return;
    if (lane.done || lane.rows.length) continue;
    const scanned = lane.scannedThrough;
    if (!scanned) return;
    if (!frontier || scanned.ms > frontier.ms || scanned.ms === frontier.ms && scanned.id < frontier.id) {
      frontier = scanned;
    }
  }
  return frontier;
}

function unique(rows: Iterable<Rumor>): Rumor[] {
  return [...new Map([...rows].map((rumor) => [rumor.id, rumor])).values()].sort(compare);
}

/** The signed target filter stays exact (one value) so native compound indexes can seek directly. */
async function targeted(
  ids: readonly string[],
  current: () => boolean,
  read: (target: string) => Promise<ChannelEffects>,
): Promise<ChannelEffects> {
  const rumors = new Map<string, Rumor>();
  const editProofs = new Map<string, PinProof>();
  let bytes = 0;
  let proofs = false;
  for (let start = 0; start < ids.length; start += TARGET_WORKERS) {
    if (!current()) return { rumors: [], complete: false };
    const batch = await Promise.all(ids.slice(start, start + TARGET_WORKERS).map(read));
    for (const result of batch) {
      if (!result.complete) return { rumors: [], complete: false };
      for (const rumor of result.rumors) {
        if (rumors.has(rumor.id)) continue;
        bytes += valueBytes(rumor);
        rumors.set(rumor.id, rumor);
      }
      proofs ||= result.editProofs !== undefined;
      for (const [id, proof] of result.editProofs ?? []) {
        if (editProofs.has(id)) continue;
        bytes += valueBytes(proof);
        editProofs.set(id, proof);
      }
      if (bytes > WINDOW_BYTES || rumors.size > MAX_EFFECT_ROWS) return { rumors: [], complete: false };
    }
  }
  return { rumors: unique(rumors.values()), complete: true, editProofs: proofs ? editProofs : undefined };
}

function checkedTargets(ids: readonly string[]): string[] {
  const result = [...new Set(ids)];
  if (result.length > MAX_TARGETS || result.some((id) => !id || id.length > 128)) {
    throw new RangeError("Channel target query exceeds its bounds");
  }
  return result;
}

function deleted(target: Rumor, effects: Rumor[], policy: ChannelDisplayPolicy): boolean {
  return isAuthorDeleted(target, effects) || moderatorDeleted([target, ...effects], policy.canModerate).has(target.id);
}

/** Direct effects and their deletion proofs are the only display dependencies of one candidate. */
function dependentEffects(target: string, effects: readonly Rumor[]): Rumor[] {
  const refers = (effect: Rumor, ids: ReadonlySet<string>) =>
    effect.tags.some(([name, id]) => name === "e" && ids.has(id));
  const targets = new Set([target]);
  const direct = effects.filter((effect) => effect.kind !== 5 && refers(effect, targets));
  for (const effect of direct) targets.add(effect.id);
  return [...direct, ...effects.filter((effect) => effect.kind === 5 && refers(effect, targets))];
}

function matchesOnce(rumor: Rumor, filters: readonly Filter[], counts: number[]): boolean {
  let matched = false;
  filters.forEach((filter, index) => {
    if (matchesRumor(filter, rumor) && counts[index]++ < (filter.limit ?? Infinity)) matched = true;
  });
  return matched;
}

/** Revision-aware bounded timelines; native indexes own candidate order and targeted effect scans. */
export class EnvelopeChannelTimeline {
  private readonly snapshots$: Observable<Snapshot>;
  private readonly observations = new Map<string, { stream: Observable<unknown>; dirty: boolean }>();

  constructor(
    private readonly channelId: string,
    sources$: Observable<readonly ChannelTimelineSource[] | null>,
    display$: Observable<ChannelDisplayPolicy>,
    private readonly disposed$: Observable<unknown>,
  ) {
    this.snapshots$ = combineLatest([sources$, display$]);
  }

  /** Visible authenticated inputs, including explicitly filtered Chat effects. */
  timeline$(filters: readonly Filter[] = [{}], limit: number = DEFAULT_ROWS): Observable<Rumor[]> {
    return this.timelineWindow$(filters, { limit }).pipe(map(({ rows }) => rows));
  }

  /** Bounded visible evidence with explicit local readiness and continuation. */
  timelineWindow$(
    filters: readonly Filter[] = [{}],
    options: ChannelWindowOptions = {},
  ): Observable<ChannelWindow<Rumor>> {
    filters = structuredClone(filters);
    options = structuredClone(options);
    return this.shared(
      binding(["timeline", filters, options]),
      (invalidate) =>
        this.observe(
          { rows: [], complete: false, provisional: true },
          async (ctx) => {
            const result = await this.window(ctx, filters, options, "deletions");
            return { ...result, rows: result.rows.map(({ rumor }) => rumor) };
          },
          "window",
          invalidate,
        ),
    );
  }

  /** Fetch a bounded message window and only the effect rows referring to its candidates. */
  messages$(options: ChannelWindowOptions = {}): Observable<ChannelWindow<ConcordChannelMessage>> {
    options = structuredClone(options);
    return this.shared(
      binding(["messages", options]),
      (invalidate) =>
        this.observe(
          { rows: [], complete: false, provisional: true },
          async (ctx) => {
            const window = await this.window(ctx, [{ kinds: MESSAGE_KINDS }], options, "messages");
            const held = new Set(window.rows.map(({ rumor }) => rumor.id));
            for (const id of ctx.messages.keys()) if (!held.has(id)) ctx.messages.delete(id);
            return {
              ...window,
              rows: window.rows.map((row) => this.projectMessage(ctx, row)),
            };
          },
          "window",
          invalidate,
        ),
    );
  }

  private projectMessage(ctx: ReadContext, row: WindowRow): ConcordChannelMessage {
    const { rumor, effects, silent } = row;
    const cached = ctx.messages.get(rumor.id);
    if (
      cached && cached.row.rumor === rumor && cached.row.silent === silent &&
      cached.row.effects.length === effects.length &&
      cached.row.effects.every((effect, index) => effect === effects[index])
    ) return cached.value;
    const edit = newestValidEdit(rumor, effects, {
      channelId: this.channelId,
      deletions: effects.filter((effect) => effect.kind === 5),
      now: Date.now() / 1000,
    });
    const reactions = effects.filter((effect) =>
      effect.kind === 7 && effect.tags.filter(([key]) => key === "e").at(-1)?.[1] === rumor.id &&
      !deleted(effect, effects, ctx.policy)
    );
    const value = { rumor, edit, reactions, content: edit?.content ?? rumor.content, silent };
    ctx.messages.set(rumor.id, { row, value });
    return value;
  }

  /** Page the same verified local projection used by timelines under one invalidation subscription. */
  unread$(
    state: ChannelReadState,
    view: UnreadView,
    context: (author: string) => AttentionContext,
    limit?: number,
  ): Observable<UnreadResult> {
    return this.observe(
      emptyUnread(state, "unavailable"),
      (ctx) =>
        scanUnread(
          state,
          view,
          context,
          async (filters, options) => {
            const page = await this.window(
              ctx,
              filters,
              options,
              view === "summary" ? "summary" : "messages",
              false,
              options.since === undefined ? undefined : state,
            );
            ctx.messages.clear();
            return { ...page, rows: page.rows.map((row) => this.projectMessage(ctx, row)) };
          },
          ctx.current,
          limit,
        ),
    );
  }

  /** Exact, finite visible message lookup, including direct deletion effects. */
  async find(id: string): Promise<Rumor | undefined> {
    checkedTargets([id]);
    const page = await firstValueFrom(this.observe(undefined, (ctx) =>
      this.window(ctx, [{ ids: [id] }], {
        limit: 1,
      }, "deletions"), "once"));
    return page?.rows[0]?.rumor;
  }

  /** Original-message disclosure from bounded, visible local history (CORD-04 §7); never exposes an epoch key. */
  async pinEntry(id: string): Promise<PinEntry> {
    if (!/^[0-9a-f]{64}$/.test(id)) throw new Error("Expected a message rumor id");
    const page = await firstValueFrom(this.observe(
      undefined,
      (ctx) => this.window(ctx, [{ ids: [id], kinds: [9, 1111] }], { limit: 1 }, "deletions", true),
      "once",
    ));
    const proof = page?.rows[0]?.proof;
    const verified = proof && verifyPinEntry(proof, this.channelId);
    if (!verified || verified.rumor.id !== id) {
      throw new Error("Message is not visible locally or its pin proof is unavailable");
    }
    return verified.entry;
  }

  /** Exact, finite proof lookup for historical author deletion, independent of display policy. */
  retainedTargets(ids: readonly string[], origin?: PlaneInfo): Promise<readonly Rumor[]> {
    const targets = checkedTargets(ids);
    return firstValueFrom(this.observe([], async ({ sources }) => {
      if (sources.some((source) => !source.retained)) throw new Error("Channel proof lookup is unavailable");
      return unique((await Promise.all(sources.map((source) => source.retained!(targets, origin)))).flat());
    }, "once"));
  }

  /** Finite targeted lookups for pins and other bounded consumers, with no provisional empty emission. */
  effects(ids: readonly string[], extraDeleteIds: readonly string[] = []): Promise<ChannelEffects> {
    const targets = checkedTargets(ids), extra = checkedTargets(extraDeleteIds);
    return firstValueFrom(this.observe(
      { rumors: [], complete: false },
      (ctx) => this.readEffects(ctx, targets, extra, "pins"),
      "once",
    ));
  }

  /** Reactive targeted effects for a single bounded Pin List, not full Chat history. */
  effects$(ids: readonly string[], extraDeleteIds: readonly string[] = []): Observable<ChannelEffects> {
    const targets = checkedTargets(ids), extra = checkedTargets(extraDeleteIds);
    return this.shared(
      binding(["effects", targets, extra]),
      (invalidate) =>
        this.observe(
          { rumors: [], complete: false },
          (ctx) => this.readEffects(ctx, targets, extra, "pins"),
          "live",
          invalidate,
        ),
    );
  }

  private shared<T>(key: string, create: (invalidate: () => void) => Observable<T>): Observable<T> {
    return defer(() => {
      let shared = this.observations.get(key) as { stream: Observable<T>; dirty: boolean } | undefined;
      if (!shared) {
        const entry = { stream: EMPTY as Observable<T>, dirty: false };
        entry.stream = create(() => entry.dirty = true).pipe(
          tap(() => entry.dirty = false),
          finalize(() => this.observations.delete(key)),
          shareReplay({ bufferSize: 1, refCount: true }),
        );
        shared = entry;
        this.observations.set(key, shared);
      }
      const copies = new WeakMap<object, object>();
      const entry = shared;
      return shared.stream.pipe(
        filter(() => !entry.dirty),
        map((value) => {
          if (!value || typeof value !== "object" || !("rows" in value) || !Array.isArray(value.rows)) {
            return structuredClone(value);
          }
          const { rows, ...metadata } = value;
          return {
            ...structuredClone(metadata),
            rows: rows.map((row: object) => {
              let copy = copies.get(row);
              if (!copy) {
                copy = structuredClone(row);
                copies.set(row, copy);
              }
              return copy;
            }),
          } as T;
        }),
      );
    });
  }

  private observe<T>(
    provisional: T,
    read: (ctx: ReadContext) => Promise<T>,
    mode: "live" | "window" | "once" = "live",
    invalidate?: () => void,
  ): Observable<T> {
    // Scope/policy replacement synchronously clears old data. Ordinary evidence invalidation coalesces while the
    // bounded read drains; it neither cancels a usable result forever nor piles up an async backlog. A read that
    // overlapped only additive evidence (fresh arrivals and their admission) is still a valid, slightly older view:
    // it is published and then reread, so sustained ingest cannot starve the window. Any other change (take-back,
    // retirement, removal, reset, cutoff, clock or authority refresh) may withdraw a row the read already returned,
    // so that read is discarded instead.
    return new Observable<T>((observer) => {
      let snapshot: Snapshot | undefined;
      let resident: TimelineResidentQueries[] = [];
      let readable: ChannelTimelineSource[] = [];
      let messages: ReadContext["messages"] = new Map();
      let projected: ReadContext["rows"] = new Map();
      let change = 0;
      let withdrawal = 0;
      let dirty = false;
      let running = false;
      let changes: Subscription | undefined;
      let alarm: (() => void) | undefined;
      let retryAlarm: (() => void) | undefined;
      let failedAttempts = 0;
      let staleRetries = 0;
      let retryDelay = 250;
      const schedule = (retry = false) => {
        retryAlarm?.();
        retryAlarm = undefined;
        if (!retry) {
          failedAttempts = 0;
          staleRetries = 0;
          retryDelay = 250;
        }
        dirty = true;
        if (running || observer.closed) return;
        running = true;
        void (async () => {
          while (snapshot && dirty && !observer.closed) {
            // One committed transaction notifies its changes synchronously; let them coalesce into one read.
            await Promise.resolve();
            if (!snapshot || observer.closed) break;
            dirty = false;
            const active = snapshot;
            const revision = change;
            const withdrawn = withdrawal;
            const [sources, policy] = active;
            if (!sources) continue;
            let failed = false;
            const current = () => !failed && !observer.closed && snapshot === active && withdrawal === withdrawn;
            const started = performance.now();
            const ctx: ReadContext = {
              stage: "projection",
              sources: readable,
              policy,
              messages,
              rows: projected,
              current,
            };
            try {
              const value = await read(ctx);
              // Additive mid-run evidence left `dirty` set, so the loop rereads right after publishing.
              if (!current() || withdrawn !== withdrawal) continue;
              observer.next(value);
              if (dirty) invalidate?.();
              failedAttempts = 0;
              staleRetries = 0;
              retryDelay = 250;
              if (observer.closed) return;
              alarm?.();
              const now = Date.now();
              const times = expirations(value).filter((ms) => ms > now);
              if (times.length) {
                alarm = scheduleEnvelopeTimer(() => {
                  for (const cache of resident) cache.clear();
                  messages.clear();
                  projected.clear();
                  if (mode !== "once") observer.next(provisional);
                  schedule();
                }, Math.min(MAX_DELAY, times.reduce((a, b) => Math.min(a, b), Infinity) - now));
              }
            } catch (error) {
              if (!current()) continue;
              failed = true; // Stop sibling queries still in flight after a Promise.all rejection.
              // Partition revisions also change for other channels and observation-only writes, neither of
              // which must notify this channel. Restart from fresh cursors without waiting for such a notice.
              // Bound retries so a continuously changing partition cannot create an unbounded read loop.
              if (error instanceof StaleEnvelopeCursorError && staleRetries++ < MAX_STALE_RETRIES) {
                dirty = true;
                continue;
              }
              if (revision !== change || error instanceof StaleEnvelopeCursorError && dirty) continue;
              if (mode !== "once" && error instanceof StaleEnvelopeCursorError) {
                // Shared-partition contention need not produce another channel invalidation. Keep one
                // delayed retry alive, capped at one second, until a read settles or observation ends.
                retryAlarm = scheduleEnvelopeTimer(() => schedule(true), retryDelay);
                retryDelay = Math.min(retryDelay * 2, 1000);
                continue;
              }
              if (mode === "once") {
                observer.error(error);
                return;
              }
              if (mode === "window") {
                // Restart from clean query prefixes and projections after a partial read.
                for (const cache of resident) cache.clear();
                messages.clear();
                projected.clear();
                failedAttempts++;
                const elapsedMs = Math.round(performance.now() - started);
                logWindowFailure(this.channelId, error, ctx.stage, failedAttempts, elapsedMs, staleRetries, change);
                const delay = WINDOW_RETRY_DELAYS[failedAttempts - 1];
                if (delay === undefined) {
                  observer.next({ ...provisional, readFailure: { stage: ctx.stage, attempts: failedAttempts } });
                  continue;
                }
                retryAlarm = scheduleEnvelopeTimer(() => schedule(true), delay);
              }
              observer.next(provisional);
            }
          }
        })().finally(() => {
          running = false;
          if (dirty && !observer.closed) schedule();
        });
      };
      const snapshots = this.snapshots$.subscribe({
        next: (value) => {
          snapshot = value;
          messages = new Map();
          projected = new Map();
          resident = (value[0] ?? []).map((source) => new TimelineResidentQueries(this.channelId, source));
          const caches = resident;
          readable = (value[0] ?? []).map((source, index) => ({
            changes$: source.changes$,
            read: (query, current) => caches[index].read(query, current),
            retained: source.retained?.bind(source),
            pinProof: source.pinProof?.bind(source),
          }));
          if (mode !== "once") observer.next(provisional);
          alarm?.();
          changes?.unsubscribe();
          changes = merge(
            ...(value[0] ?? []).map((source, index) => source.changes$.pipe(map((value) => ({ value, index })))),
          ).subscribe({
            next: ({ value, index }) => {
              // Take-back readiness does not change candidate/effect evidence or local window completeness.
              if (readinessOnly(value)) return;
              // New subscribers wait for the current read instead of accepting the pre-commit replay.
              invalidate?.();
              resident[index].changed(value);
              change++;
              if (!additiveContent(value)) withdrawal++;
              schedule();
            },
            error: (error) => observer.error(error),
          });
          for (const [index, source] of (value[0] ?? []).entries()) {
            const continuity = channelContinuity(source.changes$);
            if (continuity) {
              changes.add(continuity.subscribe({
                next: (receipt) => {
                  if (caches[index].continued(receipt)) return;
                  // The receipt itself is irrelevant, but a missing earlier commit may have withdrawn content.
                  invalidate?.();
                  change++;
                  withdrawal++;
                  schedule();
                },
                error: (error) => observer.error(error),
              }));
            }
          }
          schedule();
        },
        error: (error) => observer.error(error),
      });
      return () => {
        snapshots.unsubscribe();
        changes?.unsubscribe();
        alarm?.();
        retryAlarm?.();
      };
    }).pipe(takeUntil(this.disposed$));
  }

  private async window(
    ctx: ReadContext,
    filters: readonly Filter[],
    options: ChannelWindowOptions,
    mode: "messages" | "deletions" | "summary",
    proofs = false,
    unread?: ChannelReadState,
  ): Promise<ChannelWindow<WindowRow>> {
    const limit = options.limit ?? DEFAULT_ROWS;
    if (!Number.isSafeInteger(limit) || limit < 1 || limit > MAX_ROWS || filters.length > 32) {
      throw new RangeError("Channel window exceeds its bounds");
    }
    if (options.since !== undefined && (!Number.isSafeInteger(options.since) || options.since < 0)) {
      throw new RangeError("Channel window since must be a non-negative integer");
    }
    const lanes: Lane[] = ctx.sources.map((source) => ({ source, done: false, rows: [] }));
    const counts = filters.map(() => 0);
    const requested = filters.map(({ limit: count, until, ...filter }) => ({
      ...filter,
      ...(options.since === undefined ? {} : { since: Math.max(filter.since ?? 0, options.since) }),
      ...(count === 0 ? { limit: 0 } : {}),
      ...(options.before
        ? { until: Math.min(until ?? Infinity, Math.floor(options.before.ms / 1000)) }
        : until === undefined
        ? {}
        : { until }),
    }));
    const rows: WindowRow[] = [];
    const previous = new Map(ctx.rows);
    ctx.rows.clear();
    let reads = 0;
    let bytes = 0;
    let processed: Rumor | undefined;
    let complete = true;
    const seen = new Set<string>();
    while (rows.length < limit && ctx.current()) {
      const missing = lanes.filter(({ rows, done }) => !rows.length && !done);
      if (reads + missing.length > MAX_CANDIDATE_PAGES) {
        complete = false;
        break;
      }
      reads += missing.length;
      ctx.stage = "candidates";
      const pages = await Promise.all(
        missing.map(({ source, cursor }) =>
          source.read(
            { filters: requested, limit: CANDIDATES, maxBytes: PAGE_BYTES, cursor, before: options.before },
            ctx.current,
          )
        ),
      );
      ctx.stage = "projection";
      for (const [index, lane] of missing.entries()) {
        const page = pages[index];
        if (page?.scannedThrough) lane.scannedThrough = page.scannedThrough;
        if (!page || (!page.complete && (!page.cursor || page.cursor === lane.cursor))) {
          complete = false;
          lane.done = true;
          lane.failed = true;
        } else {
          lane.cursor = page.cursor;
          lane.done = !page.cursor;
        }
        if (page) {
          lane.rows = page.rows.filter(({ status }) => status === "history").map((row) => {
            let proof: PinProof | undefined;
            if (proofs) {
              try {
                proof = lane.source.pinProof?.(row);
              } catch {
                // An unavailable origin key or invalid seal cannot furnish a disclosure.
              }
            }
            return { rumor: row.envelope.rumor, effects: [], silent: row.silent, ...(proof ? { proof } : {}) };
          });
        }
      }
      if (lanes.some(({ failed }) => failed)) break;
      // A sparse page proves only the prefix all lanes have scanned, not the rest of the window.
      const sparse = lanes.some(({ rows, done }) => !rows.length && !done);
      const frontier = sparse ? sparseFrontier(lanes) : undefined;
      if (sparse && !frontier) continue;
      const ready = lanes.filter(({ rows }) => rows.length).sort((a, b) => compare(a.rows[0].rumor, b.rows[0].rumor));
      if (!ready.length) {
        if (sparse) continue;
        break;
      }
      // Consume the common sorted prefix. At a page boundary refill before exposing a farther row from another era.
      const candidates: WindowRow[] = [];
      let lastProcessed = processed;
      while (candidates.length < Math.min(CANDIDATES, limit - rows.length)) {
        const head = ready[0];
        if (!head?.rows.length) break;
        if (frontier && after(head.rows[0].rumor, frontier)) break;
        const candidate = head.rows.shift()!;
        lastProcessed = candidate.rumor;
        if (
          (!unread ||
            candidate.rumor.pubkey !== unread.account && rumorMs(candidate.rumor) > unread.joinedMs &&
              !unread.ids.has(candidate.rumor.id)) &&
          !seen.has(candidate.rumor.id) && (!options.before || after(candidate.rumor, options.before)) &&
          (candidate.rumor.kind !== TIMER_NOTICE_KIND || ctx.policy.canManageMetadata(candidate.rumor.pubkey))
        ) {
          seen.add(candidate.rumor.id);
          candidates.push(candidate);
        }
        if (!head.rows.length && !head.done) break;
        ready.sort((a, b) => !a.rows.length ? 1 : !b.rows.length ? -1 : compare(a.rows[0].rumor, b.rows[0].rumor));
      }
      if (!candidates.length) {
        processed = lastProcessed;
        continue;
      }
      const targets = candidates.map(({ rumor }) => rumor.id);
      ctx.stage = "effects";
      const effects = await this.readEffects(
        ctx,
        targets,
        [],
        mode,
      );
      ctx.stage = "projection";
      if (!effects.complete) {
        complete = false;
        break; // Do not resurrect a target when its deletion evidence could not be exhausted.
      }
      for (const candidate of candidates) {
        const dependencies = dependentEffects(candidate.rumor.id, effects.rumors);
        const cached = previous.get(candidate.rumor.id);
        const unchanged = cached && cached.rumor === candidate.rumor && cached.silent === candidate.silent &&
          cached.proof === candidate.proof && cached.effects.length === dependencies.length &&
          cached.effects.every((effect, index) => effect === dependencies[index]);
        if (
          isRumorExpired(candidate.rumor) || !unchanged && deleted(candidate.rumor, dependencies, ctx.policy) ||
          !matchesOnce(candidate.rumor, filters, counts)
        ) continue;
        const projected = unchanged ? cached : { ...candidate, effects: dependencies };
        let cost = projectedBytes.get(projected);
        if (cost === undefined) {
          cost = valueBytes(projected);
          projectedBytes.set(projected, cost);
        }
        if (bytes + cost > WINDOW_BYTES) {
          return { rows, complete: false, next: rows.length ? coordinate(rows.at(-1)!.rumor) : undefined };
        }
        bytes += cost;
        rows.push(projected);
        ctx.rows.set(projected.rumor.id, projected);
      }
      processed = lastProcessed;
    }
    const exhausted = lanes.every(({ done, rows }) => done && !rows.length);
    const frontier = sparseFrontier(lanes);
    const safeFrontier = frontier && lanes.every(({ rows }) => !rows.length || after(rows[0].rumor, frontier))
      ? frontier
      : undefined;
    return {
      rows,
      complete: complete && exhausted,
      next: !exhausted || !complete ? processed ? coordinate(processed) : safeFrontier : undefined,
    };
  }

  private async readEffects(
    ctx: ReadContext,
    targets: readonly string[],
    extraDeleteIds: readonly string[],
    mode: "messages" | "deletions" | "pins" | "summary",
  ): Promise<ChannelEffects> {
    const primaryDeletes = [...new Set([...targets, ...extraDeleteIds])];
    const effects = mode === "deletions"
      ? { rumors: [], complete: true, editProofs: undefined }
      : await targeted(targets, ctx.current, (target) =>
        this.readTargeted(
          ctx,
          [{ kinds: mode === "messages" ? [EDIT_KIND, 7] : [EDIT_KIND], "#e": [target] }],
          mode === "pins",
        ));
    if (!effects.complete) return effects;
    const deleteOf = [...new Set([...primaryDeletes, ...effects.rumors.map(({ id }) => id)])];
    const deletions = await targeted(
      deleteOf,
      ctx.current,
      (target) => this.readTargeted(ctx, [{ kinds: [5], "#e": [target] }], false, mode === "pins"),
    );
    if (
      !deletions.complete || deletions.rumors.length + effects.rumors.length > MAX_EFFECT_ROWS ||
      valueBytes(deletions.rumors) + valueBytes(effects.rumors) +
            valueBytes([...effects.editProofs?.values() ?? []]) > WINDOW_BYTES
    ) {
      return { rumors: [], complete: false };
    }
    return { rumors: unique([...effects.rumors, ...deletions.rumors]), complete: true, editProofs: effects.editProofs };
  }

  private async readTargeted(
    ctx: ReadContext,
    filters: Filter[],
    proofs = false,
    includePinSelfScrubs = false,
  ): Promise<ChannelEffects> {
    const rumors: Rumor[] = [];
    const editProofs = proofs ? new Map<string, PinProof>() : undefined;
    let bytes = 0;
    for (const source of ctx.sources) {
      let cursor: string | undefined;
      let complete = false;
      for (let page = 0; page < MAX_EFFECT_PAGES && ctx.current(); page++) {
        const result = await source.read(
          {
            filters,
            limit: CANDIDATES,
            maxBytes: PAGE_BYTES,
            cursor,
            includePinSelfScrubs,
            includeExpiredPinEdits: proofs,
          },
          ctx.current,
        );
        if (!result) break;
        for (const row of result.rows) {
          const { envelope } = row;
          if (row.status !== "history") continue;
          bytes += valueBytes(envelope.rumor);
          if (bytes > WINDOW_BYTES || rumors.length >= MAX_EFFECT_ROWS) return { rumors: [], complete: false };
          rumors.push(envelope.rumor);
          if (
            editProofs && envelope.rumor.kind === EDIT_KIND && !isRumorExpired(envelope.rumor) &&
            !editProofs.has(envelope.rumor.id)
          ) {
            let proof: PinProof | undefined;
            // A legacy/invalid seal or an unavailable historical key cannot furnish a disclosure.
            try {
              proof = source.pinProof?.(row);
            } catch {
              proof = undefined;
            }
            if (proof) {
              bytes += valueBytes(proof);
              if (bytes > WINDOW_BYTES) return { rumors: [], complete: false };
              editProofs.set(envelope.rumor.id, proof);
            }
          }
        }
        if (result.complete) {
          complete = true;
          break;
        }
        if (!result.cursor || result.cursor === cursor) break;
        cursor = result.cursor;
      }
      if (!complete) return { rumors: [], complete: false };
    }
    return { rumors: unique(rumors), complete: true, editProofs };
  }
}

function expirations(value: unknown): number[] {
  const items = Array.isArray(value)
    ? value
    : value && typeof value === "object"
    ? "rows" in value && Array.isArray(value.rows)
      ? value.rows
      : "rumors" in value && Array.isArray(value.rumors)
      ? value.rumors
      : []
    : [];
  const times: number[] =
    value && typeof value === "object" && "expiresAt" in value && typeof value.expiresAt === "number"
      ? [value.expiresAt]
      : [];
  for (const item of items) {
    for (const rumor of "rumor" in item ? [item.rumor, item.edit, ...(item.reactions ?? [])] : [item]) {
      if (rumor) {
        const expiry = rumorExpiration(rumor);
        if (expiry !== undefined) times.push(expiry * 1000);
      }
    }
  }
  return times;
}
