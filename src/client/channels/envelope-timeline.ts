import type { Rumor } from "applesauce-core/helpers/event";
import type { Filter } from "applesauce-core/helpers/filter";
import { combineLatest, firstValueFrom, map, merge, Observable, type Subscription, takeUntil } from "rxjs";
import { isAuthorDeleted } from "../../helpers/author-deletion.ts";
import { EDIT_KIND, newestValidEdit } from "../../helpers/edit.ts";
import { isRumorExpired, rumorExpiration, TIMER_NOTICE_KIND } from "../../helpers/expiration.ts";
import type { PlaneInfo } from "../../helpers/keys.ts";
import type { PinProof } from "../../helpers/pins.ts";
import { rumorMs } from "../../helpers/stream.ts";
import { StaleEnvelopeCursorError } from "../storage/envelopes/database.ts";
import { matchesRumor, valueBytes } from "../storage/envelopes/query.ts";
import { scheduleEnvelopeTimer } from "../storage/envelopes/scheduler.ts";
import type { ChannelVisibilityQuery, ChannelVisibilityWindow, ChannelVisibleRow } from "./channel-visibility.ts";
import type { ConcordChannelMessage } from "./messages.ts";
import { type ModerationAuthority, moderatorDeleted } from "./timeline.ts";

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
const MAX_DELAY = 2_147_483_647;
const MESSAGE_KINDS = [9, 11, 1111];

/** A currently readable, generation-fenced public or historical-private partition. */
export interface ChannelTimelineSource {
  readonly changes$: Observable<unknown>;
  read(query: ChannelVisibilityQuery, current: () => boolean): Promise<ChannelVisibilityWindow | undefined>;
  /** Optional exact raw authenticated proof lookup, without a visibility or ban filter. */
  retained?(ids: readonly string[], origin?: PlaneInfo): Promise<readonly Rumor[]>;
  /** Build a disclosure proof with the exact still-readable origin capability, never a current-key guess. */
  editProof?(row: ChannelVisibleRow): PinProof | undefined;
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
}

/** A bounded visible local window; completeness never implies relay coverage. */
export interface ChannelWindow<T> {
  readonly rows: T[];
  /** A bounded read has not settled for the current scope and policy yet. */
  readonly provisional?: boolean;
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
  readonly sources: readonly ChannelTimelineSource[];
  readonly policy: ChannelDisplayPolicy;
  current(): boolean;
};
type WindowRow = { rumor: Rumor; effects: Rumor[]; silent: boolean };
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
    return this.observe({ rows: [], complete: false, provisional: true }, async (ctx) => {
      const result = await this.window(ctx, filters, options, false);
      return { ...result, rows: result.rows.map(({ rumor }) => rumor) };
    });
  }

  /** Fetch a bounded message window and only the effect rows referring to its candidates. */
  messages$(options: ChannelWindowOptions = {}): Observable<ChannelWindow<ConcordChannelMessage>> {
    return this.observe({ rows: [], complete: false, provisional: true }, async (ctx) => {
      const window = await this.window(ctx, [{ kinds: MESSAGE_KINDS }], options, true);
      return {
        ...window,
        rows: window.rows.map(({ rumor, effects, silent }) => {
          const edit = newestValidEdit(rumor, effects, {
            channelId: this.channelId,
            deletions: effects.filter((effect) => effect.kind === 5),
            now: Date.now() / 1000,
          });
          const reactions = effects.filter((effect) =>
            effect.kind === 7 && effect.tags.filter(([key]) => key === "e").at(-1)?.[1] === rumor.id &&
            !deleted(effect, effects, ctx.policy)
          );
          return { rumor, edit, reactions, content: edit?.content ?? rumor.content, silent };
        }),
      };
    });
  }

  /** Exact, finite visible message lookup, including direct deletion effects. */
  async find(id: string): Promise<Rumor | undefined> {
    checkedTargets([id]);
    const page = await firstValueFrom(this.observe(undefined, (ctx) =>
      this.window(ctx, [{ ids: [id] }], {
        limit: 1,
      }, false), false));
    return page?.rows[0]?.rumor;
  }

  /** Exact, finite proof lookup for historical author deletion, independent of display policy. */
  retainedTargets(ids: readonly string[], origin?: PlaneInfo): Promise<readonly Rumor[]> {
    const targets = checkedTargets(ids);
    return firstValueFrom(this.observe([], async ({ sources }) => {
      if (sources.some((source) => !source.retained)) throw new Error("Channel proof lookup is unavailable");
      return unique((await Promise.all(sources.map((source) => source.retained!(targets, origin)))).flat());
    }, false));
  }

  /** Finite targeted lookups for pins and other bounded consumers, with no provisional empty emission. */
  effects(ids: readonly string[], extraDeleteIds: readonly string[] = []): Promise<ChannelEffects> {
    const targets = checkedTargets(ids), extra = checkedTargets(extraDeleteIds);
    return firstValueFrom(this.observe(
      { rumors: [], complete: false },
      (ctx) => this.readEffects(ctx, targets, extra, "pins"),
      false,
    ));
  }

  /** Reactive targeted effects for a single bounded Pin List, not full Chat history. */
  effects$(ids: readonly string[], extraDeleteIds: readonly string[] = []): Observable<ChannelEffects> {
    const targets = checkedTargets(ids), extra = checkedTargets(extraDeleteIds);
    return this.observe({ rumors: [], complete: false }, (ctx) => this.readEffects(ctx, targets, extra, "pins"));
  }

  private observe<T>(
    provisional: T,
    read: (ctx: ReadContext) => Promise<T>,
    initial = true,
  ): Observable<T> {
    // Scope/policy replacement synchronously clears old data. Ordinary evidence invalidation coalesces while the
    // bounded read drains; it neither cancels a usable result forever nor piles up an async backlog. A read that
    // overlapped only additive evidence (fresh arrivals and their admission) is still a valid, slightly older view:
    // it is published and then reread, so sustained ingest cannot starve the window. Any other change (take-back,
    // retirement, removal, reset, cutoff, clock or authority refresh) may withdraw a row the read already returned,
    // so that read is discarded instead.
    return new Observable<T>((observer) => {
      let snapshot: Snapshot | undefined;
      let change = 0;
      let withdrawal = 0;
      let dirty = false;
      let running = false;
      let changes: Subscription | undefined;
      let alarm: (() => void) | undefined;
      const schedule = () => {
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
            const current = () => !observer.closed && snapshot === active;
            try {
              const value = await read({ sources, policy, current });
              // Additive mid-run evidence left `dirty` set, so the loop rereads right after publishing.
              if (!current() || withdrawn !== withdrawal) continue;
              observer.next(value);
              if (observer.closed) return;
              alarm?.();
              const now = Date.now();
              const times = expirations(value).filter((ms) => ms > now);
              if (times.length) {
                alarm = scheduleEnvelopeTimer(() => {
                  if (initial) observer.next(provisional);
                  schedule();
                }, Math.min(MAX_DELAY, Math.min(...times) - now));
              }
            } catch (error) {
              if (!current()) continue;
              if (revision !== change || error instanceof StaleEnvelopeCursorError && dirty) continue;
              if (!initial) {
                observer.error(error);
                return;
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
          if (initial) observer.next(provisional);
          alarm?.();
          changes?.unsubscribe();
          changes = merge(...(value[0] ?? []).map((source) => source.changes$)).subscribe({
            next: (value) => {
              change++;
              if (!additive(value)) withdrawal++;
              schedule();
            },
            error: (error) => observer.error(error),
          });
          schedule();
        },
        error: (error) => observer.error(error),
      });
      return () => {
        snapshots.unsubscribe();
        changes?.unsubscribe();
        alarm?.();
      };
    }).pipe(takeUntil(this.disposed$));
  }

  private async window(
    ctx: ReadContext,
    filters: readonly Filter[],
    options: ChannelWindowOptions,
    messages: boolean,
  ): Promise<ChannelWindow<WindowRow>> {
    const limit = options.limit ?? DEFAULT_ROWS;
    if (!Number.isSafeInteger(limit) || limit < 1 || limit > MAX_ROWS || filters.length > 32) {
      throw new RangeError("Channel window exceeds its bounds");
    }
    const lanes: Lane[] = ctx.sources.map((source) => ({ source, done: false, rows: [] }));
    const counts = filters.map(() => 0);
    const requested = filters.map(({ limit: count, until, ...filter }) => ({
      ...filter,
      ...(count === 0 ? { limit: 0 } : {}),
      ...(options.before
        ? { until: Math.min(until ?? Infinity, Math.floor(options.before.ms / 1000)) }
        : until === undefined
        ? {}
        : { until }),
    }));
    const rows: WindowRow[] = [];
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
      const pages = await Promise.all(
        missing.map(({ source, cursor }) =>
          source.read(
            { filters: requested, limit: CANDIDATES, maxBytes: PAGE_BYTES, cursor, before: options.before },
            ctx.current,
          )
        ),
      );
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
          lane.rows = page.rows.filter(({ status }) => status === "history").map(({ envelope, silent }) => ({
            rumor: envelope.rumor,
            effects: [],
            silent,
          }));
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
      const effects = await this.readEffects(ctx, targets, [], messages ? "messages" : "deletions");
      if (!effects.complete) {
        complete = false;
        break; // Do not resurrect a target when its deletion evidence could not be exhausted.
      }
      for (const candidate of candidates) {
        if (
          isRumorExpired(candidate.rumor) || deleted(candidate.rumor, effects.rumors, ctx.policy) ||
          !matchesOnce(candidate.rumor, filters, counts)
        ) continue;
        const projected = { ...candidate, effects: effects.rumors };
        const cost = valueBytes(projected);
        if (bytes + cost > WINDOW_BYTES) {
          return { rows, complete: false, next: rows.length ? coordinate(rows.at(-1)!.rumor) : undefined };
        }
        bytes += cost;
        rows.push(projected);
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
    mode: "messages" | "deletions" | "pins",
  ): Promise<ChannelEffects> {
    const primaryDeletes = [...new Set([...targets, ...extraDeleteIds])];
    const effects = mode === "deletions"
      ? { rumors: [], complete: true, editProofs: undefined }
      : await targeted(targets, ctx.current, (target) =>
        this.readTargeted(
          ctx,
          [{ kinds: mode === "pins" ? [EDIT_KIND] : [EDIT_KIND, 7], "#e": [target] }],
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
              proof = source.editProof?.(row);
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

/** Only storage changes that explicitly claim they cannot withdraw admitted history are additive. */
function additive(change: unknown): boolean {
  return !!change && typeof change === "object" && "additive" in change && change.additive === true;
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
  const times: number[] = [];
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
