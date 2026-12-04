import type { Rumor } from "applesauce-core/helpers/event";
import { BehaviorSubject, Observable, type Subscription } from "rxjs";
import { rumorMs } from "../../../helpers/stream.ts";
import {
  type Envelope,
  type EnvelopeChange,
  type EnvelopeFilters,
  EnvelopePageBudgetError,
  type EnvelopeQuery,
  type EnvelopeScope,
  type EnvelopeWriteReceipt,
  type Page,
  type PageResult,
  StaleEnvelopeCursorError,
  type StoredEnvelope,
} from "./database.ts";
import { sourceKey } from "./evidence.ts";
import type { PendingWrite, PendingWriteEvent, PendingWriteOverlay } from "./pending-overlay.ts";
import { binding, filterList, matchesRumor, matchesScope, MAX_VALUE_BYTES, valueBytes } from "./query.ts";
import type { EnvelopeWorkOptions } from "./reader.ts";
import { ResidentEvidence } from "./resident-evidence.ts";
import { EnvelopeOperationError, scheduleEnvelopeTimer } from "./scheduler.ts";

/** Explicit cap on distinct resident rows and their serialized UTF-8 size. */
export interface EnvelopeResidentBudget {
  maxRows: number;
  maxBytes: number;
}

/** Newest bounded window; hydration is tracked separately from the first emission. */
export interface EnvelopeWindowOptions extends EnvelopeResidentBudget {
  limit: number;
}

/**
 * Read coverage, never implied by the presence or absence of rows. A `provisional` view with `covers` is re-reading
 * after a non-destructive change: its rows still include every row of the `ready` read at that revision, and no
 * not-yet-durable row is among them.
 */
export type EnvelopeHydration =
  | { status: "provisional"; covers?: number }
  | { status: "ready"; revision: number }
  | { status: "incomplete"; reason: "budget" | "refill" | "storage" | "write"; error?: unknown; revision?: number }
  | { status: "error"; error: unknown };

/** Rows and their coverage, published together from the same state update. */
export interface EnvelopeView<Row> {
  /** Bounded rows; treat as read-only, the same array is re-emitted until the rows change. */
  rows: Row[];
  hydration: EnvelopeHydration;
  /** Local row revision; unchanged when just hydration changes. */
  rowsRevision?: number;
  /** Only an intermediate page of the first durable refill, never a write or invalidation. */
  coldPage?: true;
}

/** Proof representatives and their coverage. */
export type EnvelopeEvidenceView = EnvelopeView<Envelope>;

/** Distinct rumors and their coverage. */
export type EnvelopeRumorView = EnvelopeView<Rumor>;

/** Newest bounded rumor window; the first emission is immediate and coverage follows in `hydration`. */
export interface EnvelopeWindowViewOptions extends EnvelopeWindowOptions {
  mode: "window";
}

/** Budgeted distinct rumor inputs; inspect `hydration` before assuming they are complete. */
export interface EnvelopeResidentViewOptions extends EnvelopeResidentBudget {
  mode: "resident";
}

/** Budgeted proof representatives coalesced by rumor, seal, and verified source set. */
export interface EnvelopeEvidenceViewOptions extends EnvelopeResidentBudget {
  mode: "evidence";
}

/** Projection shape and budget for a live envelope view. */
export type EnvelopeViewOptions = EnvelopeWindowViewOptions | EnvelopeResidentViewOptions | EnvelopeEvidenceViewOptions;

/** View cache limits. */
export interface EnvelopeViewCacheOptions {
  maxViews?: number;
  maxViewRows?: number;
  maxViewBytes?: number;
  maxRefillPages?: number;
  maxScanBytes?: number;
}

/** Scheduled durable page reads that refill views. */
export interface EnvelopeViewSource {
  /** Distinct-rumor page. */
  page(
    filters: EnvelopeFilters,
    scope: EnvelopeScope,
    page: Page,
    options: EnvelopeWorkOptions,
  ): Promise<PageResult<Rumor>>;
  /** Original envelope page. */
  envelopes(
    query: EnvelopeQuery,
    scope: EnvelopeScope,
    page: Page,
    options: EnvelopeWorkOptions,
  ): Promise<PageResult<StoredEnvelope>>;
}

/** Whether a view still holds a complete durable read: `ready`, or re-reading without dropping or adding to it. */
export function isSettledHydration(hydration: EnvelopeHydration): boolean {
  return hydration.status === "ready" || (hydration.status === "provisional" && hydration.covers !== undefined);
}

/** Projection shape of a live envelope view. */
export type EnvelopeViewMode = EnvelopeViewOptions["mode"];

interface ViewOptions {
  filters: EnvelopeFilters;
  scope: EnvelopeScope;
  mode: EnvelopeViewMode;
  limit: number;
  maxBytes: number;
}

type ViewRow = Rumor | Envelope;
const rowBytes = new WeakMap<ViewRow, number>();
const evidenceKeys = new WeakMap<Envelope, string>();

interface ViewState {
  rows: ViewRow[];
  hydration: EnvelopeHydration;
  rowsRevision: number;
  coldPage?: true;
}

interface View {
  opts: ViewOptions;
  state: BehaviorSubject<ViewState>;
  controller: AbortController;
  refs: number;
  revision: number;
  destructiveRevision: number;
  firstRefill: boolean;
  dirty: boolean;
  running: boolean;
  base: ViewRow[];
  writeLosses: Map<string, unknown>;
  writeLossOverflow: boolean;
  hydration: EnvelopeHydration;
  /** Revision of the last ready read that `base` still holds, until a destructive or uncertain change. */
  covered?: number;
  lastWriteId?: string;
  commits?: { from: number; through: number; rows: Map<string, StoredEnvelope> };
  evidence?: ResidentEvidence;
}

function positive(value: number, name: string): number {
  if (!Number.isSafeInteger(value) || value < 1) throw new RangeError(`Invalid ${name}`);
  return value;
}

function yieldToStorage(signal: AbortSignal): Promise<void> {
  if (signal.aborted) return Promise.resolve();
  return new Promise((resolve) => {
    const done = () => {
      cancelTimer();
      signal.removeEventListener("abort", done);
      resolve();
    };
    const cancelTimer = scheduleEnvelopeTimer(done, 0);
    signal.addEventListener("abort", done, { once: true });
  });
}

function readKey(row: ViewRow): string {
  if (!("rumor" in row)) return row.id;
  let key = evidenceKeys.get(row);
  if (key === undefined) {
    key = JSON.stringify([row.rumorId, row.seal.id, [...new Set(row.sources.map(sourceKey))].sort()]);
    evidenceKeys.set(row, key);
  }
  return key;
}

function compareRows(a: ViewRow, b: ViewRow, scope: EnvelopeScope): number {
  if ("rumor" in a && "rumor" in b) {
    return b.wrapCreatedAt - a.wrapCreatedAt || (a.wrapId < b.wrapId ? -1 : a.wrapId > b.wrapId ? 1 : 0);
  }
  const ra = a as Rumor;
  const rb = b as Rumor;
  const time = scope.order === "protocol" ? rumorMs(rb) - rumorMs(ra) : rb.created_at - ra.created_at;
  return time || (ra.id < rb.id ? -1 : ra.id > rb.id ? 1 : 0);
}

function sameRow(a: ViewRow, b: ViewRow): boolean {
  if (a === b) return true;
  if ("rumor" in a && "rumor" in b) {
    if (a.wrapId !== b.wrapId || readKey(a) !== readKey(b) || a.relays.length !== b.relays.length) return false;
    if (
      a.sources.some((source) =>
        !b.sources.some((other) => sourceKey(source) === sourceKey(other) && source.beforeMs === other.beforeMs)
      )
    ) return false;
    return a.relays.every((relay) => b.relays.some((other) => relay.url === other.url && relay.type === other.type));
  }
  return !("rumor" in a) && !("rumor" in b) && a.id === b.id;
}

function collectRows(view: ViewOptions, rows: Iterable<ViewRow>): { rows: ViewRow[]; overflow: boolean } {
  const distinct = new Map<string, ViewRow>();
  for (const row of rows) {
    const key = readKey(row);
    const previous = distinct.get(key);
    if (!previous || compareRows(row, previous, view.scope) < 0) distinct.set(key, row);
  }
  const ordered = [...distinct.values()].sort((a, b) => compareRows(a, b, view.scope));
  const filters = filterList(view.filters);
  const counts = filters.map(() => 0);
  let bytes = 2; // Serialized array brackets.
  const result: ViewRow[] = [];
  for (const row of ordered) {
    if (view.mode !== "evidence") {
      const matched = filters.map((f, i) => counts[i] < (f.limit ?? Infinity) && matchesRumor(f, row as Rumor));
      if (!matched.includes(true)) continue;
      matched.forEach((match, i) => {
        if (match) counts[i]++;
      });
    }
    let bytesForRow = rowBytes.get(row);
    if (bytesForRow === undefined) {
      bytesForRow = valueBytes(row);
      rowBytes.set(row, bytesForRow);
    }
    const size = bytesForRow + Number(result.length > 0);
    if (result.length >= view.limit || bytes + size > view.maxBytes) return { rows: result, overflow: true };
    result.push(row);
    bytes += size;
  }
  return { rows: result, overflow: false };
}

/** Shared, reference-counted, bounded live read projections merged with pending writes. */
export class EnvelopeViewCache {
  private readonly views = new Map<string, View>();
  private readonly waitingForCapacity = new Set<View>();
  private readonly subscriptions: Subscription[] = [];
  private readonly maxViews: number;
  private readonly maxViewRows: number;
  private readonly maxViewBytes: number;
  private readonly maxRefillPages: number;
  private readonly maxScanBytes: number;
  private disposed = false;

  /** Validate caps and follow overlay and capacity notifications. */
  constructor(
    private readonly source: EnvelopeViewSource,
    private readonly overlay: PendingWriteOverlay,
    capacity$: Observable<void>,
    options: EnvelopeViewCacheOptions = {},
  ) {
    this.maxViews = positive(options.maxViews ?? 32, "envelope view count");
    this.maxViewRows = positive(options.maxViewRows ?? 4096, "envelope view row cap");
    this.maxViewBytes = positive(options.maxViewBytes ?? 16 * 1024 * 1024, "envelope view byte cap");
    this.maxRefillPages = positive(options.maxRefillPages ?? 1024, "envelope refill cap");
    this.maxScanBytes = positive(options.maxScanBytes ?? 1024 * 1024, "envelope refill byte cap");
    if (this.maxScanBytes > MAX_VALUE_BYTES) throw new RangeError("Envelope refill byte cap exceeds adapter limit");
    this.subscriptions.push(
      capacity$.subscribe(() => {
        for (const view of this.waitingForCapacity) this.refresh(view);
        this.waitingForCapacity.clear();
      }),
      overlay.events$.subscribe((event) => this.pendingEvent(event)),
    );
  }

  /** Observe one shared view; rows and hydration arrive together from the same state update. */
  observe(
    filters: EnvelopeFilters,
    scope: EnvelopeScope,
    options: EnvelopeViewOptions,
  ): Observable<EnvelopeView<ViewRow>> {
    filterList(filters);
    const { mode } = options;
    if (mode !== "window" && mode !== "resident" && mode !== "evidence") {
      throw new RangeError("Invalid envelope view mode");
    }
    const maxRows = positive(options.maxRows, "envelope row budget");
    const maxBytes = positive(options.maxBytes, "envelope byte budget");
    const requested = mode === "window" ? positive(options.limit, "envelope window limit") : maxRows;
    if (maxRows > this.maxViewRows || maxBytes > this.maxViewBytes) {
      throw new RangeError("Envelope view exceeds store caps");
    }
    const opts = structuredClone({ filters, scope, mode, limit: Math.min(maxRows, requested), maxBytes });
    const key = binding(opts);
    return new Observable((subscriber) => {
      if (this.disposed) {
        subscriber.complete();
        return;
      }
      let view = this.views.get(key);
      if (!view) {
        if (this.views.size >= this.maxViews) {
          subscriber.next({ rows: [], hydration: { status: "incomplete", reason: "budget" }, rowsRevision: 0 });
          subscriber.complete();
          return;
        }
        view = {
          opts,
          state: new BehaviorSubject<ViewState>({ rows: [], hydration: { status: "provisional" }, rowsRevision: 0 }),
          controller: new AbortController(),
          refs: 0,
          revision: 0,
          destructiveRevision: 0,
          firstRefill: true,
          dirty: false,
          running: false,
          base: [],
          writeLosses: new Map(),
          writeLossOverflow: false,
          hydration: { status: "provisional" },
        };
        this.views.set(key, view);
        this.emit(view);
        this.refresh(view);
      }
      view.refs++;
      const acquired = view;
      let source: ViewRow[] | undefined;
      let rows: ViewRow[] = [];
      const sub = acquired.state.subscribe({
        next: (value) => {
          // Subscribers may annotate events. Never give out the queued write's snapshot or let an observer mutate
          // the cache behind its byte accounting; clone once per row change so hydration-only updates stay cheap.
          if (value.rows !== source) {
            source = value.rows;
            rows = structuredClone(value.rows);
          }
          subscriber.next({ ...value, rows });
        },
        complete: () => subscriber.complete(),
      });
      return () => {
        sub.unsubscribe();
        if (--acquired.refs === 0) {
          acquired.controller.abort();
          this.waitingForCapacity.delete(acquired);
          this.views.delete(key);
        }
      };
    });
  }

  private rowFor(view: View, row: StoredEnvelope): ViewRow | undefined {
    if (
      !matchesScope(row, view.opts.scope) ||
      !filterList(view.opts.filters).some((filter) => matchesRumor(filter, row.rumor))
    ) {
      return;
    }
    if (view.opts.mode !== "evidence") {
      // Rumor queries seek this exclusive boundary separately from envelope scope matching.
      // Apply the same ordering to receipt and optimistic rows before merging them into a view.
      const before = view.opts.scope.beforeProtocol;
      if (before && (row.ms > before.ms || (row.ms === before.ms && row.rumorId <= before.id))) return;
      return row.rumor;
    }
    const { projection: _projection, sourceRevision: _sourceRevision, ...evidence } = row;
    return evidence;
  }

  private pendingFor(view: View, entry: PendingWrite): ViewRow | undefined {
    return entry.fenced || (view.opts.scope.generation && view.opts.scope.generation !== entry.lease.generation)
      ? undefined
      : this.rowFor(view, entry.row);
  }

  private emit(view: View, coldPage = false): void {
    if (view.controller.signal.aborted || this.disposed) return;
    let pending = false;
    let unknown = this.overlay.uncertain(view.opts.scope.partition);
    const rows = [...view.base];
    let held: Map<string, ViewRow> | undefined;
    for (const entry of this.overlay.entries()) {
      const row = this.pendingFor(view, entry);
      if (!row) continue;
      unknown ||= entry.unknown;
      // Re-admitting an already held row (a relay echo of an own write, say) adds no evidence.
      held ??= new Map(view.base.map((known) => [readKey(known), known]));
      const known = held.get(readKey(row));
      if (known && ("rumor" in row ? "rumor" in known && known.wrapId === row.wrapId : true)) continue;
      pending = true;
      rows.push(row);
    }
    const result = collectRows(view.opts, rows);
    const previous = view.state.value;
    const stable = result.rows.length === previous.rows.length &&
      result.rows.every((row, i) => sameRow(row, previous.rows[i]));
    const lost = view.writeLossOverflow || view.writeLosses.size > 0;
    const hydration: EnvelopeHydration = unknown
      ? { status: "incomplete", reason: "write" }
      : lost && view.hydration.status !== "error"
      ? { status: "incomplete", reason: "write", error: view.writeLosses.values().next().value }
      : pending && isSettledHydration(view.hydration)
      ? { status: "provisional" }
      : view.hydration;
    const cold = coldPage && !stable && !pending && !unknown && !lost && hydration.status === "provisional";
    if (!stable || hydration !== previous.hydration) {
      view.state.next({
        rows: stable ? previous.rows : result.rows,
        rowsRevision: stable ? previous.rowsRevision : previous.rowsRevision + 1,
        hydration,
        ...(cold ? { coldPage: true } : {}),
      });
    }
  }

  private pendingEvent(event: PendingWriteEvent): void {
    if (event.type === "changed") this.pendingChanged(event.entry);
    else if (event.type === "settled") this.settled(event.entry, event.success, event.error);
    else this.refreshPartition(event.partition);
  }

  private pendingChanged(entry: PendingWrite): void {
    for (const view of this.views.values()) if (this.pendingFor(view, entry)) this.emit(view);
  }

  private refreshPartition(partition: string): void {
    for (const view of this.views.values()) {
      if (view.opts.scope.partition !== partition) continue;
      // An unknown-outcome mutation may have removed held rows.
      view.covered = undefined;
      view.commits = undefined;
      this.refresh(view);
    }
  }

  private settled(entry: PendingWrite, success: boolean, error: unknown): void {
    if (this.disposed) return;
    if (success && entry.receipt && !entry.fenced) this.committed(entry.receipt);
    for (const view of this.views.values()) {
      const row = this.pendingFor(view, entry);
      if (!row) continue;
      const key = JSON.stringify([entry.row.wrapId, readKey(entry.row)]);
      if (success) {
        if (entry.receipt) {
          view.writeLosses.delete(key);
          this.emit(view);
          continue;
        }
        // Keep just the bounded hot head until an indexed read confirms it. A duplicate put
        // cannot establish the row's current disposition, so scoped visibility uses DB reads.
        if (view.opts.scope.disposition === undefined && view.opts.scope.hasHeldSource === undefined) {
          view.base = collectRows(view.opts, [...view.base, row]).rows;
        }
        view.writeLosses.delete(key);
        this.refresh(view);
      } else {
        if (view.writeLosses.size < Math.min(32, view.opts.limit) || view.writeLosses.has(key)) {
          view.writeLosses.set(key, error);
        } else view.writeLossOverflow = true;
      }
      this.emit(view);
    }
  }

  /** Refill views a durable change may affect; fence the overlay first. */
  invalidate(change: EnvelopeChange): void {
    if (this.disposed) return;
    if (change.receipt) {
      this.committed(change.receipt);
      return;
    }
    const applies = (partition: string) => change.partition === undefined || change.partition === partition;
    for (const view of this.views.values()) {
      if (!applies(view.opts.scope.partition)) continue;
      if (change.writeId && change.writeId === view.lastWriteId) continue;
      view.commits = undefined;
      // Exact source hints accompany content insertion or new sources. Scope-less mutations,
      // generation changes and unknown outcomes still invalidate conservatively.
      const selected = view.opts.scope.sources;
      if (
        selected && change.type === "inserted" && change.sourceKeys &&
        !selected.some((source) => change.sourceKeys!.includes(sourceKey(source)))
      ) continue;
      if (
        change.type === "reset" || change.type === "removed" ||
        (change.type === "updated" &&
          (view.opts.scope.disposition !== undefined || view.opts.scope.hasHeldSource !== undefined))
      ) {
        view.base = [];
        view.covered = undefined;
        view.destructiveRevision++;
      }
      // Only a change that claims it cannot withdraw admitted history (a fresh insertion, relay-only or first
      // judgment) keeps covering the last read; a new source or a take-back judgment may narrow held rows.
      if (change.additive !== true) view.covered = undefined;
      this.refresh(view);
    }
  }

  /** Maintain a covered working set from the result already known at commit. */
  private committed(receipt: EnvelopeWriteReceipt): void {
    // Change-stream observers and callers own their receipts; keep cache accounting private.
    receipt = structuredClone(receipt);
    for (const view of this.views.values()) {
      if (
        view.opts.scope.partition !== receipt.lease.partition ||
        (view.opts.scope.generation && view.opts.scope.generation !== receipt.lease.generation) ||
        view.lastWriteId === receipt.id
      ) continue;
      view.lastWriteId = receipt.id;
      if (view.covered !== undefined && receipt.revision <= view.covered) continue;
      if (view.commits && receipt.revision <= view.commits.through) continue;
      if (this.applyCovered(view, receipt)) {
        view.covered = receipt.revision;
        view.hydration = { status: "ready", revision: receipt.revision };
        this.emit(view);
        continue;
      }
      view.evidence = undefined;
      const leavingRumors = new Set(
        receipt.rows.filter((row) => !matchesScope(row, view.opts.scope)).map((row) => row.rumorId),
      );
      const leavesScope = view.base.some((held) => leavingRumors.has("rumor" in held ? held.rumorId : held.id));
      if (receipt.complete === false || receipt.removed?.length || leavesScope) {
        // A rumor view does not retain every wrap: reconcile withdrawals to recover any remaining representative.
        view.base = [];
        view.covered = undefined;
        view.commits = undefined;
        view.destructiveRevision++;
        this.refresh(view);
        continue;
      }
      if (receipt.evidenceUpdated) {
        view.base = this.mergeRows(view, view.base, receipt.rows).rows;
        view.destructiveRevision++;
      }
      if (!receipt.evidenceUpdated && view.opts.mode === "evidence" && view.running) {
        let commits = view.commits;
        if (commits && commits.through !== receipt.previousRevision) {
          view.commits = undefined;
          view.covered = undefined;
          this.refresh(view);
          continue;
        }
        commits ??= view.commits = {
          from: receipt.previousRevision,
          through: receipt.revision,
          rows: new Map(),
        };
        for (const row of receipt.rows) commits.rows.set(row.wrapId, row);
        commits.through = receipt.revision;
        if (commits.rows.size <= view.opts.limit && valueBytes([...commits.rows.values()]) <= view.opts.maxBytes) {
          view.base = this.mergeCommits(view, view.base).rows;
          this.emit(view);
          continue;
        }
      }
      // Missing coverage or changed provenance may uncover nonresident representatives.
      // Keep the conservative hydration path until a complete baseline is available.
      view.covered = undefined;
      view.commits = undefined;
      this.refresh(view);
    }
  }

  /** Install one contiguous complete delta, only when the resident projection proves its own coverage. */
  private applyCovered(view: View, receipt: EnvelopeWriteReceipt): boolean {
    if (
      view.hydration.status !== "ready" || view.running ||
      view.covered !== receipt.previousRevision || receipt.complete === false
    ) return false;
    if (view.evidence) {
      if (!this.retainEvidence(view, view.evidence, receipt.rows, receipt.removed?.map(({ wrapId }) => wrapId))) {
        return false;
      }
      view.base = collectRows(view.opts, view.evidence.rows()).rows;
      return true;
    }
    if (view.opts.mode === "evidence") {
      // A coalesced baseline whose exact wraps exceeded the budget cannot prove replacements.
      if (receipt.evidenceUpdated || receipt.removed?.length) return false;
      const leaving = new Set(
        receipt.rows.filter((row) => !matchesScope(row, view.opts.scope)).map((row) => row.rumorId),
      );
      if (view.base.some((row) => leaving.has((row as Envelope).rumorId))) return false;
    } else {
      // Indexed rumor pages intentionally carry no wrap provenance. A final matching wrap is a
      // sufficient witness, but losing one without a witness requires an indexed refill to find
      // alternate wraps (and, for a window, its missing edge).
      const witnessed = new Set(
        receipt.rows.filter((row) => this.rowFor(view, row)).map((row) => row.rumorId),
      );
      const affected = new Set([
        ...(receipt.removed ?? []).map(({ rumorId }) => rumorId),
        ...receipt.rows.filter((row) => !matchesScope(row, view.opts.scope)).map((row) => row.rumorId),
      ]);
      if (view.base.some((row) => affected.has((row as Rumor).id) && !witnessed.has((row as Rumor).id))) {
        return false;
      }
    }
    const merged = this.mergeRows(view, view.base, receipt.rows);
    if (merged.overflow && view.opts.mode !== "window") return false;
    view.base = merged.rows;
    return true;
  }

  /** Replace exact wraps before coalescing; immutable rumor identities only need union and ordering. */
  private mergeRows(
    view: View,
    rows: ViewRow[],
    committed: readonly StoredEnvelope[],
  ): { rows: ViewRow[]; overflow: boolean } {
    const wraps = new Set(committed.map((row) => row.wrapId));
    return collectRows(view.opts, [
      ...rows.filter((row) => !("rumor" in row) || !wraps.has(row.wrapId)),
      ...committed.flatMap((row) => this.rowFor(view, row) ?? []),
    ]);
  }

  private mergeCommits(view: View, rows: ViewRow[]): { rows: ViewRow[]; overflow: boolean } {
    const commits = view.commits?.rows;
    return commits ? this.mergeRows(view, rows, [...commits.values()]) : collectRows(view.opts, rows);
  }

  private retainEvidence(
    view: View,
    evidence: ResidentEvidence,
    rows: Iterable<StoredEnvelope>,
    removed: string[] = [],
  ): boolean {
    const selected: StoredEnvelope[] = [];
    for (const row of rows) {
      if (this.rowFor(view, row)) selected.push(row);
      else removed.push(row.wrapId);
    }
    return evidence.apply(selected, removed);
  }

  private refresh(view: View): void {
    view.evidence = undefined;
    view.revision++;
    view.dirty = true;
    // A non-destructive refill keeps every held row, so it does not retract a completed read.
    view.hydration = view.covered === undefined
      ? { status: "provisional" }
      : { status: "provisional", covers: view.covered };
    this.emit(view);
    if (view.running || view.controller.signal.aborted || this.disposed) return;
    view.running = true;
    queueMicrotask(() => void this.refill(view));
  }

  private async refill(view: View): Promise<void> {
    const { opts, controller: { signal } } = view;
    // A bulk resident scan is not itself an authority mutation; let it share
    // ordinary foreground slots, preserving the reserve if reads hang.
    const work = { signal, priority: "foreground" as const };
    try {
      // A dirty scan restarts from the head. Keep the last known bounded rows (unless a
      // removal invalidated them); don't publish a stale continuation as coherent data.
      let restarts = 0;
      while (view.dirty && !signal.aborted && !this.disposed) {
        view.dirty = false;
        const version = view.revision;
        const destructive = view.destructiveRevision;
        let cursor: string | undefined;
        let revision = 0;
        let rows: ViewRow[] = [];
        let evidence = opts.mode === "evidence" ? new ResidentEvidence(opts.limit, opts.maxBytes) : undefined;
        let complete = false;
        let overflow = false;
        // Keep the first evidence result small, then amortize growing snapshots
        // and indexed reads without exceeding bounded per-page work. A restarted
        // scan gets the same responsive first page.
        let evidencePageLimit = 8;
        try {
          for (let i = 0; i < this.maxRefillPages; i++) {
            const page: Page = {
              limit: opts.mode === "window"
                ? Math.min(opts.limit, 16)
                : opts.mode === "evidence"
                ? evidencePageLimit
                : 16,
              maxBytes: this.maxScanBytes,
              cursor,
              consistency: opts.mode === "evidence" ? "reconcile" : "strict",
            };
            const result: PageResult<ViewRow> = opts.mode === "evidence"
              ? await this.source.envelopes({}, opts.scope, page, work)
              : await this.source.page(opts.filters, opts.scope, page, work);
            if (signal.aborted || this.disposed) return;
            if (version !== view.revision && (i > 0 || destructive !== view.destructiveRevision)) break;
            if (opts.mode === "evidence") {
              const baseline = result.boundaryRevision ?? result.revision;
              if (
                result.revision !== baseline &&
                (!view.commits || view.commits.from > baseline || view.commits.through < result.revision)
              ) throw new StaleEnvelopeCursorError();
              revision = Math.max(baseline, view.commits?.through ?? baseline);
            } else {
              if (result.changed || (i > 0 && revision !== result.revision)) throw new StaleEnvelopeCursorError();
              revision = result.revision;
            }
            const batch = opts.mode === "evidence"
              ? result.rows.flatMap((row) => this.rowFor(view, row as StoredEnvelope) ?? [])
              : result.rows;
            if (evidence && !this.retainEvidence(view, evidence, result.rows as StoredEnvelope[])) evidence = undefined;
            const collected = this.mergeCommits(view, [...rows, ...batch]);
            rows = collected.rows;
            cursor = result.cursor;
            overflow = collected.overflow;
            // A concurrent insert cannot invalidate already authenticated evidence.
            // Keep such head updates provisional and retry, but never merge an old
            // read across a removal, scoped disposition change, or generation reset.
            view.base = collectRows(opts, [...rows, ...view.base]).rows;
            this.emit(view, view.firstRefill && opts.mode === "evidence" && version === view.revision && !!cursor);
            evidencePageLimit = Math.min(evidencePageLimit * 2, 128);
            if (version !== view.revision) break;
            if (overflow || !cursor || (opts.mode === "window" && rows.length >= opts.limit)) {
              complete = !overflow && (!cursor || opts.mode === "window");
              if (opts.mode === "window" && rows.length >= opts.limit) complete = true;
              break;
            }
          }
          if (version === view.revision) {
            view.firstRefill = false;
            if (complete || overflow) view.base = rows;
            view.hydration = complete
              ? { status: "ready", revision }
              : { status: "incomplete", reason: overflow ? "budget" : "refill", revision };
            view.covered = complete ? revision : undefined;
            if (evidence && view.commits && !this.retainEvidence(view, evidence, view.commits.rows.values())) {
              evidence = undefined;
            }
            view.evidence = complete ? evidence : undefined;
            if (view.evidence) view.base = collectRows(opts, view.evidence.rows()).rows;
            view.commits = undefined;
            this.emit(view);
          }
        } catch (error) {
          if (signal.aborted || this.disposed) return;
          // Churn moved the cursor; a view still covering its last read retries rather than failing. Under sustained
          // additive inserts that retry is unbounded, but the restart guard below yields to storage every 3 restarts.
          if (error instanceof StaleEnvelopeCursorError && (restarts < 2 || view.covered !== undefined)) {
            view.dirty = true;
          } else if (version === view.revision) {
            view.firstRefill = false;
            if (error instanceof EnvelopeOperationError && error.reason === "capacity") {
              this.waitingForCapacity.add(view);
            }
            view.covered = undefined;
            view.hydration = error instanceof EnvelopePageBudgetError
              ? { status: "incomplete", reason: "budget", error }
              : error instanceof EnvelopeOperationError
              ? { status: "incomplete", reason: "storage", error }
              : { status: "error", error };
            this.emit(view);
          }
        }
        if (++restarts > 2 && view.dirty) {
          // Steady inserts never drop held rows, so a covering view stays settled while it catches up.
          view.hydration = view.covered === undefined
            ? { status: "incomplete", reason: "refill" }
            : { status: "provisional", covers: view.covered };
          this.emit(view);
          // Give other scopes a turn under steady mutation and retry from the head.
          await yieldToStorage(signal);
          restarts = 0;
        }
      }
    } finally {
      view.running = false;
    }
  }

  /** Report an adapter change-stream failure on every live view. */
  fail(error: unknown): void {
    for (const view of this.views.values()) {
      view.covered = undefined;
      view.hydration = { status: "error", error };
      this.emit(view);
    }
  }

  /** Release reactive projections and cancel their reads. */
  dispose(): void {
    if (this.disposed) return;
    this.disposed = true;
    for (const subscription of this.subscriptions) subscription.unsubscribe();
    for (const view of this.views.values()) {
      view.controller.abort();
      view.state.complete();
    }
    this.views.clear();
    this.waitingForCapacity.clear();
  }
}
