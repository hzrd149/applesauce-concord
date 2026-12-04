import { BehaviorSubject, type Observable } from "rxjs";
import type { ChannelCatchupScheduler } from "../sync/channel-catchup.ts";

/** Automatic message acquisition, independent of required authority and access evidence. */
export interface ConcordChannelSyncPolicy {
  /** Reconcile the accepted epoch on activation, epoch changes and recovery. */
  current: boolean;
  /** Subscribe to new accepted-epoch messages. Does not imply catchup or coverage. */
  live: boolean;
  /** Backfill older readable epochs; automatic reads respect the community's historySync ceiling. */
  history: boolean;
  /** Priority of current catchup only; historical reads always use their separate background lane. */
  priority: "foreground" | "background";
}

/** Local acquisition activity, not a claim of network or historical completeness. */
export interface ConcordChannelSyncStatus {
  /** Effective policy, including the automatic history ceiling. */
  policy: Readonly<ConcordChannelSyncPolicy>;
  /** Current finite reconciliation activity. */
  current: "disabled" | "idle" | "queued" | "running" | "settled" | "incomplete";
  /** Live selection and local subscription state; opened does not mean any relay delivered data. */
  live: "disabled" | "selected" | "opened" | "stopped";
  /** Historical message acquisition activity. */
  history: "disabled" | "idle" | "queued" | "running" | "settled" | "incomplete";
  /** Catchup is disabled or a read/gap could not be reconciled. */
  gaps: boolean;
}

interface Cell {
  overrides: Partial<ConcordChannelSyncPolicy>;
  status: BehaviorSubject<ConcordChannelSyncStatus>;
  current: AbortController;
  history: AbortController;
  jobs: Record<"current" | "history", Set<{ started: boolean; signal: AbortSignal }>>;
  receipts: Record<"current" | "history", Map<string | symbol, boolean>>;
  tokens: Record<"current" | "history", Map<string | symbol, symbol>>;
  currentSelection?: ReadonlySet<string>;
  selections: Map<string | symbol, ReadonlySet<string>>;
  gap: boolean;
}

/** Community-owned policy and activity, shared by every handle and private engine for a channel id. */
export class ChannelSyncPolicies {
  private readonly cells = new Map<string, Cell>();
  private disposed = false;
  private manualHistory = false;
  private dispatch?: { ready: Promise<void>; release(): void };

  constructor(
    private readonly defaults: Partial<ConcordChannelSyncPolicy>,
    private readonly historyEnabled: boolean,
    private readonly scheduler: ChannelCatchupScheduler,
    private readonly scope: string,
    private readonly changed: (id: string) => void,
  ) {}

  private policy(overrides: Partial<ConcordChannelSyncPolicy>): ConcordChannelSyncPolicy {
    const defaults = Object.fromEntries(Object.entries(this.defaults).filter(([, value]) => value !== undefined));
    const policy = {
      current: true,
      live: true,
      history: true,
      priority: "background" as const,
      ...defaults,
      ...overrides,
    };
    return { ...policy, history: policy.history && (this.historyEnabled || this.manualHistory) };
  }

  /** Hold only optional message dispatch while the owner installs initial authority transport. */
  holdDispatch(): void {
    if (this.dispatch || this.disposed) return;
    let release!: () => void;
    const ready = new Promise<void>((resolve) => release = resolve);
    this.dispatch = { ready, release };
  }

  /** Open the startup message gate without waiting for authority completion. */
  releaseDispatch(): void {
    const dispatch = this.dispatch;
    this.dispatch = undefined;
    dispatch?.release();
  }

  private async awaitDispatch(signal: AbortSignal): Promise<void> {
    const dispatch = this.dispatch;
    if (!dispatch) return;
    await new Promise<void>((resolve, reject) => {
      const cancel = () => reject(signal.reason);
      signal.addEventListener("abort", cancel, { once: true });
      if (signal.aborted) cancel();
      void dispatch.ready.then(resolve).finally(() => signal.removeEventListener("abort", cancel));
    });
    signal.throwIfAborted();
  }

  private cell(id: string): Cell {
    let cell = this.cells.get(id);
    if (!cell) {
      const policy = this.policy({});
      cell = {
        overrides: {},
        current: new AbortController(),
        history: new AbortController(),
        jobs: { current: new Set(), history: new Set() },
        receipts: { current: new Map(), history: new Map() },
        tokens: { current: new Map(), history: new Map() },
        gap: false,
        selections: new Map(),
        status: new BehaviorSubject<ConcordChannelSyncStatus>({
          policy,
          current: policy.current ? "idle" : "disabled",
          live: policy.live ? "selected" : "disabled",
          history: policy.history ? "idle" : "disabled",
          gaps: !policy.current,
        }),
      };
      this.cells.set(id, cell);
      if (this.disposed) {
        cell.current.abort();
        cell.history.abort();
        cell.status.complete();
      }
    }
    return cell;
  }

  /** Read the effective policy without enabling acquisition. */
  get(id: string): Readonly<ConcordChannelSyncPolicy> {
    return this.cell(id).status.value.policy;
  }

  /** Observe one id's local activity without starting a read. */
  observe(id: string): Observable<ConcordChannelSyncStatus> {
    return this.cell(id).status.asObservable();
  }

  /** Merge defined overrides, or remove them all when resetting inheritance. */
  set(id: string, patch: Partial<ConcordChannelSyncPolicy>, reset = false): void {
    if (this.disposed) return;
    const cell = this.cell(id);
    const prior = cell.status.value;
    const defined = Object.fromEntries(Object.entries(patch).filter(([, value]) => value !== undefined));
    cell.overrides = reset ? {} : { ...cell.overrides, ...defined };
    const policy = this.policy(cell.overrides);
    if (JSON.stringify(prior.policy) === JSON.stringify(policy)) return;
    const currentChanged = policy.current !== prior.policy.current || policy.priority !== prior.policy.priority;
    const historyChanged = policy.history !== prior.policy.history;
    for (const lane of ["current", "history"] as const) {
      if (policy[lane] !== prior.policy[lane] || (lane === "current" && policy.priority !== prior.policy.priority)) {
        cell[lane].abort();
        cell[lane] = new AbortController();
      }
    }
    cell.status.next({
      policy,
      current: currentChanged ? policy.current ? "idle" : "disabled" : prior.current,
      live: !policy.live ? "disabled" : prior.policy.live ? prior.live : "selected",
      history: historyChanged ? policy.history ? "idle" : "disabled" : prior.history,
      gaps: prior.gaps || !policy.current,
    });
    this.changed(id);
  }

  /** The current policy generation for one independently cancellable lane. */
  signal(id: string, lane: "current" | "history"): AbortSignal {
    return this.cell(id)[lane].signal;
  }

  /** Prune only superseded current source receipts; history receipts remain independently retryable. */
  selectCurrent(id: string, sources: readonly string[], owner: string | symbol = "current"): void {
    const cell = this.cell(id);
    if (sources.length) cell.selections.set(owner, new Set(sources));
    else cell.selections.delete(owner);
    const selected = new Set([...cell.selections.values()].flatMap((sources) => [...sources]));
    const changed = !cell.currentSelection || selected.size !== cell.currentSelection.size ||
      [...selected].some((source) => !cell.currentSelection!.has(source));
    cell.currentSelection = selected;
    for (const source of cell.receipts.current.keys()) {
      if (typeof source === "string" && !selected.has(source)) cell.receipts.current.delete(source);
    }
    for (const source of cell.tokens.current.keys()) {
      if (typeof source === "string" && !selected.has(source)) cell.tokens.current.delete(source);
    }
    this.activity(cell, "current", changed ? "idle" : cell.status.value.current);
  }

  private failed(cell: Cell, lane?: "current" | "history"): boolean {
    return lane
      ? [...cell.receipts[lane].values()].some((complete) => !complete)
      : this.failed(cell, "current") || this.failed(cell, "history");
  }

  private activity(cell: Cell, lane: "current" | "history", fallback: ConcordChannelSyncStatus[typeof lane]): void {
    if (this.disposed) return;
    const pending = [...cell.jobs[lane]].filter((job) => !job.signal.aborted);
    const state = !cell.status.value.policy[lane]
      ? "disabled"
      : pending.some((job) => job.started)
      ? "running"
      : pending.length
      ? "queued"
      : this.failed(cell, lane)
      ? "incomplete"
      : cell.receipts[lane].size
      ? "settled"
      : fallback;
    cell.status.next({
      ...cell.status.value,
      [lane]: state,
      gaps: !cell.status.value.policy.current || cell.gap || this.failed(cell),
    });
  }

  /** Existing explicit retryHistory is an opt-in, not an automatic policy override. */
  retryHistory(): void {
    this.manualHistory = true;
    for (const [id, cell] of this.cells) {
      const policy = this.policy(cell.overrides);
      cell.status.next({
        ...cell.status.value,
        policy,
        history: policy.history
          ? cell.status.value.history === "disabled" ? "idle" : cell.status.value.history
          : "disabled",
      });
      if (cell.history.signal.aborted) cell.history = new AbortController();
      if (!policy.history) this.gap(id);
    }
  }

  /** Record whether an owner actually holds an open local message subscription. */
  live(id: string, opened: boolean): void {
    const cell = this.cell(id);
    const live = cell.status.value.policy.live ? opened ? "opened" : "stopped" : "disabled";
    if (cell.status.value.live !== live) cell.status.next({ ...cell.status.value, live });
  }

  /** Retain a known acquisition gap until a successful current reconciliation repairs it. */
  gap(id: string): void {
    const cell = this.cell(id);
    cell.gap = true;
    if (!cell.status.value.gaps) cell.status.next({ ...cell.status.value, gaps: true });
  }

  /** Admit optional message work under its shared logical-channel slot and policy cancellation. */
  async run<T>(
    id: string,
    lane: "current" | "history",
    parent: AbortSignal,
    read: (signal: AbortSignal) => Promise<T>,
    source?: string,
  ): Promise<T> {
    const cell = this.cell(id);
    const generation = cell[lane];
    const signal = AbortSignal.any([parent, generation.signal]);
    signal.throwIfAborted();
    if (!cell.status.value.policy[lane]) throw new DOMException("Channel acquisition disabled", "AbortError");
    const job = { started: false, signal };
    const receipt = source ?? Symbol("read");
    const token = Symbol("attempt");
    cell.tokens[lane].set(receipt, token);
    const selected = () =>
      lane === "history" || typeof receipt !== "string" ||
      !cell.currentSelection || cell.currentSelection.has(receipt);
    const current = () => cell[lane] === generation && selected() && cell.tokens[lane].get(receipt) === token;
    cell.jobs[lane].add(job);
    const update = (state: ConcordChannelSyncStatus[typeof lane]) => {
      const prior = cell.status.value[lane];
      this.activity(cell, lane, current() ? state : prior === "running" || prior === "queued" ? "idle" : prior);
    };
    update("queued");
    try {
      if (this.dispatch) await this.awaitDispatch(signal);
      const result = await this.scheduler.run(
        `${this.scope}:${id}`,
        lane,
        () => this.get(id).priority,
        signal,
        async (attempt) => {
          job.started = true;
          update("running");
          return await read(attempt);
        },
        () => {
          job.started = false;
          if (current()) cell.receipts[lane].set(receipt, false);
          update("queued");
        },
      );
      cell.jobs[lane].delete(job);
      const incomplete = result !== null && typeof result === "object" && "complete" in result &&
        result.complete === false;
      if (current()) cell.receipts[lane].set(receipt, !signal.aborted && !incomplete);
      if (
        current() && lane === "current" && !signal.aborted && result !== null && typeof result === "object" &&
        "complete" in result && result.complete === true && !this.failed(cell)
      ) cell.gap = false;
      update(incomplete || signal.aborted ? "incomplete" : "settled");
      return result;
    } catch (error) {
      cell.jobs[lane].delete(job);
      if (current()) cell.receipts[lane].set(receipt, false);
      update("incomplete");
      throw error;
    }
  }

  /** Stop queued/in-flight acquisition; owners still drain physical writes before erasure. */
  dispose(): void {
    this.disposed = true;
    for (const cell of this.cells.values()) {
      cell.current.abort();
      cell.history.abort();
      cell.status.complete();
    }
    this.releaseDispatch();
  }
}
