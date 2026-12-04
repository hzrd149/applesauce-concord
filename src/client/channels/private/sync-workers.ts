import type { PlaneInfo } from "../../../helpers/keys.ts";
import { deriveChannelKeys } from "../../../helpers/keys.ts";
import type { ChannelKey, JoinMaterial } from "../../../types.ts";
import { type ChannelSyncContext, syncChannelMessages, syncChannelRekeys } from "../../sync/channel-sync.ts";
import type { StreamBatch, StreamSyncContext } from "../../sync/sync-stream.ts";
import type { PrivateChannelJobs } from "./jobs.ts";
import { sameRekeySources } from "./planes.ts";
import type { PrivateRekeyLedger } from "./rekey-ledger.ts";
import type { PrivateChannelScope } from "./scope.ts";
import type { PrivateChannelState } from "./state.ts";
import { type HistoryCheckpoints, historyReadScope } from "../../sync/history-checkpoints.ts";

/** Forward-session continuations kept for cancelled current reads before coverage is declared incomplete. */
const FORWARD_BACKLOG_LIMIT = 256;
/** Distinct live-wrap gaps queued for recovery. */
const MESSAGE_GAP_LIMIT = 16;

/** How the workers read relays: per-job sync contexts over the engine's merged transport. */
export interface PrivateSyncReads {
  /** A sync context for one job; `relays` and `material` default to the current transport and community material. */
  context(signal: AbortSignal, relays?: string[], material?: JoinMaterial): ChannelSyncContext & StreamSyncContext;
  /** The merged transport target. */
  transport(): string[];
  /** The plane `author` currently opens under, if any. */
  plane(author: string): PlaneInfo | undefined;
}

/** What {@link PrivateChannelSyncWorkers} read, schedule through and report to. */
export interface PrivateChannelSyncWorkersOptions
  extends
    Pick<PrivateChannelScope, "channelId" | "authority" | "historySync" | "sync" | "activity" | "reads" | "failed"> {
  /** The engine's lifecycle flags and accepted key. */
  readonly state: Readonly<Pick<PrivateChannelState, "disposed" | "historical" | "channelKey" | "keys" | "readable">>;
  /** Tracked jobs, the shared scheduler and the renewable cancellation. */
  readonly jobs: Pick<PrivateChannelJobs, "track" | "read" | "signal" | "cancellation">;
  /** Forward authority addresses for the accepted key. */
  readonly ledger: Pick<PrivateRekeyLedger, "material" | "sources">;
  /** Recover a held edge's missing retirement cutoff before reading its history. */
  readonly hydrateRetirement: (key: ChannelKey, signal: AbortSignal) => Promise<void>;
  /** Settle live arrivals already received, before a gap is re-read. */
  readonly settleLive: () => Promise<void>;
  /** Settle in-flight rotation decisions, before forward authority is re-checked. */
  readonly settleRotation: () => Promise<void>;
  readonly checkpoints?: HistoryCheckpoints;
}

const coordinateOf = (key: ChannelKey): string => `${key.epoch}:${key.key}`;

/**
 * The relay read lanes of one private channel: the latest-current message read, cancelled-current continuations and
 * optional held history on one history producer, recovery of live-wrap gaps, and forward Rekey reconciliation. None of
 * them gates another: current messages progress while history and authority reads are still running.
 */
export class PrivateChannelSyncWorkers {
  private readonly messageGaps = new Map<string, ChannelKey>();
  private gapWorker?: Promise<void>;
  private currentJob?: Promise<void>;
  private currentJobKey?: ChannelKey;
  private currentController?: AbortController;
  private currentDraining?: Promise<void>;
  private currentAdmitted = false;
  private currentIncomplete = false;
  private authorityJob?: Promise<void>;
  private authorityRead?: { sources: ReadonlySet<string>; controller: AbortController };
  private readonly pendingForward = new Map<string, { key: ChannelKey; drained: Promise<void> }>();
  private historyWorker?: Promise<void>;
  private historyController?: AbortController;
  private historyActiveKey?: ChannelKey;
  private historyActiveForward = false;
  private historySnapshot?: ChannelKey;
  private historyRemaining: ChannelKey[] = [];
  private manualHistory = false;

  /** @param options What the workers read, schedule through and report to. */
  constructor(private readonly options: PrivateChannelSyncWorkersOptions) {}

  /** Cancel obsolete optional jobs immediately, then independently reconcile enabled lanes. */
  refreshSync(): void {
    this.currentController?.abort();
    this.historyController?.abort();
    this.historySnapshot = undefined;
    this.pendingForward.clear();
    this.messageGaps.clear();
    this.startMessageJobs();
  }

  private messageRead<T>(
    lane: "current" | "history",
    run: (signal: AbortSignal) => Promise<T>,
    parent: AbortSignal = this.options.jobs.signal,
    source?: string,
  ): Promise<T> {
    const read = (signal: AbortSignal) => this.options.jobs.read(run, signal);
    return this.options.sync ? this.options.sync.run(this.options.channelId, lane, parent, read, source) : read(parent);
  }

  /** Queue held epochs again after the owner explicitly invalidates scheduling receipts. */
  retryHistory(): void {
    this.manualHistory = true;
    this.historySnapshot = undefined;
    this.startHistoryWorker();
  }

  /** Whether the held/forward-session history worker is running. */
  get historyRunning(): boolean {
    return this.historyWorker !== undefined;
  }

  /** A recovered retirement cutoff replaced the key the history queue was built from; keep the queue. */
  rebased(prior: ChannelKey, next: ChannelKey): void {
    if (this.historySnapshot === prior) this.historySnapshot = next;
  }

  /** Abort an in-flight forward authority read whose Rekey addresses no longer match. */
  retainAuthorityRead(sources: ReadonlySet<string>): void {
    if (this.authorityRead && !sameRekeySources(this.authorityRead.sources, sources)) {
      this.authorityRead.controller.abort();
    }
  }

  /** Abort the in-flight forward authority read. */
  abortAuthorityRead(): void {
    this.authorityRead?.controller.abort();
  }

  /** Forward authority ended (conversion to history): drop queued continuations and gaps. */
  reset(): void {
    this.pendingForward.clear();
    this.messageGaps.clear();
    this.historyRemaining = [];
  }

  /** Drop queued work on dispose; running jobs end with the jobs' cancellation. */
  dispose(): void {
    this.messageGaps.clear();
    this.pendingForward.clear();
    this.historyRemaining = [];
  }

  /** Backfills the newly adopted epoch's message plane, so messages published between the
   *  rotation and the live subscription opening are not missed. */
  catchUpCurrent(controller?: AbortController, admitted?: () => void): Promise<StreamBatch> {
    const key = this.options.state.channelKey;
    return this.messageRead(
      "current",
      (signal) => {
        admitted?.();
        return syncChannelMessages(this.options.reads.context(signal), key);
      },
      controller?.signal,
      deriveChannelKeys(this.options.authority.value.material, key).current.pk,
    );
  }

  /** Start the latest-current read for the accepted key, queueing a cancelled predecessor's continuation. */
  startMessageJobs(): void {
    const { state, jobs } = this.options;
    if (state.disposed || state.historical || jobs.signal.aborted) return;
    if (this.options.sync?.get(this.options.channelId).current === false) {
      this.currentController?.abort();
      this.startHistoryWorker();
      return;
    }
    const prior = this.currentJobKey;
    const moved = prior !== undefined && coordinateOf(prior) !== coordinateOf(state.channelKey);
    // One cancelled predecessor may drain alongside the newly accepted tip.
    // Further rotations coalesce to the latest key rather than enqueueing producers.
    if (moved) {
      if (
        this.options.sync?.get(this.options.channelId).history !== false &&
        this.currentAdmitted && (this.currentJob || this.currentIncomplete)
      ) {
        const coordinate = coordinateOf(prior);
        if (!this.pendingForward.has(coordinate)) {
          if (this.pendingForward.size >= FORWARD_BACKLOG_LIMIT) {
            this.options.failed(
              new Error("Forward-session history backlog limit reached; message coverage incomplete"),
            );
          } else {
            this.pendingForward.set(coordinate, {
              key: { id: prior.id, name: prior.name, epoch: prior.epoch, key: prior.key },
              drained: this.currentJob ?? Promise.resolve(),
            });
          }
        }
        if (!this.historyActiveForward) this.historyController?.abort();
      }
    }
    if (this.currentJob && moved) {
      this.currentController?.abort();
      if (!this.currentDraining) {
        this.currentDraining = this.currentJob;
        this.currentJob = undefined;
        const draining = this.currentDraining;
        void draining.finally(() => {
          if (this.currentDraining === draining) this.currentDraining = undefined;
          if (!state.disposed) this.startMessageJobs();
        });
      }
    }
    if (!this.currentJob && !state.disposed) {
      const key = state.channelKey;
      const lifetime = jobs.cancellation;
      const controller = new AbortController();
      this.currentController = controller;
      this.currentJobKey = key;
      this.currentAdmitted = false;
      this.currentIncomplete = false;
      const job = this.catchUpCurrent(controller, () => {
        if (this.currentJobKey === key) this.currentAdmitted = true;
      })
        .then((batch) => {
          if (this.currentJobKey !== key || controller.signal.aborted) return;
          this.currentIncomplete = !batch.complete;
          if (!batch.cancelled && !batch.complete) {
            this.options.failed(new Error("Private current message coverage incomplete: not every relay completed"));
          }
        })
        .catch((cause) => {
          if (this.currentJobKey === key && !controller.signal.aborted) {
            this.currentIncomplete = true;
            if (!lifetime.signal.aborted) this.options.failed(cause);
          }
        })
        .finally(() => {
          if (this.currentJob !== job) return;
          this.currentJob = undefined;
          if (
            !state.disposed && !state.historical && !jobs.signal.aborted &&
            (controller.signal.aborted || lifetime !== jobs.cancellation ||
              coordinateOf(key) !== coordinateOf(state.channelKey))
          ) {
            this.startMessageJobs();
          }
        });
      this.currentJob = jobs.track(job);
    }
    this.startHistoryWorker();
  }

  /** A regular live-wrap gap is recoverable by the exact read capability; ephemeral gaps are not. */
  noteMessageGap(author: string): void {
    const { state, jobs } = this.options;
    if (!state.readable() || state.historical || jobs.signal.aborted) return;
    if (this.options.sync?.get(this.options.channelId).current === false) {
      this.options.sync.gap(this.options.channelId);
      return;
    }
    const current = state.channelKey;
    const keys = state.keys;
    const capability = keys.current.pk === author
      ? current
      : current.held?.find((entry) =>
        deriveChannelKeys(this.options.authority.value.material, { ...current, ...entry, held: [] }).current.pk ===
          author
      );
    if (!capability) return;
    if (!this.messageGaps.has(author) && this.messageGaps.size >= MESSAGE_GAP_LIMIT) return;
    this.messageGaps.set(author, { id: current.id, name: current.name, epoch: capability.epoch, key: capability.key });
    if (this.gapWorker) return;
    const lifetime = jobs.signal;
    const task = jobs.track((async () => {
      while (state.readable() && !state.historical && !lifetime.aborted) {
        const gap = this.messageGaps.entries().next().value;
        if (!gap) break;
        const [address, retry] = gap;
        await this.options.settleLive();
        this.messageGaps.delete(address);
        if (!state.readable() || state.historical || lifetime.aborted || !this.holdsChannelCapability(retry)) {
          continue;
        }
        try {
          const plane = this.options.reads.plane(address);
          const lane = coordinateOf(retry) === coordinateOf(state.channelKey) ? "current" : "history";
          if (lane === "history" && this.options.sync?.get(this.options.channelId).history === false) continue;
          const batch = await this.messageRead(
            lane,
            (signal) => syncChannelMessages(this.options.reads.context(signal), retry, plane?.retiredAt),
            lifetime,
            address,
          );
          if (!batch.cancelled && !batch.complete) {
            this.options.failed(new Error("Private live gap remains incomplete"));
          }
        } catch (error) {
          if (!lifetime.aborted) this.options.failed(error);
        }
      }
    })());
    this.gapWorker = task;
    void task.finally(() => {
      if (this.gapWorker === task) this.gapWorker = undefined;
      const next = this.messageGaps.keys().next().value;
      if (next) this.noteMessageGap(next);
    }).catch(() => {});
  }

  /** Reconcile forward authority until the accepted key and its Rekey addresses stop moving. */
  reconcileForward(relays?: string[]): Promise<void> {
    const { state, jobs, ledger, reads } = this.options;
    if (state.historical || state.disposed) return Promise.resolve();
    if (this.authorityJob) return this.authorityJob;
    this.authorityJob = (async () => {
      while (!state.disposed && !state.historical && !jobs.signal.aborted) {
        const key = state.channelKey;
        const material = ledger.material();
        const sources = ledger.sources(key, material);
        const controller = new AbortController();
        this.authorityRead = { sources, controller };
        try {
          await jobs.read(
            (signal) => syncChannelRekeys(reads.context(signal, relays ?? reads.transport(), material), key),
            controller.signal,
          );
        } catch (cause) {
          if (!controller.signal.aborted) throw cause;
        } finally {
          this.authorityRead = undefined;
        }
        await this.options.settleRotation();
        if (
          state.historical || state.disposed ||
          (key === state.channelKey && sameRekeySources(sources, ledger.sources(key)))
        ) return;
      }
    })().finally(() => this.authorityJob = undefined);
    return this.authorityJob;
  }

  private holdsChannelCapability(key: ChannelKey): boolean {
    const channelKey = this.options.state.channelKey;
    return key.id === channelKey.id &&
      ((key.epoch === channelKey.epoch && key.key === channelKey.key) ||
        !!channelKey.held?.some((held) => held.epoch === key.epoch && held.key === key.key));
  }

  /** A single producer owns both optional backward reads and admitted-current continuations. */
  private startHistoryWorker(): void {
    const { state, jobs } = this.options;
    if (state.disposed || state.historical) return;
    if (this.options.sync?.get(this.options.channelId).history === false) {
      this.historyController?.abort();
      this.historyRemaining = [];
      this.pendingForward.clear();
      return;
    }
    if (this.historySnapshot !== state.channelKey) {
      this.historySnapshot = state.channelKey;
      this.historyRemaining = this.options.historySync === "off" && !this.manualHistory
        ? []
        : [...(state.channelKey.held ?? [])]
          .sort((a, b) => b.epoch - a.epoch)
          .map((held) => ({ id: this.options.channelId, name: state.channelKey.name, ...held }));
    }
    for (const [coordinate, pending] of this.pendingForward) {
      if (!this.holdsChannelCapability(pending.key)) this.pendingForward.delete(coordinate);
    }
    if (this.historyActiveKey && !this.holdsChannelCapability(this.historyActiveKey)) this.historyController?.abort();
    if (this.historyWorker || (!this.pendingForward.size && !this.historyRemaining.length)) return;
    const lifetime = jobs.signal;
    this.options.activity.begin("worker");
    const worker = jobs.track((async () => {
      while (!state.disposed && !lifetime.aborted) {
        const forward = this.pendingForward.values().next().value;
        const key = forward?.key ?? this.historyRemaining[0];
        if (!key) return;
        const coordinate = coordinateOf(key);
        const controller = new AbortController();
        this.historyController = controller;
        this.historyActiveKey = key;
        this.historyActiveForward = !!forward;
        let cancelled = false;
        try {
          // Cancelled current admissions drain before their continuation opens;
          // the latest-current lane never waits for this barrier.
          if (forward) await forward.drained;
          if (state.disposed || lifetime.aborted || controller.signal.aborted) continue;
          if (!this.holdsChannelCapability(key)) {
            controller.abort();
            this.pendingForward.delete(coordinate);
            this.historyRemaining = this.historyRemaining.filter((entry) => coordinateOf(entry) !== coordinate);
            continue;
          }
          if (!forward) {
            await this.options.hydrateRetirement(key, AbortSignal.any([lifetime, controller.signal])).catch(
              (cause) => {
                if (!lifetime.aborted && !controller.signal.aborted) this.options.failed(cause);
              },
            );
          }
          if (lifetime.aborted || controller.signal.aborted) continue;
          const retiredAt = state.channelKey.held?.find((held) =>
            held.epoch === key.epoch && held.key === key.key && held.retired_at !== undefined
          )?.retired_at;
          const read = (signal: AbortSignal) =>
            this.messageRead(
              "history",
              (jobSignal) => syncChannelMessages(this.options.reads.context(jobSignal), key, retiredAt),
              signal,
              deriveChannelKeys(this.options.authority.value.material, key).current.pk,
            );
          const keys = deriveChannelKeys(this.options.reads.context(lifetime).material, key);
          const info = { ...keys.planes.get(keys.current.pk)!, retiredAt };
          const batch = !forward && this.options.checkpoints
            ? await this.options.checkpoints.run(
              `data:${historyReadScope(keys.current.pk, info)}`,
              AbortSignal.any([lifetime, controller.signal]),
              read,
            )
            : await read(controller.signal);
          if (!batch) continue;
          cancelled = batch.cancelled;
          if (!batch.cancelled && !batch.complete) {
            this.options.failed(new Error("Private message history coverage incomplete: not every relay completed"));
          }
        } catch (cause) {
          if (!lifetime.aborted && !controller.signal.aborted) this.options.failed(cause);
        } finally {
          if (!lifetime.aborted && !controller.signal.aborted && !cancelled) {
            this.pendingForward.delete(coordinate);
            this.historyRemaining = this.historyRemaining.filter((entry) => coordinateOf(entry) !== coordinate);
          }
          this.historyController = undefined;
          this.historyActiveKey = undefined;
          this.historyActiveForward = false;
        }
      }
    })()).finally(() => {
      if (this.historyWorker !== worker) return;
      this.historyWorker = undefined;
      this.options.activity.end("worker");
      if (!state.historical && !jobs.signal.aborted) this.startHistoryWorker();
    });
    this.historyWorker = worker;
    void worker.catch((cause) => this.options.failed(cause));
  }
}
