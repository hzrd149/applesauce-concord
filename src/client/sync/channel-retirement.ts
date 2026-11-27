import { type Observable, Subject } from "rxjs";
import type { PlaneInfo } from "../../helpers/keys.ts";
import type { JoinMaterial } from "../../types.ts";
import type { CommunityLifecycle } from "../runtime/community-lifecycle.ts";
import type { CommunityRuntime } from "../runtime/community-runtime.ts";
import { EnvelopeConflictError } from "../storage/envelopes/database.ts";
import type { ConcordEnvelopePartition } from "../storage/envelopes/store.ts";
import type { HistorySync } from "./history-sync.ts";
import { sameMaterialCoordinate } from "./root-coordinate.ts";
import { CHANNELS_PARTITION } from "../storage/envelopes/partitions.ts";

/**
 * Retire public wraps using only accepted exact-source cutoffs (CORD-06 §3).
 * No historical network reads or current channel definitions are required.
 */
export async function retirePublicChannelWraps(
  partition: ConcordEnvelopePartition,
  minMs: number,
  cutoffs: (channelId: string) => ReadonlyMap<string, PlaneInfo>,
  stillCurrent: () => boolean,
  signal: AbortSignal,
): Promise<void> {
  const current = () => !signal.aborted && stillCurrent();
  const resolved = new Map<string, ReadonlyMap<string, PlaneInfo>>();
  const forChannel = (id: string) => {
    let planes = resolved.get(id);
    if (!planes) {
      planes = cutoffs(id);
      if (resolved.size >= 32) resolved.delete(resolved.keys().next().value!);
      resolved.set(id, planes);
    }
    return planes;
  };
  let cursor: string | undefined;
  let conflicts = 0;
  while (current()) {
    const page = await partition.envelopes(
      { minMs },
      { limit: 24, maxBytes: 1024 * 1024, cursor, consistency: "reconcile" },
      { planeType: "channel" },
      { priority: "history", signal },
    );
    if (!current()) return;
    const remove: string[] = [];
    for (const row of page.rows) {
      if (!row.plane.channelId || !row.sources.length) continue;
      const planes = forChannel(row.plane.channelId);
      if (
        row.sources.every((source) => {
          const plane = source.readAddress && planes.get(source.readAddress);
          return !!plane && plane.epoch === source.readEpoch && plane.retiredAt !== undefined &&
            row.rumor.created_at > plane.retiredAt;
        })
      ) remove.push(row.wrapId);
    }
    try {
      if (remove.length) {
        // All eligible alternate sources must remain attached even across a
        // raced relay observation. Re-read a changed relation before removing.
        await partition.transition({ remove, expectedPartitionRevision: page.revision }, {
          priority: "history",
          signal,
          stillCurrent: current,
        });
      }
      conflicts = 0;
    } catch (cause) {
      if (!current()) return;
      if (!(cause instanceof EnvelopeConflictError) || ++conflicts > 3) throw cause;
      continue;
    }
    cursor = page.cursor;
    if (!cursor) return;
  }
}

/** An accepted exact-source cutoff that is new or tighter than the last one installed for its channel. */
export interface ChannelSourceRetirement {
  /** The channel whose wrap source was cut off. */
  readonly channelId: string;
  /** The retired wrap address (the plane pubkey). */
  readonly source: string;
  /** Unix seconds; rumors from this source signed after it are no longer admissible (CORD-06 §3). */
  readonly cutoff: number;
}

/**
 * Tracks accepted per-channel source cutoffs and announces each new or tightened one on {@link retired$}
 * synchronously inside {@link install}, so consumers fence work planned from now-invalid inputs before the
 * cutoff-filtered re-reads that follow can emit.
 */
export class ChannelSourceRetirements {
  readonly #retired$ = new Subject<ChannelSourceRetirement>();
  #cutoffs = new Map<string, ChannelSourceRetirement>();
  #revision?: string;
  #disposed = false;

  /** New or tightened source cutoffs, emitted synchronously while {@link install} runs. */
  readonly retired$: Observable<ChannelSourceRetirement> = this.#retired$.asObservable();

  /**
   * Install the current accepted cutoffs for `channelIds`. `revision` identifies the cutoff input so an unchanged
   * install skips re-deriving them; only cutoffs that are new or tighter than the previous install are emitted.
   */
  install(
    revision: string,
    channelIds: readonly string[],
    cutoffs: (channelId: string) => ReadonlyMap<string, PlaneInfo>,
  ): void {
    const input = JSON.stringify([revision, channelIds]);
    if (this.#revision === input || this.#disposed) return;
    this.#revision = input;
    const next = new Map<string, ChannelSourceRetirement>();
    for (const channelId of channelIds) {
      for (const [source, plane] of cutoffs(channelId)) {
        const cutoff = plane.retiredAt;
        if (plane.type !== "channel" || cutoff === undefined || !Number.isSafeInteger(cutoff) || cutoff < 0) continue;
        const key = JSON.stringify([channelId, source]);
        if (cutoff < (next.get(key)?.cutoff ?? Infinity)) next.set(key, { channelId, source, cutoff });
      }
    }
    const retired = [...next].filter(([key, { cutoff }]) => cutoff < (this.#cutoffs.get(key)?.cutoff ?? Infinity))
      .map(([, retirement]) => retirement);
    this.#cutoffs = next;
    for (const retirement of retired) this.#retired$.next(retirement);
  }

  /** Complete {@link retired$} and forget installed cutoffs. */
  dispose(): void {
    this.#disposed = true;
    this.#cutoffs.clear();
    this.#retired$.complete();
  }
}

/** What {@link ChannelCutoffs} reads and drives. */
export interface ChannelCutoffsOptions {
  /** Announces new or tightened cutoffs; owned (and disposed) by the cutoffs from here on. */
  retirements: ChannelSourceRetirements;
  /** Registers the retirements' teardown. */
  lifecycle: Pick<CommunityLifecycle, "own">;
  /** The accepted Control state (for channel ids), committed material, and whether the community is still active. */
  runtime: Pick<CommunityRuntime, "current" | "material" | "lifecycle">;
  /** The accepted exact-source cutoffs and the retired public roots they come from. */
  history: Pick<HistorySync, "channelCutoffRevision" | "channelCutoffs" | "retiredPublicRoots">;
  /** Opens the public channel partition the retirement sweep reads. */
  partition(name: typeof CHANNELS_PARTITION): Promise<ConcordEnvelopePartition>;
  /** Holds each sweep while it runs, so the community's drain waits for it. */
  pending: Pick<Set<Promise<unknown>>, "add" | "delete">;
  /** Reports a sweep that failed while still current. */
  report(error: unknown): void;
}

/**
 * Installs accepted per-channel source cutoffs (CORD-06 §3): announces new or tightened ones through
 * {@link ChannelSourceRetirements}, refreshes the cutoff-filtered channel inputs, and sweeps locally retained public
 * wraps a changed cutoff revision no longer admits. One sweep runs at a time; a newer revision aborts the running read
 * and is swept once it settles.
 */
export class ChannelCutoffs {
  readonly #options: ChannelCutoffsOptions;
  readonly #installed = new Subject<void>();
  /** Emits on every {@link install}, after retirements are announced, so consumers re-read the cutoff-filtered channel
   *  inputs. Completes with the retirements' teardown. */
  readonly installed$: Observable<void> = this.#installed.asObservable();
  #revision?: string;
  #read?: AbortController;
  #work?: Promise<undefined>;
  #requested = false;

  /** @param options The accepted cutoff inputs and the sweep's storage and drain ports. */
  constructor(options: ChannelCutoffsOptions) {
    this.#options = options;
    options.lifecycle.own("source-retirements", {
      dispose: () => {
        options.retirements.dispose();
        this.#installed.complete();
      },
    });
  }

  /** Install the current accepted cutoffs, then sweep if their revision changed. */
  install(): void {
    const { runtime, history, retirements } = this.#options;
    const lifecycle = runtime.lifecycle;
    if (lifecycle.active) {
      // Fence work planned from a newly retired source before the refresh below re-reads cutoff-filtered inputs.
      retirements.install(
        history.channelCutoffRevision(),
        runtime.current().channels.map(({ channel_id }) => channel_id),
        (id) => history.channelCutoffs(id),
      );
    }
    this.#installed.next();
    if (!lifecycle.active) return;
    const revision = history.channelCutoffRevision();
    if (this.#revision === revision) return;
    this.#revision = revision;
    this.#requested = true;
    this.#read?.abort();
    if (this.#work) return;
    const work = Promise.resolve().then(() => this.#sweep());
    this.#work = work;
    this.#options.pending.add(work);
    const settled = () => {
      this.#options.pending.delete(work);
      this.#work = undefined;
      if (this.#requested && lifecycle.active) {
        this.#revision = undefined;
        this.install();
      }
    };
    void work.then(settled, settled);
  }

  async #sweep(): Promise<undefined> {
    const { runtime, history } = this.#options;
    const lifecycle = runtime.lifecycle;
    while (this.#requested && lifecycle.active) {
      this.#requested = false;
      const material: JoinMaterial = runtime.material.value;
      const revision = this.#revision;
      const minMs = Math.min(...history.retiredPublicRoots(material).map((root) => (root.retired_at! + 1) * 1000));
      if (!Number.isSafeInteger(minMs)) continue;
      const controller = this.#read = new AbortController();
      const signal = AbortSignal.any([controller.signal, lifecycle.signal]);
      const current = () => {
        const now = runtime.material.value;
        return lifecycle.active && this.#revision === revision && sameMaterialCoordinate(now, material) &&
          (now.held_roots === material.held_roots || history.channelCutoffRevision(now) === revision);
      };
      try {
        const partition = await this.#options.partition(CHANNELS_PARTITION);
        if (!current()) continue;
        await retirePublicChannelWraps(partition, minMs, (id) => history.channelCutoffs(id, material), current, signal);
      } catch (error) {
        if (current() && !signal.aborted) this.#options.report(error);
      } finally {
        this.#read = undefined;
      }
    }
    return undefined;
  }
}
