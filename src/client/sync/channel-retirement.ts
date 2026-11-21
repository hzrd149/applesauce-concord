import { type Observable, Subject } from "rxjs";
import type { PlaneInfo } from "../../helpers/keys.ts";
import { EnvelopeConflictError } from "../storage/envelopes/database.ts";
import type { ConcordEnvelopePartition } from "../storage/envelopes/store.ts";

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
