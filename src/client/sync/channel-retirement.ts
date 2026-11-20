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
