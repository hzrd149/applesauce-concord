import type { NostrEvent } from "applesauce-core/helpers/event";
import { addSeenRelay } from "applesauce-core/helpers/relays";
import type { ConcordKeys, PlaneInfo } from "../../helpers/keys.ts";
import type { EnvelopeSource } from "../storage/envelopes/database.ts";
import type { ConcordEnvelopeStore } from "../storage/envelopes/store.ts";
import { controlPairScope } from "./historical.ts";
import { proofWireSize } from "./wire-bounds.ts";

/** A staged winner must not wait on writes to the currently displayed (losing) Control plane. */
export const CORRECTION_CONTROL_PARTITION: string = "control-correction";

/** Proofs read staged exact-source Control as well as ordinary Control ingress. */
export function historyProofPartitions(info: PlaneInfo): readonly string[] {
  const plane = historyProofPartition(info);
  return plane === "control" ? [plane, CORRECTION_CONTROL_PARTITION] : plane ? [plane] : [];
}

/** A root-derived read key authenticates a route, not a split Control pair. */
export function readEnvelopeSource(
  type: PlaneInfo["type"],
  rootEpoch: number,
  address: string,
  readEpoch?: number,
  beforeMs?: number,
): EnvelopeSource {
  return { rootId: `read:${type}:${address}`, rootEpoch, readAddress: address, readEpoch, beforeMs };
}

/** Exact root/Control coordinates shared by persisted correction evidence and replay. */
export function historyEnvelopeSource(
  keys: Pick<ConcordKeys, "material" | "control">,
  address: string,
  info: PlaneInfo,
): EnvelopeSource {
  if (info.type === "rekey") return readEnvelopeSource(info.type, keys.material.root_epoch, address, info.epoch);
  const rootId = controlPairScope(keys.material);
  return {
    rootId,
    rootEpoch: keys.material.root_epoch,
    controlAddress: keys.control.pk,
    branch: rootId,
    readAddress: address,
    readEpoch: info.epoch,
  };
}

/** Small authority partitions only; history never asks the store to hydrate a whole partition. */
export function historyProofPartition(info: PlaneInfo): "control" | "rekey" | "dissolved" | undefined {
  return info.type === "control" || info.type === "rekey" || info.type === "dissolved" ? info.type : undefined;
}

/** Read bounded exact-source signed bytes, or fail closed on an incomplete, stale, or oversized traversal. */
export async function readHistoryEvidence(
  store: Pick<ConcordEnvelopeStore, "envelopes">,
  keys: ConcordKeys,
  address: string,
  info: PlaneInfo,
  limits: { rows: number; bytes: number },
  signal: AbortSignal,
): Promise<readonly NostrEvent[] | undefined> {
  const partitions = historyProofPartitions(info);
  if (!partitions.length) return;
  const source = historyEnvelopeSource(keys, address, info);
  const wraps = new Map<string, NostrEvent>();
  let bytes = 0;
  let scanned = 0;
  for (const partition of partitions) {
    let cursor: string | undefined;
    for (let pages = 0; pages < 64; pages++) {
      signal.throwIfAborted();
      const result = await store.envelopes(
        { wrapAddress: address },
        { partition, planeType: info.type, source: partition === "dissolved" ? undefined : source },
        { limit: 24, cursor },
        { signal, priority: "history" },
      );
      signal.throwIfAborted();
      for (const { wrap, relays } of result.rows) {
        bytes += proofWireSize(wrap) ?? Infinity;
        if (++scanned > limits.rows || bytes > limits.bytes || wrap.pubkey !== address) return;
        const canonical = wraps.get(wrap.id) ?? wrap;
        for (const { url } of relays) addSeenRelay(canonical, url);
        wraps.set(wrap.id, canonical);
      }
      cursor = result.cursor;
      if (!cursor) break;
    }
    if (cursor) return;
  }
  return [...wraps.values()];
}
