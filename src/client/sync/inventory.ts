import type { NostrEvent } from "applesauce-core/helpers/event";
import type { Filter } from "applesauce-core/helpers/filter";
import type { PlaneInfo } from "../../helpers/keys.ts";
import { type EnvelopeScope, type EnvelopeSyncPair, StaleEnvelopeCursorError } from "../storage/envelopes/database.ts";
import { channelPartition, CHANNELS_PARTITION, guestbookPartition } from "../storage/envelopes/partitions.ts";
import type { ConcordEnvelopePartition, ConcordEnvelopeStore } from "../storage/envelopes/store.ts";
import { CORRECTION_CONTROL_PARTITION } from "./history-evidence.ts";

/** Durable inputs to reconciliation. Reads are scoped by the exact requested plane, never by relay. */
export interface SyncInventory {
  /** Read outer ID/time pairs; only committed retained wrappers belong in this inventory. */
  pairs(filter: Filter, planes: ReadonlyMap<string, PlaneInfo>, signal: AbortSignal): Promise<EnvelopeSyncPair[]>;
  /** Replay non-Chat evidence before advertising its coordinates to a relay. */
  replay(author: string, info: PlaneInfo, signal: AbortSignal): AsyncIterable<NostrEvent>;
}

type Reader = Pick<ConcordEnvelopeStore, "inventory" | "envelopes">;

/** Wrap existing scoped reads; no persistent inventory cache or new ownership of the database. */
export function envelopeSyncInventory(
  reader: () => Reader,
  partition?: string,
): SyncInventory {
  const scopes = (info: PlaneInfo): EnvelopeScope[] => {
    const names = partition
      ? [partition]
      : info.type === "channel"
      ? [info.privateChannel ? channelPartition(info.channelId!) : CHANNELS_PARTITION]
      : info.type === "control"
      ? ["control", CORRECTION_CONTROL_PARTITION]
      : info.type === "guestbook"
      ? [guestbookPartition(info.epoch!)]
      : info.type === "channel-access" || info.type === "channel-bootstrap"
      ? ["access"]
      : [info.type];
    return names.map((partition) => ({
      partition,
      planeType: info.type,
      channelId: info.channelId,
    }));
  };
  return {
    async pairs(filter, planes, signal) {
      // Apply a filter limit after merging the scoped union, not once per partition.
      const query = { ...filter, limit: undefined };
      const pairs = new Map<string, EnvelopeSyncPair>();
      for (const [author, info] of planes) {
        if (filter.authors && !filter.authors.includes(author)) continue;
        for (const scope of scopes(info)) {
          let complete = false;
          for (let attempt = 0; attempt < 3 && !complete; attempt++) {
            const local: EnvelopeSyncPair[] = [];
            let cursor: string | undefined;
            try {
              do {
                signal.throwIfAborted();
                const page = await reader().inventory(
                  { ...query, authors: [author] },
                  scope,
                  { limit: 256, cursor },
                  { signal },
                );
                local.push(...page.rows);
                cursor = page.cursor;
              } while (cursor);
              signal.throwIfAborted();
              for (const pair of local) pairs.set(pair.id, pair);
              complete = true;
            } catch (error) {
              if (!(error instanceof StaleEnvelopeCursorError)) throw error;
              // A busy partition can safely reconcile with less inventory; never use a torn scan.
            }
          }
        }
      }
      return [...pairs.values()].sort((a, b) => b.created_at - a.created_at || a.id.localeCompare(b.id))
        .slice(0, filter.limit);
    },
    async *replay(author, info, signal) {
      for (const scope of scopes(info)) {
        let cursor: string | undefined;
        do {
          signal.throwIfAborted();
          const page = await reader().envelopes(
            { wrapAddress: author },
            scope,
            { limit: 64, cursor, consistency: "reconcile" },
            { signal, priority: "authority" },
          );
          for (const row of page.rows) {
            signal.throwIfAborted();
            yield row.wrap;
          }
          cursor = page.cursor;
        } while (cursor);
      }
    },
  };
}

/** Keep a standalone private channel's inventory fenced to its existing partition lease. */
export function privateSyncInventory(partition: ConcordEnvelopePartition): SyncInventory {
  return envelopeSyncInventory(() => ({
    inventory: (filter, scope, page, options) => partition.inventory(filter, page, scope, options),
    envelopes: (query, scope, page, options) => partition.envelopes(query, page, scope, options),
  }), partition.lease.partition);
}
