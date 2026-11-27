import {
  type ConcordEnvelopeDatabase,
  EnvelopeConflictError,
  type EnvelopeProjection,
  type EnvelopeScope,
  type PartitionLease,
  type RetentionTransition,
  StaleEnvelopeCursorError,
  StalePartitionLeaseError,
  type StoredEnvelope,
} from "../storage/envelopes/database.ts";
import type { EnvelopeWorkOptions } from "../storage/envelopes/reader.ts";
import type { ConcordEnvelopeStore } from "../storage/envelopes/store.ts";
import type { ChannelVisibilityPolicy } from "./channel-visibility.ts";

/** Rows per bounded storage page. */
export const PAGE = 24;
/** Most coalesced channel refreshes, deadlines and readiness entries kept at once. */
export const MAX_JOBS = 256;
/** Most pages one window evaluates, and most relation pages per rumor. */
export const MAX_WINDOW_PAGES = 16;
/** Byte ceiling of one window and of each page it reads. */
export const MAX_WINDOW_BYTES: number = 8 * 1024 * 1024;

/** The row reads, change feed and retention transitions one Channel access unit performs. */
export type ChannelAccessDatabase = Pick<
  ConcordEnvelopeDatabase,
  "changes$" | "envelopes" | "rumors" | "takeBack" | "transition"
>;

/** The envelope store's scheduled reads, change feed and transitions Channel access is given. */
export type ChannelAccessStore = Pick<
  ConcordEnvelopeStore,
  "changes$" | "envelopes" | "page" | "takeBack" | "transition"
>;

/**
 * Bind one unit's reads to a scheduler lane. Every read and transition goes through the store's bounded scheduler, so
 * transitions serialize with the partition's other writes and keep their `stillCurrent` fence at run time; with
 * `afterWrites`, reads also start only after earlier-submitted writes to their partition settle.
 */
export function channelAccessPort(store: ChannelAccessStore, options: EnvelopeWorkOptions): ChannelAccessDatabase {
  return {
    get changes$() {
      return store.changes$;
    },
    envelopes: (query, scope, page) => store.envelopes(query, scope, page, options),
    rumors: (filters, scope, page) => store.page(filters, scope, page, options),
    takeBack: (scope, page, query) => store.takeBack(scope, page, options, query),
    transition: (change, lease, stillCurrent) => store.transition(change, lease, { ...options, stillCurrent }),
  };
}

/** One source admission in a row's projection. */
export type SourceAdmission = NonNullable<EnvelopeProjection["sourceAdmissions"]>[number];
/** One conditional projection update in a retention transition. */
export type Mark = NonNullable<RetentionTransition["mark"]>[number];

/** The storage scope of one channel inside a partition generation. */
export function scope(lease: PartitionLease, channelId: string): EnvelopeScope {
  return { partition: lease.partition, generation: lease.generation, channelId };
}

/** The key one channel's refreshes, deadlines and view changes coalesce under. */
export function identity(lease: PartitionLease, channelId: string): string {
  return JSON.stringify([lease.partition, lease.generation, channelId]);
}

/** The parts of a policy whose change invalidates work and cursors judged under it. */
export function policyToken(policy: ChannelVisibilityPolicy): string {
  return JSON.stringify([policy.revision, policy.settled, policy.departureComplete]);
}

/** Whether `policy` is still exactly `current`. */
export function samePolicy(current: ChannelVisibilityPolicy | undefined, policy: ChannelVisibilityPolicy): boolean {
  return current?.revision === policy.revision && current.settled === policy.settled &&
    current.departureComplete === policy.departureComplete;
}

/** A projection update conditioned on the row's current judgment and source revisions. */
export function mark(row: StoredEnvelope, projection: EnvelopeProjection): Mark {
  return {
    wrapId: row.wrapId,
    projection,
    expectedRevision: row.projection.judgmentRevision,
    expectedSourceRevision: row.sourceRevision,
  };
}

/** A lost optimistic race or a superseded cursor or lease: expected, retried, never reported. */
export function conflict(error: unknown): boolean {
  return error instanceof EnvelopeConflictError || error instanceof StaleEnvelopeCursorError ||
    error instanceof StalePartitionLeaseError;
}
