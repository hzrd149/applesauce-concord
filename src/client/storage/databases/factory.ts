// Per-plane rumor database seam: Concord owns the reactive stores, the app owns the databases.

import type { AsyncRumorStore, IAsyncEventDatabase, RumorStore } from "applesauce-core";
import type { Rumor } from "applesauce-core/helpers/event";

/** A per-plane rumor store — either the in-memory {@link RumorStore} or an
 *  {@link AsyncRumorStore} backed by an async event database. */
export type ConcordRumorStore = RumorStore | AsyncRumorStore;

/** Supplies an isolated database partition for decrypted rumors, or `undefined` for an in-memory store.
 * Concord constructs and disposes the reactive stores; the app owns database connections.
 * Return an adapter synchronously: initialize connections beforehand or await readiness inside adapter methods.
 * Capture the account namespace in the factory and isolate every read, write and removal by community and plane.
 * Keys are `control`, `guestbook@<epoch>`, `channels` (shared public chat), `channel:<id>` (private chat),
 * `dissolved` and `rekey`. Reopening a community must reconnect to the same durable partitions.
 * A plain function satisfies this type; add {@link ConcordDatabaseFactory.drop} to let Concord delete dead history.
 */
export interface ConcordDatabaseFactory {
  /** Returns the partition for one community plane, or `undefined` to keep that plane in memory. */
  (communityId: string, planeKey: string): IAsyncEventDatabase<Rumor> | undefined;
  /** Optionally deletes persisted partitions Concord no longer needs, after it has disposed their stores.
   * Called without `planeKey` to delete every partition of a community the account left or was removed from, and
   * with a `guestbook@<epoch>` key for an epoch whose root is no longer held. A later call for the same partition must
   * open an empty one. A rejection is reported as a `storage-cleanup` diagnostic.
   */
  drop?(communityId: string, planeKey?: string): Promise<void>;
}
