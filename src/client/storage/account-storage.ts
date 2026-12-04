// The client's account-scoped storage lifecycle: the one cleanup owner per signed-in account, the rollback journal it
// shares with the Community List document, and the retired engines whose writers must settle before their community's
// data is erased. Internal: not exported from any barrel.

import {
  type AccountCleanupCoordinator,
  type CleanupDecision,
  type CleanupIntent,
  CleanupPendingError,
  type CleanupRequest,
  type ConcordCleanupStatus,
  createAccountCleanup,
} from "./cleanup-coordinator.ts";
import { BehaviorSubject, type Observable } from "rxjs";
import { CleanupRollbackJournal } from "./cleanup-rollback.ts";
import type { ConcordEnvelopeDatabaseFactory } from "./envelopes/database.ts";
import type { NormalizedConcordStorage } from "./key-value/storage.ts";
import type { ConcordMediaStoreFactory } from "./media/store.ts";

/** How long a retired engine's storage writers may take to settle before its retirement is retained for a retry. */
const RETIRED_DRAIN_MS = 10_000;

/** A retired engine whose account-store writers must settle before its community's data can be erased. */
export interface RetiredStorageOwner {
  /** The community the engine stored data for. */
  readonly communityId: string;
  /** Stop the engine. */
  dispose(): void;
  /** Wait until `deadlineMs` for the engine's outstanding storage operations. */
  drain(deadlineMs: number): Promise<{ status: "settled" } | { status: "incomplete"; operationIds: readonly string[] }>;
}

/** What {@link AccountStorageLifecycle} needs from the client. */
export interface AccountStorageLifecycleOptions {
  /** The account-scoped key-value storage holding the cleanup journal and rollback records. */
  storage: NormalizedConcordStorage;
  /** The account's envelope databases. */
  envelopeDatabaseFactory: ConcordEnvelopeDatabaseFactory;
  /** The account's media caches. */
  mediaFactory: ConcordMediaStoreFactory;
  /** Read the durable membership mirror and decide a prepared removal found by recovery. */
  resolvePrepared(intent: CleanupIntent, rollback: CleanupRollbackJournal): Promise<CleanupDecision>;
  /** Diagnostics only. */
  report(error: unknown, intent?: CleanupIntent): void;
  /** Notification only: a cleanup settled. */
  onSettled(intent: CleanupIntent): void;
}

/**
 * Owns the account's storage cleanup across client lifecycles: built once by the first start, it outlives stop/start so
 * an ongoing deletion only holds back its own community's reopening.
 */
export class AccountStorageLifecycle {
  private readonly status = new BehaviorSubject<ConcordCleanupStatus>({ journalReady: false, operations: [] });
  /** Account-owned current deletion state, available before any community exists. */
  readonly status$: Observable<ConcordCleanupStatus> = this.status.asObservable();
  private owner?: AccountCleanupCoordinator;
  private journal?: CleanupRollbackJournal;
  /** Retired engines per community: a pending drain, or `undefined` once a drain failed and must be retried. */
  private readonly predecessors = new Map<string, Map<RetiredStorageOwner, Promise<void> | undefined>>();

  /** Wires the storage surfaces; nothing is read until {@link open}. */
  constructor(private readonly options: AccountStorageLifecycleOptions) {}

  /** The account's cleanup owner, once {@link open} built it. */
  get coordinator(): AccountCleanupCoordinator | undefined {
    return this.owner;
  }

  /** The removal rollback records shared with the cleanup owner. Throws before {@link open}. */
  get rollback(): CleanupRollbackJournal {
    if (!this.journal) throw new Error("account storage is not open");
    return this.journal;
  }

  /**
   * Build the account's cleanup owner on the first call; later calls return the same owner.
   *
   * @param account The signed-in account.
   * @returns The account's cleanup owner.
   */
  open(account: string): AccountCleanupCoordinator {
    if (this.owner) return this.owner;
    const rollback = this.journal = new CleanupRollbackJournal(this.options.storage, account);
    const owner = this.owner = createAccountCleanup({
      account,
      storage: this.options.storage,
      rollback,
      envelopeDatabaseFactory: this.options.envelopeDatabaseFactory,
      mediaFactory: this.options.mediaFactory,
      afterErase: async (intent) => {
        if (intent.channelId !== undefined) return;
        const predecessors = this.predecessors.get(intent.communityId);
        if (predecessors) {
          await Promise.all([...predecessors].map(([source, pending]) => pending ?? this.drainRetired(source)));
        }
        this.predecessors.delete(intent.communityId);
      },
      resolvePrepared: (intent, journal) => this.options.resolvePrepared(intent, journal),
    });
    // The owner outlives client stop/start, so these subscriptions live as long as this lifecycle.
    // A throwing handler must neither escape into the stream (an uncaught error) nor affect cleanup.
    const report = (error: unknown, intent?: CleanupIntent) => {
      try {
        this.options.report(error, intent);
      } catch {
        // Diagnostics must not affect persistence or release a fence.
      }
    };
    owner.errors$.subscribe(({ error, intent }) => report(error, intent));
    owner.status$.subscribe((status) => this.status.next(status));
    owner.settled$.subscribe((intent) => {
      try {
        this.options.onSettled(intent);
      } catch (error) {
        report(error, intent);
      }
    });
    return owner;
  }

  /** Whether a failed or pending cleanup keeps `communityId` closed. */
  blocked(communityId: string): boolean {
    return this.owner?.blocked(communityId) ?? false;
  }

  /** Retry every queued deletion. */
  async recover(): Promise<void> {
    await this.owner?.recover();
  }

  /** A deletion must settle before its community can acquire replacement partitions. */
  async waitForCleanup(communityId: string): Promise<void> {
    await this.owner?.waitForCleanup(communityId);
  }

  /**
   * Persist a removal intent and run `commit` once it is durable. Throws before {@link open}.
   *
   * @param request The removal to journal.
   * @param commit Commits the membership change and returns the decision.
   * @returns The removal's final decision.
   */
  remove(
    request: CleanupRequest,
    commit: (intent: CleanupIntent) => Promise<CleanupDecision>,
  ): Promise<CleanupDecision> {
    if (!this.owner) throw new Error("account storage is not open");
    return this.owner.remove(request, commit);
  }

  /**
   * Stop an engine and remember it until its storage writers settle, across stop/restore and replacement, so a later
   * erase cannot outpace them.
   *
   * @param source The engine being retired.
   */
  retire(source: RetiredStorageOwner): void {
    const cid = source.communityId;
    let predecessors = this.predecessors.get(cid);
    if (!predecessors) this.predecessors.set(cid, predecessors = new Map());
    source.dispose();
    const pending = Promise.resolve().then(() => this.drainRetired(source));
    predecessors.set(source, pending);
    void pending.then(() => {
      predecessors.delete(source);
      if (!predecessors.size && this.predecessors.get(cid) === predecessors) this.predecessors.delete(cid);
    }, () => {
      // Observation timeout or failure does not prove all local owners settled. Retain it for a targeted retry.
      predecessors.set(source, undefined);
    });
  }

  /**
   * Make `communityId`'s envelope database usable again, once account-store recovery confirmed every surface.
   *
   * @param account The signed-in account.
   * @param communityId The community to open.
   * @throws {CleanupPendingError} while a cleanup keeps the community closed
   */
  async openCommunity(account: string, communityId: string, assertCurrent?: () => void): Promise<void> {
    assertCurrent?.();
    await this.waitForCleanup(communityId);
    assertCurrent?.();
    const db = this.options.envelopeDatabaseFactory(account, communityId);
    try {
      const current = await db.communityState();
      assertCurrent?.();
      if (this.blocked(communityId) || current.state === "closing") throw new CleanupPendingError();
      if (current.state === "erased") await db.reopenCommunity(current.generation);
    } finally {
      await db.close();
    }
  }

  /**
   * The storage generation a removal of `communityId` erases.
   *
   * @param account The signed-in account.
   * @param communityId The community.
   * @returns The community's current storage generation.
   */
  async generation(account: string, communityId: string): Promise<string> {
    const db = this.options.envelopeDatabaseFactory(account, communityId);
    try {
      return (await db.communityState()).generation;
    } finally {
      await db.close();
    }
  }

  private async drainRetired(source: RetiredStorageOwner): Promise<void> {
    const result = await source.drain(Date.now() + RETIRED_DRAIN_MS);
    if (result.status === "incomplete") {
      throw new Error(`Retired community storage still has ${result.operationIds.length} outstanding operations`);
    }
  }
}
