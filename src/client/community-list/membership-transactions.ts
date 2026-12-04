// CORD-02 §8: the client's membership transactions — the durable Community List document and account-storage
// commits behind joins, leaves, involuntary removals, merged remote copies and engine material changes. The client
// keeps the public flows (lifecycle checks, invite resolution, publication) and delegates each commit here.
// Internal: not exported from any barrel.

import { isCommunityLive, liveCommunities, reviseSnapshot } from "../../helpers/community-list.ts";
import { joinCommunity, leaveCommunity, refreshCommunity } from "../../operations/community-list.ts";
import type { CommunityListCommunity, CommunityTombstone, JoinMaterial } from "../../types.ts";
import type { DiagnosticsSink } from "../runtime/diagnostics.ts";
import { materialCleanupFingerprint, privateCapabilityCleanupFingerprint } from "../runtime/material-cleanup.ts";
import type { MaterialWriteContext, MaterialWriteOutcome } from "../runtime/material-ledger.ts";
import type { AccountStorageLifecycle } from "../storage/account-storage.ts";
import { type CleanupDecision, type CleanupIntent, CleanupPendingError } from "../storage/cleanup-coordinator.ts";
import type { CleanupRollbackJournal } from "../storage/cleanup-rollback.ts";
import type { NormalizedConcordStorage } from "../storage/key-value/storage.ts";
import type { CommunityListDocument } from "./community-list-document.ts";
import * as listDocument from "./document.ts";
import { readMirrorDocument } from "./mirror.ts";

function cleanupHandoff<T>(): { promise: Promise<T>; resolve(value: T): void; reject(error: unknown): void } {
  let resolve!: (value: T) => void;
  let reject!: (error: unknown) => void;
  const promise = new Promise<T>((accept, refuse) => {
    resolve = accept;
    reject = refuse;
  });
  return { promise, resolve, reject };
}

function membershipCleanupFingerprint(
  cid: string,
  entries: CommunityListCommunity[],
  tombstones: CommunityTombstone[],
): string {
  const entry = liveCommunities(entries, tombstones).find((entry) => entry.community_id === cid);
  const tombstone = tombstones.find((entry) => entry.community_id === cid);
  return materialCleanupFingerprint({ entry, tombstone });
}

/** What {@link MembershipTransactions} needs from the client. `E` is the client's engine type, compared by identity. */
export interface MembershipTransactionsOptions<E extends { readonly material: JoinMaterial }> {
  /** The merged membership document and its serialized mutation lane. */
  document: CommunityListDocument;
  /** The account's cleanup owner and rollback journal. */
  accountStorage: Pick<AccountStorageLifecycle, "rollback" | "remove" | "generation">;
  /** The account-scoped storage holding the mirror. */
  storage: NormalizedConcordStorage;
  /** Background failures. */
  diagnostics: Pick<DiagnosticsSink, "report">;
  /** The signed-in account. */
  pubkey(): string;
  /** The running engine for a community, if any. */
  engine(cid: string): E | undefined;
  /** Build, register and start an engine for `material`. */
  addEngine(material: JoinMaterial): E;
  /** Dispose a community's engine and drop it from the running set. */
  removeEngine(cid: string): void;
  /** The current client lifecycle while started, otherwise `undefined`. */
  lifecycle(): number | undefined;
}

/** Owns the membership document commits whose durable mirror writes and storage cleanup must stay serialized. */
export class MembershipTransactions<E extends { readonly material: JoinMaterial }> {
  /** @param opts The document, storage and engine ports. */
  constructor(private readonly opts: MembershipTransactionsOptions<E>) {}

  /** Record an explicit join after engine construction succeeds and write the mirror (CORD-02 §8 has no membership
   *  cap). Run inside the document lane. */
  async recordJoin(material: JoinMaterial): Promise<E> {
    const priorTombstone = this.opts.document.tombstones.find(({ community_id }) =>
      community_id === material.community_id
    );
    const addedAt = Math.max(Date.now(), (priorTombstone?.removed_at ?? -1) + 1);
    // A re-join replaces a retained snapshot, so it owes that snapshot's next revision (CORD-02 §8).
    const previous = this.opts.document.entries.find((entry) => entry.community_id === material.community_id);
    const revised = reviseSnapshot(previous?.current, material);
    const prospective: CommunityListCommunity = {
      community_id: material.community_id,
      seed: revised,
      current: revised,
      added_at: addedAt,
    };
    const community = this.opts.addEngine(material);
    this.opts.document.replace({
      entries: joinCommunity(prospective)(this.opts.document.entries, this.opts.document.tombstones).communities,
    });
    await this.opts.document.writeMirror(this.opts.pubkey());
    return community;
  }

  /** Fresh creation only: persist membership before exposing an engine; a pending journal owns crash recovery. */
  async promoteCreation(material: JoinMaterial, assertLive: () => void): Promise<E> {
    assertLive();
    const prior = this.opts.document.entries.find((entry) => entry.community_id === material.community_id);
    const tombstone = this.opts.document.tombstones.find((entry) => entry.community_id === material.community_id);
    if (tombstone) throw new Error("Creation membership was removed");
    if (prior && JSON.stringify(prior.current) !== JSON.stringify(material)) {
      throw new Error("Creation membership changed");
    }
    const snapshot = reviseSnapshot(undefined, material);
    const membership: CommunityListCommunity = prior ?? {
      community_id: material.community_id,
      seed: snapshot,
      current: snapshot,
      added_at: Date.now(),
    };
    const entries = joinCommunity(membership)(this.opts.document.entries, this.opts.document.tombstones).communities;
    await this.opts.document.persist(this.opts.pubkey(), entries);
    assertLive();
    this.opts.document.replace({ entries });
    return this.opts.addEngine(material);
  }

  /** Persists a community's rolled-forward material through the serialized mutation lane,
   *  so concurrent rotations cannot interleave and lose one another's writes. */
  persistMaterialChange(
    changed: JoinMaterial,
    source: E,
    context?: MaterialWriteContext,
  ): Promise<void | MaterialWriteOutcome> {
    if (context?.phase === "restore") {
      const pending = this.opts.document.provisional;
      return pending?.operationId === context.operationId && pending.source === source
        ? pending.restore()
        : Promise.reject(new CleanupPendingError());
    }
    const persisted = cleanupHandoff<void | MaterialWriteOutcome>();
    const transaction = this.opts.document.mutate(async () => {
      const ownsMembership = () =>
        this.opts.engine(changed.community_id) === source &&
        isCommunityLive(this.opts.document.entries, this.opts.document.tombstones, changed.community_id);
      // The ledger cannot interpret a skipped account write as a durable save.
      if (!ownsMembership()) {
        persisted.resolve("not-applied");
        return;
      }
      const previous = this.opts.document.entries.find((entry) => entry.community_id === changed.community_id);
      const capability = context?.capability;
      const rollbackId = context && capability?.kind === "remove-private-channel" ? context.operationId : undefined;
      const held = this.opts.document.entries;
      const current = previous ? listDocument.mergeMaterialChange(previous, changed) : changed;
      let staged = refreshCommunity(current)(this.opts.document.entries, this.opts.document.tombstones).communities;
      if (previous && capability && context?.phase === "save") {
        const withoutActiveKey = (material: JoinMaterial): JoinMaterial => ({
          ...material,
          channels: material.channels.filter((channel) => channel.id !== capability.channelId),
        });
        const heldEpochs = [previous.seed, previous.current].flatMap((material) => [
          ...material.channels.filter((channel) => channel.id === capability.channelId)
            .flatMap((channel) => [channel.epoch, ...(channel.held ?? []).map((heldKey) => heldKey.epoch)]),
          ...(material.private_history ?? []).filter((channel) => channel.channel_id === capability.channelId)
            .map((channel) => channel.epoch),
        ]);
        staged = staged.map((entry) => {
          if (entry.community_id !== changed.community_id) return entry;
          const sanitized = { ...entry, seed: withoutActiveKey(entry.seed), current: withoutActiveKey(entry.current) };
          if (capability.kind !== "remove-private-channel" || !heldEpochs.length) return sanitized;
          const previousCuts = Array.isArray(entry.channel_cuts)
            ? entry.channel_cuts as { id: string; epoch: number }[]
            : [];
          const floor = Math.max(
            ...heldEpochs.map((epoch) => epoch + 1),
            ...previousCuts.filter((cut) => cut?.id === capability.channelId && Number.isSafeInteger(cut.epoch))
              .map((cut) => cut.epoch),
          );
          return {
            ...sanitized,
            channel_cuts: [
              ...previousCuts.filter((cut) => cut?.id !== capability.channelId),
              { id: capability.channelId, epoch: floor },
            ],
          };
        });
        if (rollbackId !== undefined) {
          // Bind compensation to the complete saved entry so unrelated later updates are not overwritten.
          await this.opts.accountStorage.rollback.write(rollbackId, {
            before: previous,
            after: materialCleanupFingerprint(staged.find((entry) => entry.community_id === changed.community_id)),
          });
        }
      }
      const restore = async (): Promise<void> => {
        try {
          await this.opts.document.persist(this.opts.pubkey(), held, this.opts.document.tombstones);
        } catch (error) {
          this.opts.document.mirrorOutcomeUnknown = context?.operationId ?? "legacy-save";
          throw error;
        }
      };
      try {
        await this.opts.document.persist(this.opts.pubkey(), staged, this.opts.document.tombstones);
      } catch (error) {
        // The host may have applied before rejecting. Compensate exact held bytes before unlocking the shared mirror.
        await restore();
        this.opts.diagnostics.report({ stage: "material-persist", communityId: changed.community_id, error });
        persisted.resolve("not-applied");
        return;
      }
      if (!context) {
        if (ownsMembership()) this.opts.document.replace({ entries: staged });
        else await restore();
        persisted.resolve();
        return;
      }
      const settled = cleanupHandoff<void>();
      this.opts.document.provisional = {
        operationId: context.operationId,
        source,
        install: () => {
          this.opts.document.replace({ entries: staged });
          settled.resolve();
        },
        restore: async () => {
          try {
            await restore();
          } finally {
            settled.resolve();
          }
        },
      };
      persisted.resolve();
      try {
        await settled.promise;
      } finally {
        this.opts.document.provisional = undefined;
      }
    });
    void transaction.catch(persisted.reject);
    return persisted.promise;
  }

  /** Decide a prepared removal found by cleanup recovery against the durable mirror, restoring the held entry when
   *  the removal was never approved. */
  resolvePreparedCleanup(intent: CleanupIntent, journal: CleanupRollbackJournal): Promise<CleanupDecision> {
    // Serialize recovery with the mirror; a concurrent merge must not be overwritten by compensation.
    return this.opts.document.mutate(
      async () => {
        const mirror = await readMirrorDocument(this.opts.storage, intent.account);
        if (!mirror) return "unresolved";
        const entry = liveCommunities(mirror.entries, mirror.tombstones).find(({ community_id }) =>
          community_id === intent.communityId
        );
        const observed = intent.channelId === undefined
          ? membershipCleanupFingerprint(intent.communityId, mirror.entries, mirror.tombstones)
          : privateCapabilityCleanupFingerprint(entry?.current, intent.channelId);
        if (observed === intent.transition.before) {
          if (this.opts.document.mirrorOutcomeUnknown === intent.id) {
            this.opts.document.mirrorOutcomeUnknown = undefined;
          }
          return "restored";
        }
        if (observed !== intent.transition.after) return "unresolved";
        // An explicit local leave or authenticated self-list tombstone does not depend on a changing authority proof.
        if (intent.reason === "leave") {
          if (this.opts.document.mirrorOutcomeUnknown === intent.id) {
            this.opts.document.mirrorOutcomeUnknown = undefined;
          }
          return "committed";
        }
        // A revocation candidate can match disk before post-write proof validation. Require a durable approval
        // receipt; otherwise restore the exact held entry without erasing history.
        const raw = await journal.read(intent.id);
        if (!raw) return "unresolved";
        let rollback: {
          approved?: string;
          before?: CommunityListCommunity;
          after?: string;
          priorTombstone?: CommunityTombstone;
        };
        try {
          rollback = JSON.parse(raw) as typeof rollback;
          if (!rollback || typeof rollback !== "object") throw new Error();
        } catch {
          throw new Error("Invalid account cleanup recovery record");
        }
        if (rollback.approved === intent.transition.after) {
          if (this.opts.document.mirrorOutcomeUnknown === intent.id) {
            this.opts.document.mirrorOutcomeUnknown = undefined;
          }
          return "committed";
        }
        const original = rollback.before;
        if (!original || original.community_id !== intent.communityId) return "unresolved";
        if (intent.channelId === undefined) {
          const tombstones = mirror.tombstones.filter(({ community_id }) => community_id !== intent.communityId);
          if (rollback.priorTombstone) tombstones.push(rollback.priorTombstone);
          const entries = mirror.entries.filter(({ community_id }) => community_id !== intent.communityId);
          entries.push(original);
          if (membershipCleanupFingerprint(intent.communityId, entries, tombstones) !== intent.transition.before) {
            return "unresolved";
          }
          await this.opts.document.persist(intent.account, entries, tombstones, mirror);
          if (
            membershipCleanupFingerprint(
              intent.communityId,
              this.opts.document.entries,
              this.opts.document.tombstones,
            ) ===
              intent.transition.after
          ) {
            this.opts.document.replace({
              entries: [
                ...this.opts.document.entries.filter(({ community_id }) => community_id !== intent.communityId),
                original,
              ],
              tombstones: [
                ...this.opts.document.tombstones.filter(({ community_id }) => community_id !== intent.communityId),
                ...(rollback.priorTombstone ? [rollback.priorTombstone] : []),
              ],
            });
          }
        } else {
          if (
            !entry || rollback.after !== materialCleanupFingerprint(entry) || original.added_at !== entry.added_at ||
            privateCapabilityCleanupFingerprint(original.current, intent.channelId) !== intent.transition.before
          ) return "unresolved";
          const entries = mirror.entries.map((candidate) =>
            candidate.community_id === intent.communityId ? original : candidate
          );
          await this.opts.document.persist(intent.account, entries, mirror.tombstones, mirror);
          this.opts.document.replace({
            entries: this.opts.document.entries.map((candidate) =>
              candidate.community_id === intent.communityId && materialCleanupFingerprint(candidate) === rollback.after
                ? original
                : candidate
            ),
          });
        }
        if (this.opts.document.mirrorOutcomeUnknown === intent.id) this.opts.document.mirrorOutcomeUnknown = undefined;
        return "restored";
      },
      true,
      intent.id,
    );
  }

  /** Persist a removal intent, then recheck ownership and commit its mirror before erasure starts. */
  async removeMembership(
    cid: string,
    reason: "leave" | "revocation",
    ownsMembership: () => boolean,
  ): Promise<void> {
    const generation = await this.opts.accountStorage.generation(this.opts.pubkey(), cid);
    let cleanup: Promise<CleanupDecision> | undefined;
    let accepted = false;
    await this.opts.document.mutate(async () => {
      if (!ownsMembership()) return;
      const tombstones =
        leaveCommunity(cid, Date.now())(this.opts.document.entries, this.opts.document.tombstones).tombstones;
      const entries = this.opts.document.entries.filter((entry) =>
        isCommunityLive(this.opts.document.entries, tombstones, entry.community_id)
      );
      const committed = cleanupHandoff<void>();
      cleanup = this.opts.accountStorage.remove({
        communityId: cid,
        reason,
        generation,
        transition: {
          before: membershipCleanupFingerprint(cid, this.opts.document.entries, this.opts.document.tombstones),
          after: membershipCleanupFingerprint(cid, entries, tombstones),
        },
      }, async (intent) => {
        try {
          if (!ownsMembership()) {
            committed.resolve();
            return "restored";
          }
          if (reason === "revocation") {
            const previous = liveCommunities(this.opts.document.entries, this.opts.document.tombstones).find((
              { community_id },
            ) => community_id === cid);
            const priorTombstone = this.opts.document.tombstones.find(({ community_id }) => community_id === cid);
            await this.opts.accountStorage.rollback.write(intent.id, { before: previous, priorTombstone });
          }
          await this.opts.document.persist(this.opts.pubkey(), entries, tombstones);
          if (reason === "revocation" && !ownsMembership()) {
            // A stopped/retired source cannot install a late candidate. Restore before releasing the lane.
            await this.opts.document.persist(
              this.opts.pubkey(),
              this.opts.document.entries,
              this.opts.document.tombstones,
            );
            committed.resolve();
            return "restored";
          }
          this.opts.document.replace({ entries, tombstones });
          accepted = true;
          this.opts.removeEngine(cid);
          committed.resolve();
          return "committed";
        } catch (error) {
          committed.reject(error);
          throw error;
        }
      });
      // Keep the document lane for preparation, save and any compensation only, never for physical erasure.
      void cleanup.catch(committed.reject);
      await committed.promise;
    });
    if (reason === "leave") {
      try {
        await cleanup;
      } catch (error) {
        if (!accepted) throw error;
        // Accepted deletion survives lifecycle/disposal and retries through the account journal.
      }
    }
  }

  /** Stage cleanup for newly authenticated self-authored tombstones before writing the merged mirror. */
  async commitMergedDocument(
    entries: CommunityListCommunity[],
    tombstones: CommunityTombstone[],
    extras: Record<string, unknown>,
    live: () => boolean,
  ): Promise<boolean> {
    if (!live()) return false;
    const removals = liveCommunities(this.opts.document.entries, this.opts.document.tombstones).filter((
      { community_id },
    ) =>
      tombstones.some((entry) => entry.community_id === community_id) &&
      !isCommunityLive(entries, tombstones, community_id)
    );
    let result: CleanupDecision = "restored";
    const verdict = cleanupHandoff<CleanupDecision>();
    try {
      for (const { community_id: cid } of removals) {
        const generation = await this.opts.accountStorage.generation(this.opts.pubkey(), cid);
        if (!live()) return false;
        const prepared = cleanupHandoff<void>();
        const operation = this.opts.accountStorage.remove({
          communityId: cid,
          reason: "leave",
          generation,
          transition: {
            before: membershipCleanupFingerprint(cid, this.opts.document.entries, this.opts.document.tombstones),
            after: membershipCleanupFingerprint(cid, entries, tombstones),
          },
        }, () => {
          prepared.resolve();
          return verdict.promise;
        });
        void operation.catch(prepared.reject);
        await prepared.promise;
      }
      if (!live()) return false;
      result = "unresolved"; // A rejected host write could have committed before rejecting.
      await this.opts.document.persist(this.opts.pubkey(), entries, tombstones, extras);
      if (!live()) {
        await this.opts.document.persist(this.opts.pubkey(), this.opts.document.entries, this.opts.document.tombstones);
        result = "restored";
        return false;
      }
      this.opts.document.replace({ entries, tombstones, extras });
      for (const { community_id } of removals) this.opts.removeEngine(community_id);
      result = "committed";
      return true;
    } finally {
      verdict.resolve(result);
    }
  }

  /** A Refounding excluded us (CORD-06): drop the community and tombstone it. WR-08: routes through the same
   *  {@link removeMembership} as `leave()`, since an involuntary removal is the same "membership is now dead"
   *  transition; two paths with different document effects is how an engine-less entry was once wedged. It flags the
   *  list dirty rather than publishing. */
  async handleRemoved(cid: string, source: E): Promise<void> {
    const lifecycle = this.opts.lifecycle();
    const removed = source.material;
    // CORD-02 §8: a historical engine cannot remove a newer private-device membership.
    const ownsMembership = () => {
      const current = this.opts.document.entries.find((entry) => entry.community_id === cid)?.current;
      const fields = ["owner", "owner_salt", "community_root", "root_epoch", "control_pk"] as const;
      return lifecycle !== undefined && lifecycle === this.opts.lifecycle() && this.opts.engine(cid) === source &&
        isCommunityLive(this.opts.document.entries, this.opts.document.tombstones, cid) && current !== undefined &&
        fields.every((field) => current[field] === removed[field]);
    };
    if (ownsMembership()) {
      try {
        await this.removeMembership(cid, "revocation", ownsMembership);
      } catch (error) {
        if (this.opts.engine(cid) === source) this.opts.removeEngine(cid);
        this.opts.diagnostics.report({ stage: "mirror-write", communityId: cid, error });
      }
    }
  }
}
