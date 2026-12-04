import { errorMessage } from "../../logger.ts";
import { type Observable, Subject } from "rxjs";
import type { Debugger } from "applesauce-core";
import { canonicalJson } from "../../helpers/community-list.ts";
import { controlPairScope, deriveBaseKeys, type PlaneInfo } from "../../helpers/keys.ts";
import type { ConcordPlaneSyncCoverage, JoinMaterial } from "../../types.ts";
import type { CommunityRuntime } from "../runtime/community-runtime.ts";
import type { ValueStream } from "../runtime/value-stream.ts";
import type { ConcordEnvelopePartition } from "../storage/envelopes/store.ts";
import type { EnvelopeChange } from "../storage/envelopes/database.ts";
import { explicitAncestors } from "../sync/historical.ts";
import { readEnvelopeSource } from "../sync/history-evidence.ts";
import { sameMaterialCoordinate } from "../sync/root-coordinate.ts";
import type { AcceptedGuestbook, MembershipProjections, SnapshotIdentity } from "./membership-projections.ts";
import {
  channelPartition,
  CHANNELS_PARTITION,
  guestbookPartition,
  parsePartition,
} from "../storage/envelopes/partitions.ts";

/** CORD-02 §5: the authenticated Guestbook coordinate of `material` and the Refounder who minted it. */
export function acceptedGuestbook(material: JoinMaterial): AcceptedGuestbook {
  const keys = deriveBaseKeys(material);
  return {
    address: keys.guestbook.pk,
    source: readEnvelopeSource("guestbook", material.root_epoch, keys.guestbook.pk, material.root_epoch),
    refounder: material.refounder,
  };
}

/** The local partitions whose channel activity counts toward posting membership under `material`. */
export function membershipActivityPartitions(material: JoinMaterial): string[] {
  return [
    CHANNELS_PARTITION,
    ...new Set([
      ...material.channels.map(({ id }) => channelPartition(id)),
      ...(material.private_history ?? []).map(({ channel_id }) => channelPartition(channel_id)),
    ]),
  ];
}

/** What {@link MembershipHydrator} replays into and reads predecessor Guestbook evidence through. */
export interface MembershipHydratorOptions {
  /** Committed material, lifecycle, and the authority phase predecessor reads wait for. */
  runtime: Pick<CommunityRuntime, "lifecycle" | "material" | "authorityPhase">;
  /** The membership projections hydrated here. */
  membership: Pick<MembershipProjections, "replay" | "invalidate" | "setCoverage" | "applyActivityReceipt">;
  /** Opens a local envelope partition. */
  partition(name: string): Promise<ConcordEnvelopePartition>;
  /** The relays predecessor Guestbook reads dial; a changed set retries predecessors once more. */
  relays(): string[];
  /** Optional historical reads of predecessor Guestbooks, and their finite coverage. */
  history: {
    mode: "background" | "off";
    read(authors: string[], planes: ReadonlyMap<string, PlaneInfo>): Promise<void>;
    coverage: ValueStream<ReadonlyMap<string, ConcordPlaneSyncCoverage>>;
  };
  /** Holds Guestbook partition work, so retention waits for it before retiring the partition. */
  trackGuestbook(name: string, work: Promise<unknown>): void;
  /** Reports a local replay or snapshot-base write that failed. */
  report(error: unknown): void;
  /** Logs incomplete predecessor evidence. */
  log: Debugger;
}

/**
 * Hydrates membership projections from local evidence: replays dirty channel activity partitions (bounded and
 * concurrency-limited), restores and records the published snapshot base per accepted root, and replays and reads
 * predecessor Guestbooks once authority is live. Hydration only feeds the projections; it never holds back current
 * reads.
 */
export class MembershipHydrator {
  readonly #options: MembershipHydratorOptions;
  readonly #coverage = new Subject<void>();
  #snapshotBase?: { rootId: string; identity: SnapshotIdentity };
  readonly #replays = new Map<string, Promise<void>>();
  readonly #dirty = new Set<string>();
  readonly #baseWork = new Set<Promise<void>>();
  readonly #archiveReads = new Map<string, Promise<void>>();
  readonly #attemptedArchives = new Set<string>();
  readonly #activityWrites = new Map<string, string>();

  /** Emits after hydration changes what membership coverage can claim; re-publish it with {@link publishCoverage}. */
  readonly coverage$: Observable<void> = this.#coverage.asObservable();

  /** @param options The projections, local partitions and predecessor reads hydration uses. */
  constructor(options: MembershipHydratorOptions) {
    this.#options = options;
  }

  /** Startup: restore the snapshot base, then replay every activity partition of the committed material. */
  async start(): Promise<void> {
    const work = this.#restoreSnapshotBase().then(() => this.#coverage.next());
    await this.#holdBase(work);
    for (const name of membershipActivityPartitions(this.#material)) this.refreshActivity(name);
  }

  /** Publish each accepted Guestbook's coverage: caught-up history plus any recorded snapshot base. */
  publishCoverage(): void {
    const material = this.#material;
    for (const accepted of [material, ...explicitAncestors(material)]) {
      const guestbook = acceptedGuestbook(accepted);
      this.#options.membership.setCoverage({
        guestbook,
        caughtUp: this.#options.history.coverage.value.get(guestbook.address)?.state === "complete",
        base: this.#snapshotBase?.rootId === controlPairScope(accepted) ? this.#snapshotBase.identity : undefined,
      });
    }
  }

  /** A local Refounding published its snapshot base: record it durably, then for coverage. */
  publishSnapshotBase(material: JoinMaterial, identity: SnapshotIdentity): void {
    if (!sameMaterialCoordinate(material, this.#material)) return;
    const rootId = controlPairScope(material);
    const current = () => sameMaterialCoordinate(material, this.#material) && this.#options.runtime.lifecycle.active;
    const stage = this.#options.partition(guestbookPartition(material.root_epoch)).then(async (partition) => {
      if (!current()) return;
      await partition.setCheckpoint(`snapshot-base:${rootId}`, identity);
      if (!current()) return;
      this.#snapshotBase = { rootId, identity };
      this.#coverage.next();
    });
    void this.#holdBase(stage).catch((error) => this.#options.report(error));
  }

  /** Reconcile changed activity; only potentially destructive changes withdraw resident evidence first. */
  activityChanged(change: EnvelopeChange): void {
    const plane = change.partition ? parsePartition(change.partition)?.type : undefined;
    if (change.partition && (plane === "channels" || plane === "channel")) {
      if (change.receipt) {
        this.#activityWrites.set(change.partition, change.receipt.id);
        if (this.#activityWrites.size > 512) this.#activityWrites.delete(this.#activityWrites.keys().next().value!);
        if (this.#options.membership.applyActivityReceipt(change.receipt)) return;
        // Refusal also covers revision gaps and budget overflow on additive writes. The missing
        // interval may contain withdrawals; an old ready bucket cannot attest the current revision.
        this.invalidateActivity(change.partition);
        return;
      }
      if (change.writeId && this.#activityWrites.get(change.partition) === change.writeId) return;
    }
    if (
      change.type !== "removed" && change.type !== "reset" &&
      (change.type !== "updated" || change.observationOnly === true)
    ) return;
    if (change.partition === undefined) {
      for (const name of membershipActivityPartitions(this.#material)) this.invalidateActivity(name);
      return;
    }
    if (plane === "channels" || plane === "channel") {
      // A put receipt describes the whole batch, not just the first notification.
      // Source changes can withdraw evidence even when that first row was additive.
      if (change.additive === true && !change.receipt?.evidenceUpdated) this.refreshActivity(change.partition);
      else this.invalidateActivity(change.partition);
    }
  }

  /** Fence changed visibility before recovering activity from persistence. */
  invalidateActivity(name: string): void {
    this.#options.membership.invalidate(name, "activity");
    this.refreshActivity(name);
  }

  /** Queue one activity partition for replay (bounded). */
  refreshActivity(name: string): void {
    if (!this.#options.runtime.lifecycle.active || this.#dirty.size >= 512) return;
    this.#dirty.add(name);
    this.#pumpActivity();
  }

  /** Relays recovered: retry every predecessor Guestbook read. */
  retryArchives(): void {
    this.#attemptedArchives.clear();
    this.refreshArchives();
  }

  /** Replay and read predecessor Guestbooks not yet attempted on the current relay set; only once authority is live. */
  refreshArchives(): void {
    const { runtime, history, membership } = this.#options;
    if (!runtime.lifecycle.active || runtime.authorityPhase.value !== "live") return;
    const material = this.#material;
    const relays = this.#options.relays().slice().sort();
    const current = () => runtime.lifecycle.active && sameMaterialCoordinate(material, this.#material);
    for (const ancestor of explicitAncestors(material)) {
      if (this.#archiveReads.size >= 4) break;
      const base = deriveBaseKeys(ancestor);
      const author = base.guestbook.pk;
      const coordinate = canonicalJson([controlPairScope(material), controlPairScope(ancestor), relays]);
      if (this.#archiveReads.has(coordinate) || this.#attemptedArchives.has(coordinate)) continue;
      const work = (async () => {
        const partition = await this.#options.partition(guestbookPartition(ancestor.root_epoch));
        const plane = base.planes.get(author)!;
        if (!current()) return;
        // Held signed departures are useful independent of relay catch-up.
        await membership.replay(partition, "guestbook");
        if (!current()) return;
        if (history.mode === "off") return;
        const routes = new Map([[author, plane]]);
        try {
          await history.read([author], routes);
        } catch (error) {
          if (history.coverage.value.get(author)?.state !== "error") throw error;
        }
        if (current() && history.coverage.value.get(author)?.state === "error") await history.read([author], routes);
        if (!current()) return;
        await membership.replay(partition, "guestbook");
        this.#coverage.next();
      })();
      this.#archiveReads.set(coordinate, work);
      this.#options.trackGuestbook(guestbookPartition(ancestor.root_epoch), work);
      void work.catch((error) =>
        this.#options.log("membership predecessor evidence incomplete: %s", errorMessage(error))
      ).finally(
        () => {
          this.#archiveReads.delete(coordinate);
          this.#attemptedArchives.add(coordinate);
          if (this.#attemptedArchives.size > 512) {
            this.#attemptedArchives.delete(this.#attemptedArchives.values().next().value!);
          }
          this.refreshArchives();
        },
      );
    }
  }

  /** Settles with the activity replays running now. */
  replaysSettled(): Promise<unknown> {
    return Promise.allSettled(this.#replays.values());
  }

  /** Settles once no snapshot-base restore or receipt is outstanding, including ones started meanwhile. */
  async baseSettled(): Promise<void> {
    while (this.#baseWork.size) await Promise.allSettled(this.#baseWork);
  }

  /** Settles with the predecessor Guestbook reads running now. */
  archivesSettled(): Promise<unknown> {
    return Promise.allSettled(this.#archiveReads.values());
  }

  get #material(): JoinMaterial {
    return this.#options.runtime.material.value;
  }

  #holdBase(work: Promise<void>): Promise<void> {
    this.#baseWork.add(work);
    return work.finally(() => this.#baseWork.delete(work));
  }

  #pumpActivity(): void {
    if (!this.#options.runtime.lifecycle.active) return;
    const current = new Set(membershipActivityPartitions(this.#material));
    for (const name of this.#dirty) {
      if (this.#replays.size >= 6) break;
      if (this.#replays.has(name)) continue;
      this.#dirty.delete(name);
      if (!current.has(name)) continue;
      const work = this.#options.partition(name).then((partition) =>
        this.#options.membership.replay(partition, "activity")
      );
      this.#replays.set(name, work);
      void work.catch((error) => this.#options.report(error)).finally(() => {
        this.#replays.delete(name);
        this.#pumpActivity();
      });
    }
  }

  async #restoreSnapshotBase(): Promise<void> {
    const material = this.#material;
    const rootId = controlPairScope(material);
    const partition = await this.#options.partition(guestbookPartition(material.root_epoch));
    const identity = await partition.checkpoint<SnapshotIdentity>(`snapshot-base:${rootId}`);
    if (
      !this.#options.runtime.lifecycle.disposed && sameMaterialCoordinate(material, this.#material) && identity &&
      /^[0-9a-f]{64}$/.test(identity.id) && Number.isSafeInteger(identity.ms) &&
      Number.isSafeInteger(identity.parts) && identity.parts > 0
    ) this.#snapshotBase = { rootId, identity };
  }
}
