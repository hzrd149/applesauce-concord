import type { Filter } from "applesauce-core/helpers/filter";
import type { NostrEvent } from "applesauce-core/helpers/event";
import { Observable, Subject } from "rxjs";
import {
  type Envelope,
  EnvelopeConflictError,
  type EnvelopeScope,
  type EnvelopeSource,
  type PartitionLease,
  type TakeBackObligation,
  type TakeBackScan,
  type TakeBackUpdate,
} from "../storage/envelopes/database.ts";
import { sourceKey } from "../storage/envelopes/evidence.ts";
import {
  type ChannelAccessDatabase,
  conflict,
  identity,
  type Mark,
  mark,
  MAX_JOBS,
  MAX_WINDOW_BYTES,
  PAGE,
  policyToken,
  scope,
  type SourceAdmission,
} from "./channel-access-scope.ts";
import type { ChannelVisibilityClock } from "./channel-visibility-clock.ts";
import {
  type ChannelVisibilityPolicy,
  chatAuthorBanned,
  chatExpired,
  chatTooEarly,
  chatVerdict,
  needsCompleteWriterJudgment,
  projectSources,
  sourceAdmission,
} from "./channel-visibility.ts";
import {
  alreadyJudgedAtTrigger,
  beginTakeBackCatchup,
  nextTakeBackScan,
  releaseTakeBackRange,
  rereadOriginal,
  sourceNeedsTakeBack,
  takeBackCatchup,
  takeBackId,
} from "./take-back.ts";
import type { ChannelChatReadKey } from "./writer-chat.ts";

const MAX_WORKERS = 4;

interface Work {
  channelId: string;
  lease: PartitionLease;
  dirty: boolean;
  working: boolean;
  revision?: string;
  controller?: AbortController;
  conflicts?: number;
}

/** What {@link ChannelTakeBackWorker} reads, judges and re-reads relays with. */
export interface ChannelTakeBackWorkerOptions {
  readonly database: Pick<ChannelAccessDatabase, "envelopes" | "takeBack" | "transition">;
  readonly viewer: string;
  readonly policy: (channelId: string) => ChannelVisibilityPolicy | undefined;
  /** Whether `policy` is still the channel's current policy and access is not disposed. */
  readonly isCurrent: (channelId: string, policy: ChannelVisibilityPolicy) => boolean;
  readonly readKey: (envelope: Envelope, source: EnvelopeSource) => ChannelChatReadKey | undefined;
  readonly relayUrls: (envelope: Envelope, source: EnvelopeSource) => readonly string[];
  /** Only a genuine relay EOSE is mapped to the string; errors/complete/timeouts are not EOSE. */
  readonly reread: (relay: string, filter: Filter) => Observable<NostrEvent | "EOSE">;
  readonly rereadTimeoutMs?: number;
  readonly evictionLeases?: () => readonly PartitionLease[];
  /** Held rows' promotion and expiry deadlines. */
  readonly clock: Pick<ChannelVisibilityClock, "schedule" | "expiry">;
  readonly report?: (error: unknown) => void;
  readonly now: () => number;
}

/**
 * Generation- and revision-fenced CORD-03 §1 take-back and held-row repair, one coalesced job per channel within a
 * bounded worker pool. A policy change aborts and restarts a channel's job; durable scan records let an interrupted
 * scan resume rather than restart.
 */
export class ChannelTakeBackWorker {
  private readonly jobs = new Map<string, Work>();
  private readonly running = new Set<Promise<void>>();
  // This is a bounded readiness cache, not the source of truth for restart or retention.
  private readonly clean = new Map<string, string>();
  private readonly changed = new Subject<string>();
  private disposed = false;

  /** The {@link identity} of a channel whose visible rows may have changed: refreshed, or a job settled. */
  readonly changed$: Observable<string> = this.changed.asObservable();

  /** @param options What the worker reads, judges and re-reads relays with. */
  constructor(private readonly options: ChannelTakeBackWorkerOptions) {}

  /** Whether the channel's take-back is not yet known complete under `policy`. */
  pending(lease: PartitionLease, channelId: string, policy: ChannelVisibilityPolicy): boolean {
    return this.clean.get(identity(lease, channelId)) !== policyToken(policy);
  }

  /** Schedule an authority, clock, or relay liveness change; work is coalesced and never blocks ingress. */
  refresh(channelId: string, lease: PartitionLease): void {
    if (this.disposed) return;
    const key = identity(lease, channelId);
    const policy = this.options.policy(channelId);
    const revision = policy && policyToken(policy);
    this.clean.delete(key);
    this.changed.next(key);
    const existing = this.jobs.get(key);
    if (existing) {
      existing.dirty = true;
      if (existing.revision !== revision) existing.controller?.abort();
      existing.revision = revision;
    } else if (this.jobs.size < MAX_JOBS) {
      this.jobs.set(key, { channelId, lease, dirty: true, working: false, revision });
    } else this.options.report?.(new Error("Channel visibility work budget exhausted; refresh remains due"));
    this.pump();
  }

  private pump(): void {
    if (this.disposed) return;
    for (const [key, job] of this.jobs) {
      if (this.running.size >= MAX_WORKERS) break;
      if (job.working || !job.dirty) continue;
      job.dirty = false;
      job.working = true;
      const controller = new AbortController();
      job.controller = controller;
      const running = this.work(job, key, controller.signal).catch((error) => {
        if (error instanceof EnvelopeConflictError && !controller.signal.aborted && (job.conflicts ?? 0) < 2) {
          job.conflicts = (job.conflicts ?? 0) + 1;
          job.dirty = true;
        }
        if (!conflict(error)) this.options.report?.(error);
      }).finally(() => {
        this.running.delete(running);
        job.working = false;
        job.controller = undefined;
        if (!job.dirty || this.disposed) this.jobs.delete(key);
        if (!this.disposed) this.changed.next(key);
        this.pump();
      });
      this.running.add(running);
    }
  }

  private async work({ channelId, lease }: Work, key: string, signal: AbortSignal): Promise<void> {
    const policy = this.options.policy(channelId);
    if (!policy) return;
    const current = () => !signal.aborted && this.options.isCurrent(channelId, policy);
    const db = this.options.database;
    const target = scope(lease, channelId);
    const scanId = `chat:scan:${channelId}`;
    const prefix = `chat:wrap:${channelId}:`;
    let scan = (await db.takeBack(target, { limit: 1 }, { id: scanId })).rows[0] as TakeBackScan | undefined;
    if (!current()) return;
    const next = nextTakeBackScan(scanId, channelId, policy, scan);
    if (next) {
      await db.transition(
        { takeBack: [{ id: scanId, expectedRevision: scan?.revision ?? null, expectedRecord: scan, record: next }] },
        lease,
        current,
      );
      scan = next;
    }
    await this.repairHeld(target, lease, policy, current);
    if (!scan || !policy.settled || policy.judgment.ledger === "unavailable" || !current()) return;
    while (!scan.complete && current()) {
      // Reconcile retains the original insertion boundary. All new source arrivals are judged through guarded
      // admit(), so sources committed after that boundary already use the newer policy as new arrivals.
      const catchup = takeBackCatchup(scan);
      const page = await db.envelopes(
        {
          minMs: scan.earliestMs,
          addedAfterRevision: catchup?.after,
          addedThroughRevision: catchup?.through,
        },
        target,
        {
          limit: PAGE,
          maxBytes: MAX_WINDOW_BYTES,
          cursor: scan.cursor,
          consistency: "reconcile",
        },
      );
      const takeBack: TakeBackUpdate[] = [];
      for (const row of page.rows) {
        if (!sourceNeedsTakeBack(row, policy, scan) || chatExpired(row, this.options.now())) continue;
        for (const source of row.sources) {
          const admission = sourceAdmission(row, source);
          if (
            !current() || admission?.disposition !== "history" ||
            (catchup && alreadyJudgedAtTrigger(scan, admission.admissionPolicy)) ||
            !policy.acceptsSource(row, source) ||
            (row.author !== this.options.viewer && !chatTooEarly(row, this.options.now()) &&
              chatVerdict(row, source, policy, this.options.now(), true) === "standing")
          ) continue;
          const oid = takeBackId(prefix, row, source);
          const [previous] = (await db.takeBack(target, { limit: 1 }, { id: oid })).rows;
          if (previous && previous.revision >= scan.revision) continue;
          const record: TakeBackObligation = {
            type: "wrap",
            id: oid,
            revision: scan.revision,
            triggerId: `${scanId}:${scan.revision}`,
            wrapId: row.wrapId,
            source,
            wrapAddress: row.wrapAddress,
            writerEpoch: row.plane.writerEpoch,
            admittedHistory: true,
          };
          takeBack.push({ id: oid, expectedRevision: previous?.revision ?? null, expectedRecord: previous, record });
        }
      }
      // Lock one catch-up interval rather than chasing a busy channel forever. New commits after it closes
      // must still pass the current writer guard, and pure projection/relay updates don't advance this watermark.
      const updated: TakeBackScan = !catchup && !page.cursor && page.boundaryRevision !== undefined &&
          page.insertionRevision !== undefined && page.insertionRevision > page.boundaryRevision
        ? beginTakeBackCatchup(scan, page.boundaryRevision, page.insertionRevision)
        : { ...scan, cursor: page.cursor, complete: page.cursor === undefined };
      takeBack.push({ id: scanId, expectedRevision: scan.revision, expectedRecord: scan, record: updated });
      await db.transition({ takeBack }, lease, current);
      scan = updated;
    }
    let cursor: string | undefined;
    let owed = false;
    do {
      if (!current()) return;
      const page = await db.takeBack(target, { limit: PAGE, cursor, consistency: "reconcile" }, { prefix });
      for (const record of page.rows) {
        if (!current()) return;
        if (record.type !== "wrap" || record.outcome !== undefined) continue;
        if (record.revision < scan.revision) {
          // A newer range scanned the union of unresolved ranges and supersedes all earlier pending records.
          await db.transition(
            {
              takeBack: [{ id: record.id, expectedRevision: record.revision, expectedRecord: record }],
            },
            lease,
            current,
          );
          continue;
        }
        if (!await this.finish(record, target, lease, policy, current, signal)) owed = true;
      }
      cursor = page.cursor;
    } while (cursor);
    if (!owed && current() && policy.departureComplete !== false) {
      const released = releaseTakeBackRange(scan);
      if (released) {
        await db.transition(
          { takeBack: [{ id: scanId, expectedRevision: scan.revision, expectedRecord: scan, record: released }] },
          lease,
          current,
        );
      }
      this.clean.set(key, policyToken(policy));
      if (this.clean.size > MAX_JOBS) this.clean.delete(this.clean.keys().next().value!);
    }
  }

  private async repairHeld(
    target: EnvelopeScope,
    lease: PartitionLease,
    policy: ChannelVisibilityPolicy,
    current: () => boolean,
  ): Promise<void> {
    const now = this.options.now();
    let cursor: string | undefined;
    do {
      if (!current()) return;
      const page = await this.options.database.envelopes({}, { ...target, hasHeldSource: true }, {
        limit: PAGE,
        cursor,
        consistency: "reconcile",
      });
      const marks: Mark[] = [];
      const remove: string[] = [];
      for (const row of page.rows) {
        // The dedicated Expiry service owns historical physical purge. Held-budget cleanup is local to holds.
        if (row.projection.disposition === "held" && chatExpired(row, now)) {
          marks.push(mark(row, row.projection));
          remove.push(row.wrapId);
          continue;
        }
        const promotions: SourceAdmission[] = [];
        const discard = (policy.settled && chatAuthorBanned(row, policy)) || chatTooEarly(row, now);
        if (!discard) {
          this.options.clock.schedule(target.channelId!, lease, row.ms);
          this.options.clock.expiry(target.channelId!, lease, row.expiresAt);
        }
        for (const source of row.sources) {
          const old = sourceAdmission(row, source);
          if (old?.disposition === "held" && discard) promotions.push({ ...old, disposition: "hidden" });
          else if (
            old?.disposition === "held" && canPromoteHeld(old, policy, chatVerdict(row, source, policy, now))
          ) {
            promotions.push({
              ...old,
              disposition: "history",
              admittedHistory: true,
              admissionPolicy: policy.revision,
              silent: true,
            });
          }
        }
        if (promotions.length) {
          const projection = projectSources(row, promotions);
          marks.push(mark(row, projection));
          if (projection.disposition === "hidden") remove.push(row.wrapId);
        }
      }
      if (marks.length) await this.options.database.transition({ mark: marks, remove }, lease, current);
      cursor = page.cursor;
    } while (cursor);
  }

  private async finish(
    record: TakeBackObligation,
    target: EnvelopeScope,
    lease: PartitionLease,
    policy: ChannelVisibilityPolicy,
    current: () => boolean,
    signal: AbortSignal,
  ): Promise<boolean> {
    const db = this.options.database;
    const now = this.options.now;
    const [row] = (await db.envelopes({ wrapIds: [record.wrapId] }, target, { limit: 1 })).rows;
    if (!current()) return false;
    const resolve = (update: Partial<TakeBackObligation>): TakeBackUpdate => ({
      id: record.id,
      expectedRevision: record.revision,
      expectedRecord: record,
      record: { ...record, ...update },
    });
    const preserve = async (reason?: TakeBackObligation["reason"]) => {
      await db.transition({ takeBack: [resolve({ outcome: "history", reason })] }, lease, current);
      return true;
    };
    const original = row?.sources.find((source) => sourceKey(source) === sourceKey(record.source));
    const previous = row && original && sourceAdmission(row, original);
    if (!row || !original || previous?.disposition !== "history") {
      await db.transition(
        {
          takeBack: [{ id: record.id, expectedRevision: record.revision, expectedRecord: record }],
        },
        lease,
        current,
      );
      return true;
    }
    if (record.wrapAddress !== row.wrapAddress || record.writerEpoch !== row.plane.writerEpoch) return false;
    if (row.author === this.options.viewer) return await preserve("own-post");
    if (!policy.acceptsSource(row, original)) return await preserve();
    if (chatExpired(row, now()) || chatAuthorBanned(row, policy)) return await preserve();
    if (needsCompleteWriterJudgment(row, original, policy, now())) return false;
    if (!chatTooEarly(row, now()) && chatVerdict(row, original, policy, now(), true) === "standing") {
      return await preserve();
    }
    const key = this.options.readKey(row, original);
    if (!key) return await preserve("missing-key");
    const read = await rereadOriginal(
      row,
      original,
      key,
      this.options.relayUrls(row, original),
      this.options.reread,
      this.options.rereadTimeoutMs ?? 5000,
      new Observable<void>((subscriber) => {
        const cancel = () => subscriber.next();
        if (signal.aborted) cancel();
        else signal.addEventListener("abort", cancel, { once: true });
        return () => signal.removeEventListener("abort", cancel);
      }),
    );
    if (!current()) return false;
    const proof = { requestedRelays: read.requested, relayProgress: read.progress };
    if (read.outcome !== "verified") {
      const absent = read.outcome === "everywhere-absent";
      await db.transition(
        {
          takeBack: [resolve(absent ? { ...proof, outcome: "history", reason: "everywhere-absent" } : proof)],
        },
        lease,
        current,
      );
      return absent;
    }
    const at = now();
    if (chatExpired(row, at) || chatAuthorBanned(row, policy)) {
      await db.transition({ takeBack: [resolve({ ...proof, outcome: "history" })] }, lease, current);
      return true;
    }
    const verdict = chatVerdict(row, original, policy, at, true);
    if (verdict === "standing") {
      await db.transition({ takeBack: [resolve({ ...proof, outcome: "history" })] }, lease, current);
      return true;
    }
    const { viewer } = this.options;
    const judge = policy.judgment;
    const manager = viewer === judge.owner ||
      (!judge.isBanned(viewer) && judge.isMember(viewer) && judge.manages(viewer));
    const holdable = !chatTooEarly(row, at) && (verdict === "held" || verdict === "future");
    const held = holdable && (verdict === "future" || (manager && row.rumor.kind !== 3302));
    const projection = projectSources(row, [{
      ...previous,
      disposition: held ? "held" : "hidden",
      silent: true,
    }]);
    await db.transition(
      {
        mark: [mark(row, projection)],
        remove: projection.disposition === "hidden" ? [row.wrapId] : undefined,
        takeBack: [resolve({ ...proof, outcome: held ? "held" : "let-go" })],
        probeHold: holdable && !held && projection.disposition === "hidden" ? [row.wrapId] : undefined,
        preserveHistoryOnOverflow: held,
        capacityTakeBack: holdable ? [resolve({ ...proof, outcome: "history", reason: "capacity" })] : undefined,
        evictionLeases: this.options.evictionLeases?.(),
        nowMs: at,
      },
      lease,
      current,
    );
    return true;
  }

  /** Abort running jobs; no job publishes a change after this point. */
  dispose(): void {
    if (this.disposed) return;
    this.disposed = true;
    for (const job of this.jobs.values()) job.controller?.abort();
    this.jobs.clear();
    this.clean.clear();
    this.changed.complete();
  }

  /** Whether any job is running. */
  get busy(): boolean {
    return this.running.size > 0;
  }

  /** Await running jobs, including any they start while settling. */
  async drain(): Promise<void> {
    while (this.running.size) await Promise.allSettled([...this.running]);
  }
}

/** Whether a held source may be promoted on this verdict. */
export function canPromoteHeld(
  source: SourceAdmission,
  policy: ChannelVisibilityPolicy,
  verdict: ReturnType<typeof chatVerdict>,
): boolean {
  // First admission uses the currently held positive evidence, just like a direct arrival. A source that
  // was already taken back must not undo that settled judgment on provisional authority.
  return verdict === "standing" && (policy.settled || !source.admittedHistory);
}
