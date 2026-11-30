import type { Filter } from "applesauce-core/helpers/filter";
import type { NostrEvent } from "applesauce-core/helpers/event";
import { Observable, Subject } from "rxjs";
import { CoalescedJobPool } from "./coalesced-job-pool.ts";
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
  mark,
  MAX_JOBS,
  MAX_WINDOW_BYTES,
  PAGE,
  policyToken,
  scope,
} from "./channel-access-scope.ts";
import type { ChannelHeldRepair } from "./channel-held-repair.ts";
import { chatAuthorBanned, chatExpired, chatTooEarly } from "../../helpers/channel-chat.ts";
import { projectSources, sourceAdmission } from "../storage/envelopes/projection.ts";
import { type ChannelVisibilityPolicy, chatVerdict, needsCompleteWriterJudgment } from "./channel-visibility.ts";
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
import type { ChannelChatReadKey } from "../../helpers/channel-chat.ts";
import type { ChannelInvalidation } from "./channel-invalidation.ts";

const MAX_WORKERS = 4;
/** Further runs a job gets after losing an optimistic storage race. */
const MAX_CONFLICT_RETRIES = 2;

interface Work {
  channelId: string;
  lease: PartitionLease;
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
  /** Re-judges the channel's held rows before each take-back scan. */
  readonly held: Pick<ChannelHeldRepair, "repair">;
  readonly report?: (error: unknown) => void;
  readonly now: () => number;
}

/**
 * Generation- and revision-fenced CORD-03 §1 take-back, one coalesced job per channel within a bounded
 * {@link CoalescedJobPool}; each job first runs {@link ChannelHeldRepair}. A policy change aborts and restarts a
 * channel's job; durable scan records let an interrupted scan resume rather than restart.
 */
export class ChannelTakeBackWorker {
  private readonly pool: CoalescedJobPool<Work>;
  // This is a bounded readiness cache, not the source of truth for restart or retention.
  private readonly clean = new Map<string, string>();
  private readonly changed = new Subject<ChannelInvalidation>();
  private disposed = false;

  /** Readiness may have changed; consumers must query `pending`, not infer success from job settlement. */
  readonly changed$: Observable<ChannelInvalidation> = this.changed.asObservable();

  /** @param options What the worker reads, judges and re-reads relays with. */
  constructor(private readonly options: ChannelTakeBackWorkerOptions) {
    this.pool = new CoalescedJobPool({
      maxJobs: MAX_JOBS,
      maxWorkers: MAX_WORKERS,
      run: (key, work, signal) => this.work(work, key, signal),
      retry: (error, retries, signal) =>
        error instanceof EnvelopeConflictError && !signal.aborted && retries < MAX_CONFLICT_RETRIES,
      expected: conflict,
      settled: (key) => this.changed.next({ type: "channel", key, reason: "readiness" }),
      exhausted: "Channel visibility work budget exhausted; refresh remains due",
      report: options.report,
    });
  }

  /** Whether the channel's take-back is not yet known complete under `policy`. */
  pending(lease: PartitionLease, channelId: string, policy: ChannelVisibilityPolicy): boolean {
    return this.clean.get(identity(lease, channelId)) !== policyToken(policy);
  }

  /** Clear readiness and schedule coalesced repair; callers separately invalidate any changed visibility policy. */
  refresh(channelId: string, lease: PartitionLease): void {
    if (this.disposed) return;
    const key = identity(lease, channelId);
    const policy = this.options.policy(channelId);
    const revision = policy && policyToken(policy);
    this.clean.delete(key);
    this.changed.next({ type: "channel", key, reason: "readiness" });
    this.pool.schedule(key, { channelId, lease }, revision);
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
    await this.options.held.repair(target, lease, policy, current);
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
      if (!current()) return;
      this.clean.set(key, policyToken(policy));
      if (this.clean.size > MAX_JOBS) {
        const evicted = this.clean.keys().next().value!;
        this.clean.delete(evicted);
        this.changed.next({ type: "channel", key: evicted, reason: "readiness" });
      }
    }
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
    if (chatExpired(row, now()) || chatAuthorBanned(row, policy.judgment)) return await preserve();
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
    if (chatExpired(row, at) || chatAuthorBanned(row, policy.judgment)) {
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
    this.pool.dispose();
    this.clean.clear();
    this.changed.complete();
  }

  /** Whether any job is running. */
  get busy(): boolean {
    return this.pool.busy;
  }

  /** Await running jobs, including any they start while settling. */
  drain(): Promise<void> {
    return this.pool.drain();
  }
}
