// CORD-08 §§2–4: physical expiry of verified Chat evidence, the opt-in duty schedule, and timer notices.
import type { EventTemplate } from "applesauce-core/helpers/event";
import { WriteOperation } from "../runtime/write-operation.ts";
import { BehaviorSubject, type Observable } from "rxjs";

import { isRumorExpired, messageExpiration, TIMER_NOTICE_KIND } from "../../helpers/expiration.ts";
import { hasChannelKey } from "../../helpers/community.ts";
import { PERM } from "../../types.ts";
import type { ControlAdministration } from "../administration/admin.ts";
import type { ControlEditionWriter } from "../administration/edition-writer.ts";
import type { Authority, ConcordCommunityView } from "../state/authority.ts";
import { sameActionCoordinate } from "../runtime/community-runtime.ts";
import type { DiagnosticsSink } from "../runtime/diagnostics.ts";
import type { DutyScope } from "../runtime/lifecycle.ts";
import { StalePartitionLeaseError } from "../storage/envelopes/database.ts";
import type { ConcordEnvelopeStore } from "../storage/envelopes/store.ts";
import type { CommunityMessaging } from "./messaging.ts";
import { channelPartition, CHANNELS_PARTITION, parsePartition } from "../storage/envelopes/partitions.ts";

const sweepBatch = 64;

/** Current expiration sweep; failures are independent from sync and deletion barriers. */
export interface ConcordExpirationStatus {
  readonly running: boolean;
  readonly failures: readonly { readonly partition?: string; readonly error: unknown }[];
}

/** Direct lower-layer dependencies of the expiry sweep and timer notices. */
export interface CommunityExpirationOptions {
  readonly authority: Pick<Authority, "current">;
  readonly store: Pick<ConcordEnvelopeStore, "partitionState" | "envelopes" | "remove">;
  readonly editions: Pick<ControlAdministration, "editMetadata"> & Pick<ControlEditionWriter, "canDo">;
  readonly messaging: Pick<CommunityMessaging, "sendEvent">;
  /** Writer-route eligibility is supplied by the route owner, not inferred from successful decryption. */
  canPublishNotice?(channelId: string, draft: EventTemplate): boolean;
  readonly duties: DutyScope;
  readonly diagnostics: Pick<DiagnosticsSink, "report">;
}

/**
 * Options for `schedulePurge` on `ConcordCommunity` and `ConcordClient`: the opt-in periodic purge of expired Chat
 * (CORD-08 §3). One sweep runs at once, another when an engine reaches `live`, then one per interval, never two at
 * once.
 */
export interface ConcordPurgeScheduleOptions {
  /**
   * Milliseconds between sweeps, an integer from 60_000 to 2_147_483_647 (larger values would overflow the platform
   * timer). Defaults to 300_000, five minutes.
   */
  intervalMs?: number;
}

/** The default time between scheduled sweeps: five minutes. */
export const DEFAULT_PURGE_INTERVAL_MS = 300_000;
/** The shortest accepted interval, which keeps a schedule from becoming a busy loop. */
export const MIN_PURGE_INTERVAL_MS = 60_000;
/** The longest accepted interval: the largest delay a platform timer holds without overflowing. */
export const MAX_PURGE_INTERVAL_MS = 2_147_483_647;

/**
 * The validated sweep interval for `options` (CORD-08 §3, D-11, D-21).
 *
 * @throws TypeError when `intervalMs` is not a number.
 * @throws RangeError when `intervalMs` is not an integer within the accepted range.
 */
export function purgeIntervalMs(options?: ConcordPurgeScheduleOptions): number {
  const value: unknown = options?.intervalMs;
  if (value === undefined) return DEFAULT_PURGE_INTERVAL_MS;
  if (typeof value !== "number") throw new TypeError("purge interval must be a number");
  if (!Number.isInteger(value) || value < MIN_PURGE_INTERVAL_MS || value > MAX_PURGE_INTERVAL_MS) {
    throw new RangeError(
      `purge interval must be an integer from ${MIN_PURGE_INTERVAL_MS} to ${MAX_PURGE_INTERVAL_MS} milliseconds`,
    );
  }
  return value;
}

/** Something a client can schedule a purge on: one community engine. */
export interface PurgeScheduleTarget {
  /** Starts the target's own periodic purge and returns its disposer. */
  schedulePurge(options?: ConcordPurgeScheduleOptions): () => void;
}

/**
 * The client-wide purge schedule (D-20): remembers the active options so every engine added or rebuilt later gets the
 * same schedule, and keeps each target's disposer so the schedule can be stopped everywhere at once. Internal.
 */
export class PurgeSchedules {
  private latest: object | undefined;
  private options: ConcordPurgeScheduleOptions | undefined;
  private readonly stops = new Map<PurgeScheduleTarget, () => void>();

  /**
   * Makes `options` the client schedule on `targets` and every target attached later, replacing the previous one.
   * Validates first, so an invalid interval touches nothing.
   *
   * @returns A disposer that stops this schedule everywhere; it does nothing once a later call replaced it.
   */
  set(options: ConcordPurgeScheduleOptions | undefined, targets: Iterable<PurgeScheduleTarget>): () => void {
    purgeIntervalMs(options);
    this.clear();
    const mine = {};
    this.latest = mine;
    this.options = { ...options };
    for (const target of targets) this.attach(target);
    return () => {
      if (this.latest === mine) this.clear();
    };
  }

  /** Schedules on `target` when a client schedule is active. */
  attach(target: PurgeScheduleTarget): void {
    if (this.latest === undefined) return;
    this.stops.get(target)?.();
    this.stops.set(target, target.schedulePurge(this.options));
  }

  /** Stops and forgets one target, such as an engine that left its community. */
  detach(target: PurgeScheduleTarget): void {
    this.stops.get(target)?.();
    this.stops.delete(target);
  }

  /** Forgets every attached target, whose engines are being disposed, and keeps the active options. */
  detachAll(): void {
    this.stops.clear();
  }

  /** Stops every attached schedule and forgets the options. */
  clear(): void {
    for (const stop of this.stops.values()) stop();
    this.stops.clear();
    this.latest = undefined;
    this.options = undefined;
  }
}

/** The expired-Chat purge and the CORD-08 §4 timer change of one community. */
export class CommunityExpiration {
  private readonly status = new BehaviorSubject<ConcordExpirationStatus>({ running: false, failures: [] });
  /** A full successful sweep clears the preceding sweep failure. */
  readonly status$: Observable<ConcordExpirationStatus> = this.status.asObservable();
  private running?: Promise<number>;
  private schedules = 0;
  private activeSchedule = 0;
  /** Arms a fresh sweep of the active schedule; set by {@link CommunityExpiration.schedule}. */
  private sweepNow?: () => void;
  private disposed = false;

  constructor(private readonly host: CommunityExpirationOptions) {}
  /** Terminal teardown; already submitted storage operations may settle without changing this owner's status. */
  dispose(): void {
    this.disposed = true;
    this.activeSchedule = 0;
    this.sweepNow = undefined;
    this.host.duties.reevaluate();
    this.status.complete();
  }

  /** Sweep at the duty clock and return the number of removed envelopes. */
  purge(alive?: () => boolean): Promise<number> {
    return this.sweepExpired(this.host.duties.clock.now() / 1000, alive);
  }

  /**
   * Remove owned Chat envelopes whose signed rumor is expired at `now` (Unix seconds).
   * Calls share one sweep. A sweep visits the initial insertion boundary per partition; newer arrivals
   * belong to a future sweep. Once stopped, no new batch starts; a submitted batch may still settle.
   */
  sweepExpired(now: number, alive: () => boolean = () => true): Promise<number> {
    if (this.disposed || this.host.duties.disposed) return Promise.resolve(0);
    if (!Number.isFinite(now) || now < 0 || now > Number.MAX_SAFE_INTEGER) {
      return Promise.reject(new RangeError("Invalid expiry sweep clock"));
    }
    if (!this.running) {
      this.status.next({ ...this.status.value, running: true });
      this.running = this.sweep(Math.floor(now), () => alive() && !this.disposed && !this.host.duties.disposed).finally(
        () => {
          this.running = undefined;
          if (!this.disposed) this.status.next({ ...this.status.value, running: false });
        },
      );
    }
    return this.running;
  }

  /**
   * Opts in to a periodic purge (CORD-08 §3, D-09..D-12): one sweep at once, another when the engine reaches `live` (see
   * {@link CommunityExpiration.live}), then one per interval, as a chain of one-shot duties in the `expiration-purge`
   * slot of the community's duty scope. The next tick is armed only after a
   * sweep ends, so sweeps never overlap. A failed sweep is reported as `expiration-purge` and the next tick retries. A
   * second call replaces the active schedule, and the earlier disposer then does nothing. Once the engine is disposed or
   * dissolved the duty scope refuses the tick, so a call arms nothing and its disposer does nothing.
   *
   * @returns A disposer that stops this schedule.
   * @throws TypeError or RangeError for an invalid interval, before anything is armed.
   */
  schedule(options?: ConcordPurgeScheduleOptions): () => void {
    const interval = purgeIntervalMs(options);
    const host = this.host;
    const id = ++this.schedules;
    this.activeSchedule = id;
    let tick = 0;
    const arm = (delayMs: number, fresh = false): void => {
      host.duties.request({
        key: `expiration-purge:${id}:${tick++}`,
        slot: "expiration-purge",
        stage: "expiration-purge",
        // The default publication semantics stay on, so dissolution cancels and refuses the schedule (D-10).
        delayMs,
        maxAttempts: 1,
        eligible: () => !this.disposed && this.activeSchedule === id && !host.duties.disposed,
        run: async (context) => {
          try {
            // A fresh sweep waits out one that began earlier, which may have seen fewer channels, then runs its own
            // only if no disposer, replacement or dissolution stopped the schedule during the wait.
            if (fresh) await this.running?.catch(() => {});
            if (!context.alive()) return;
            await this.purge(() => context.alive());
          } catch (error) {
            host.diagnostics.report({ stage: "expiration-purge", error });
          }
          if (context.alive()) arm(interval);
        },
      });
    };
    this.sweepNow = () => {
      if (this.activeSchedule === id) arm(0, true);
    };
    arm(0);
    return () => {
      if (this.activeSchedule !== id) return;
      this.activeSchedule = 0;
      host.duties.reevaluate();
    };
  }

  /**
   * Tells an active schedule that the engine reached `live`: its first sweep may have run before sync folded any
   * channel, so a fresh sweep is armed at once in place of the pending tick, and the interval restarts after it.
   */
  live(): void {
    this.sweepNow?.();
  }

  /**
   * Sets the community Chat timer through the metadata edit, then announces it with a timer notice in each readable
   * channel while the actor holds MANAGE_METADATA (CORD-08 §4).
   */
  async announceTimer(
    seconds: number,
    options?: import("../runtime/write-operation.ts").ConcordWriteOptions,
  ): Promise<void> {
    const operation = WriteOperation.from(options);
    operation.check();
    const host = this.host;
    if (seconds !== 0 && messageExpiration(seconds) !== seconds) throw new Error("Invalid message expiration");
    await host.editions.editMetadata({ message_expiration: seconds }, operation);
    const held = host.authority.current;
    for (const { channel_id: id } of held.state.channels) {
      if (!host.editions.canDo(PERM.MANAGE_METADATA)) break;
      const view = host.authority.current;
      if (!sameActionCoordinate(held.material, view.material)) break;
      const channel = view.state.channels.find(({ channel_id }) => channel_id === id);
      if (!channel || channel.deleted || (channel.private && !hasChannelKey(view.material, id))) continue;
      const notice = {
        kind: TIMER_NOTICE_KIND,
        created_at: Math.floor(host.duties.clock.now() / 1000),
        content: "",
        tags: [["timer", String(seconds)]],
      };
      const epoch = view.planes.channelEpochs.get(id) ?? view.material.root_epoch;
      if (
        view.state.everyone && !host.canPublishNotice?.(id, {
          ...notice,
          tags: [...notice.tags, ["channel", id], ["epoch", String(epoch)]],
        })
      ) continue;
      await host.messaging.sendEvent(id, notice, {
        operation,
        assertCurrent: () => {
          if (
            !sameActionCoordinate(held.material, host.authority.current.material) ||
            !host.editions.canDo(PERM.MANAGE_METADATA)
          ) throw new Error("expiration timer notice authority changed");
        },
      });
    }
  }

  private names(view: ConcordCommunityView): string[] {
    const held = new Set([
      ...view.material.channels.map(({ id }) => id),
      ...(view.material.private_history ?? []).map(({ channel_id }) => channel_id),
    ]);
    return [
      CHANNELS_PARTITION,
      ...view.state.channels
        .filter(({ channel_id, deleted }) => !deleted && held.has(channel_id))
        .map(({ channel_id }) => channelPartition(channel_id)),
    ];
  }

  private async sweep(now: number, alive: () => boolean): Promise<number> {
    const host = this.host;
    const failures: { partition?: string; error: unknown }[] = [];
    let removed = 0;
    let interrupted = false;
    if (!alive()) return removed;
    const initial = host.authority.current;
    try {
      for (const name of this.names(initial)) {
        if (!alive()) break;
        try {
          const eligible = () => {
            const { state, material } = host.authority.current;
            if (state.dissolved || !alive() || !sameActionCoordinate(initial.material, material)) {
              interrupted = true;
              return false;
            }
            if (name === CHANNELS_PARTITION) return true;
            const parsed = parsePartition(name);
            const id = parsed?.type === "channel" ? parsed.channelId : "";
            const present = state.channels.some(({ channel_id, deleted }) => channel_id === id && !deleted) &&
              (hasChannelKey(material, id) || material.private_history?.some(({ channel_id }) => channel_id === id));
            if (!present) interrupted = true;
            return present;
          };
          if (!eligible()) continue;
          const generation = await host.store.partitionState(name, { priority: "background" });
          if (!eligible() || generation?.state !== "open") continue;
          const lease = { partition: name, generation: generation.generation };
          let cursor: string | undefined;
          do {
            if (!eligible()) break;
            // Reconcile our own deletes without restarting the ordered scan or expanding its insertion boundary.
            const page = await host.store.envelopes(
              { order: "expiry", expiresBy: now },
              { ...lease, planeType: "channel" },
              { limit: sweepBatch, cursor, consistency: "reconcile" },
              { priority: "background" },
            );
            if (!eligible()) break;
            cursor = page.cursor;
            // The index is candidate evidence only; neither a wrap's relay hint nor a mutable timer is authority.
            const ids = page.rows.filter(({ rumor }) => isRumorExpired(rumor, now)).map(({ wrapId }) => wrapId);
            if (ids.length) removed += await host.store.remove(ids, lease, { priority: "background" });
            if (!eligible()) break;
          } while (cursor);
        } catch (error) {
          // Closing/erased/reopened generations own their cleanup; never reacquire a lease to finish this sweep.
          if (alive() && !(error instanceof StalePartitionLeaseError)) {
            failures.push({ partition: name, error });
          } else interrupted = true;
        }
        if (!alive()) break;
      }
    } catch (error) {
      if (alive()) failures.push({ error });
    }
    if (!sameActionCoordinate(initial.material, host.authority.current.material)) interrupted = true;
    if (alive()) {
      const current = interrupted
        ? [
          ...this.status.value.failures.filter((prior) => !failures.some((next) => next.partition === prior.partition)),
          ...failures,
        ]
        : failures;
      this.status.next({ running: true, failures: current });
      if (failures.length) throw new AggregateError(failures.map(({ error }) => error), "Expiration sweep failed");
    }
    return removed;
  }
}
