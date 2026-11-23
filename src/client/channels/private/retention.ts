import type { Observable, Subscription } from "rxjs";
import { isRumorExpired } from "../../../helpers/expiration.ts";
import type { ChannelChatReadKey } from "../writer-chat.ts";
import type { EnvelopeSource } from "../../storage/envelopes/database.ts";
import { sourceKey } from "../../storage/envelopes/evidence.ts";
import type { ConcordEnvelopePartition } from "../../storage/envelopes/store.ts";
import { projectSources } from "../channel-visibility.ts";
import type { PrivateChannelJobs } from "./jobs.ts";
import type { PrivateChannelState } from "./state.ts";

/** What a {@link PrivateChannelRetention} reads and reports through. */
export interface PrivateChannelRetentionOptions {
  /** The generation partition plain holds and expirations live in. */
  readonly partition: Pick<ConcordEnvelopePartition, "envelopes" | "remove" | "transition">;
  /** The engine's lifecycle flags and accepted key; a promotion is discarded when any of them moved. */
  readonly state: Readonly<
    Pick<PrivateChannelState, "started" | "leaseRevision" | "historical" | "activeChannelKey" | "readable">
  >;
  /** Plain retention runs only for a channel without writer policy; the policy's ChannelAccess owns retention there. */
  readonly enabled: boolean;
  /** A live `bans` stream was supplied, so pending history promotion waits for a settled ban snapshot. */
  readonly gated: boolean;
  /** Resolves one exact, still-readable source. */
  readonly readCapability: (source: EnvelopeSource) => ChannelChatReadKey | undefined;
  /** Tracks retention passes so drain() awaits them. */
  readonly jobs: Pick<PrivateChannelJobs, "track">;
  /** Report a non-fatal background failure. */
  readonly failed: (cause: unknown) => void;
}

/**
 * Plain (no writer policy) ban retention for one private channel: the current and settled ban snapshots, expiration of
 * durable evidence, erasure of holds by settled bans and silent clock promotion of holds that became due.
 */
export class PrivateChannelRetention {
  private current: ReadonlySet<string> = new Set();
  private settled?: ReadonlySet<string>;
  private banSub?: Subscription;
  private settledBanSub?: Subscription;
  private effects?: Promise<void>;
  private dirty = false;
  private timer?: ReturnType<typeof setTimeout>;

  /** @param options What retention reads and reports through. */
  constructor(private readonly options: PrivateChannelRetentionOptions) {}

  /** The current display bans. */
  get bans(): ReadonlySet<string> {
    return this.current;
  }

  /** The settled ban decisions, or undefined while unsettled. */
  get settledBans(): ReadonlySet<string> | undefined {
    return this.settled;
  }

  /** A live `bans` stream was supplied, so promotion waits for a settled snapshot. */
  get gated(): boolean {
    return this.options.gated;
  }

  /** Whether `author` is banned by the current or settled snapshot. */
  banned(author: string): boolean {
    return this.current.has(author) || this.settled?.has(author) === true;
  }

  /**
   * Follow the ban streams; each change re-runs retention. Does nothing for a channel with writer policy.
   *
   * @param bans The current display bans.
   * @param settledBans The settled ban decisions.
   */
  watch(bans: Observable<ReadonlySet<string>>, settledBans?: Observable<ReadonlySet<string> | undefined>): void {
    if (!this.options.enabled) return;
    this.banSub = bans.subscribe((next) => {
      this.current = next;
      this.refresh();
    });
    this.settledBanSub = settledBans?.subscribe((next) => {
      this.settled = next;
      this.refresh();
    });
  }

  /** Stop following the ban streams. */
  unsubscribe(): void {
    this.banSub?.unsubscribe();
    this.settledBanSub?.unsubscribe();
  }

  /** Cancel a scheduled promotion pass. */
  cancelTimer(): void {
    if (this.timer !== undefined) clearTimeout(this.timer);
  }

  /** Plain channels still need silent clock promotion and expiration of durable evidence. */
  refresh(): void {
    const { partition, state } = this.options;
    if (!state.started || !state.readable() || !this.options.enabled) return;
    this.dirty = true;
    if (this.effects) return;
    const job = this.options.jobs.track((async () => {
      while (this.dirty && state.readable()) {
        this.dirty = false;
        let next = Infinity;
        const now = Date.now();
        const expired = await partition.envelopes(
          { expiresBy: Math.floor(now / 1000) },
          { limit: 64 },
          { planeType: "channel" },
          { priority: "history" },
        );
        if (!state.readable()) return;
        if (expired.rows.length) {
          await partition.remove(
            expired.rows.filter(({ rumor }) => isRumorExpired(rumor, now / 1000)).map(({ wrapId }) => wrapId),
            { priority: "history" },
          );
        }
        const held = await partition.envelopes({}, { limit: 500 }, { planeType: "channel", disposition: "held" }, {
          priority: "history",
        });
        if (!state.readable()) return;
        const settledBans = this.settled;
        const promotionSettled = !this.options.gated || settledBans !== undefined;
        const bannedHolds = held.rows.filter(({ author }) => settledBans?.has(author)).slice(0, 64);
        if (bannedHolds.length) {
          await partition.transition({
            remove: bannedHolds.map(({ wrapId }) => wrapId),
            expectedPartitionRevision: held.revision,
          }, {
            priority: "history",
            stillCurrent: () => state.readable() && this.settled === settledBans,
          });
        }
        const promote = held.rows.flatMap((row) => {
          if (
            !promotionSettled || this.current.has(row.author) || settledBans?.has(row.author) ||
            isRumorExpired(row.rumor, now / 1000)
          ) {
            return [];
          }
          const permitted = row.sources.filter((origin) => {
            const read = this.options.readCapability(origin);
            return read && row.ms < (read.beforeMs ?? Infinity);
          });
          if (!permitted.length) return [];
          if (row.ms > now) {
            next = Math.min(next, row.ms);
            return [];
          }
          return [{
            wrapId: row.wrapId,
            expectedRevision: row.projection.judgmentRevision,
            expectedSourceRevision: row.sourceRevision,
            projection: projectSources(
              row,
              permitted.map((source) => ({
                sourceKey: sourceKey(source),
                disposition: "history",
                admittedHistory: true,
                silent: true,
              })),
            ),
          }];
        });
        if (promote.length) {
          const revision = state.leaseRevision;
          const historical = state.historical;
          const channel = state.activeChannelKey;
          const bans = this.current;
          await partition.transition({ mark: promote.slice(0, 64) }, {
            priority: "history",
            stillCurrent: () =>
              state.readable() && revision === state.leaseRevision && historical === state.historical &&
              state.activeChannelKey === channel && this.current === bans &&
              this.settled === settledBans,
          });
        }
        if (this.timer !== undefined) clearTimeout(this.timer);
        this.timer = undefined;
        if (state.readable() && Number.isFinite(next)) {
          this.timer = setTimeout(() => {
            this.timer = undefined;
            this.refresh();
          }, Math.max(1, next - Date.now()));
        }
      }
    })());
    this.effects = job;
    void job.catch((error) => this.options.failed(error)).finally(() => {
      this.effects = undefined;
      if (this.dirty) this.refresh();
    });
  }
}
