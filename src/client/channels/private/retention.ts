import { isRumorExpired } from "../../../helpers/expiration.ts";
import type { ChannelChatReadKey } from "../../../helpers/channel-chat.ts";
import type { EnvelopeSource } from "../../storage/envelopes/database.ts";
import { sourceKey } from "../../storage/envelopes/evidence.ts";
import type { ConcordEnvelopePartition } from "../../storage/envelopes/store.ts";
import { projectSources } from "../../storage/envelopes/projection.ts";
import type { PrivateChannelBans } from "./bans.ts";
import type { PrivateChannelJobs } from "./jobs.ts";
import type { PrivateChannelScope } from "./scope.ts";
import type { PrivateChannelState } from "./state.ts";

/** What a {@link PrivateChannelRetention} reads and reports through. */
export interface PrivateChannelRetentionOptions extends Pick<PrivateChannelScope, "failed"> {
  /** The generation partition plain holds and expirations live in. */
  readonly partition: Pick<ConcordEnvelopePartition, "envelopes" | "remove" | "transition">;
  /** The engine's lifecycle flags and accepted key; a promotion is discarded when any of them moved. */
  readonly state: Readonly<
    Pick<PrivateChannelState, "started" | "leaseRevision" | "historical" | "activeChannelKey" | "readable">
  >;
  /** Plain retention runs only for a channel without writer policy; the policy's ChannelAccess owns retention there. */
  readonly enabled: boolean;
  /** The ban snapshots holds are erased and promoted against. */
  readonly bans: Pick<PrivateChannelBans, "bans" | "settledBans" | "gated">;
  /** Resolves one exact, still-readable source. */
  readonly keys: { readCapability(source: EnvelopeSource): ChannelChatReadKey | undefined };
  /** Tracks retention passes so drain() awaits them. */
  readonly jobs: Pick<PrivateChannelJobs, "track">;
}

/**
 * Plain (no writer policy) ban retention for one private channel: expiration of durable evidence, erasure of holds by
 * settled bans and silent clock promotion of holds that became due.
 */
export class PrivateChannelRetention {
  private effects?: Promise<void>;
  private dirty = false;
  private timer?: ReturnType<typeof setTimeout>;

  /** @param options What retention reads and reports through. */
  constructor(private readonly options: PrivateChannelRetentionOptions) {}

  /** Cancel a scheduled promotion pass. */
  cancelTimer(): void {
    if (this.timer !== undefined) clearTimeout(this.timer);
  }

  /** Plain channels still need silent clock promotion and expiration of durable evidence. */
  refresh(): void {
    const { partition, state, bans: snapshots } = this.options;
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
        const settledBans = snapshots.settledBans;
        const promotionSettled = !snapshots.gated || settledBans !== undefined;
        const bannedHolds = held.rows.filter(({ author }) => settledBans?.has(author)).slice(0, 64);
        if (bannedHolds.length) {
          await partition.transition({
            remove: bannedHolds.map(({ wrapId }) => wrapId),
            expectedPartitionRevision: held.revision,
          }, {
            priority: "history",
            stillCurrent: () => state.readable() && snapshots.settledBans === settledBans,
          });
        }
        const promote = held.rows.flatMap((row) => {
          if (
            !promotionSettled || snapshots.bans.has(row.author) || settledBans?.has(row.author) ||
            isRumorExpired(row.rumor, now / 1000)
          ) {
            return [];
          }
          const permitted = row.sources.filter((origin) => {
            const read = this.options.keys.readCapability(origin);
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
          const bans = snapshots.bans;
          await partition.transition({ mark: promote.slice(0, 64) }, {
            priority: "history",
            stillCurrent: () =>
              state.readable() && revision === state.leaseRevision && historical === state.historical &&
              state.activeChannelKey === channel && snapshots.bans === bans &&
              snapshots.settledBans === settledBans,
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
