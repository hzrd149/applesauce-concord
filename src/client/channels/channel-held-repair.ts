import type { EnvelopeScope, EnvelopeSourceAdmission, PartitionLease } from "../storage/envelopes/database.ts";
import { type ChannelAccessDatabase, type Mark, mark, PAGE } from "./channel-access-scope.ts";
import type { ChannelVisibilityClock } from "./channel-visibility-clock.ts";
import { chatAuthorBanned, chatExpired, chatTooEarly } from "../../helpers/channel-chat.ts";
import { projectSources, sourceAdmission } from "../storage/envelopes/projection.ts";
import { type ChannelVisibilityPolicy, chatVerdict } from "./channel-visibility.ts";

/** What {@link ChannelHeldRepair} reads, rewrites and schedules deadlines with. */
export interface ChannelHeldRepairOptions {
  readonly database: Pick<ChannelAccessDatabase, "envelopes" | "transition">;
  /** Held rows' promotion and expiry deadlines. */
  readonly clock: Pick<ChannelVisibilityClock, "schedule" | "expiry">;
  readonly now: () => number;
}

/**
 * Re-judges one channel's held rows under a policy: promotes held sources the policy now lets stand, hides those it
 * discards, drops expired holds, and schedules the remaining rows' promotion and expiry deadlines.
 */
export class ChannelHeldRepair {
  /** @param options What repair reads, rewrites and schedules deadlines with. */
  constructor(private readonly options: ChannelHeldRepairOptions) {}

  /** Repair every held row in `target`, stopping as soon as `current` turns false. */
  async repair(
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
        const promotions: EnvelopeSourceAdmission[] = [];
        const discard = (policy.settled && chatAuthorBanned(row, policy.judgment)) || chatTooEarly(row, now);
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
}

/** Whether a held source may be promoted on this verdict. */
export function canPromoteHeld(
  source: EnvelopeSourceAdmission,
  policy: ChannelVisibilityPolicy,
  verdict: ReturnType<typeof chatVerdict>,
): boolean {
  // First admission uses the currently held positive evidence, just like a direct arrival. A source that
  // was already taken back must not undo that settled judgment on provisional authority.
  return verdict === "standing" && (policy.settled || !source.admittedHistory);
}
