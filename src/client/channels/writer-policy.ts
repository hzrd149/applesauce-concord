import { channelRestrictionRequired } from "../../helpers/channel-permissions.ts";
import { activeMemberTimeout } from "../../helpers/guestbook-policy.ts";
import { communityChannelPermissions, refoundAuthority } from "../../helpers/permissions.ts";
import { type JoinMaterial, PERM } from "../../types.ts";
import type { ValueStream } from "../runtime/value-stream.ts";
import type { ConcordCommunityView } from "../state/authority.ts";
import type { MembershipProjections } from "../state/membership-projections.ts";
import { retiredPublicRoots } from "../sync/historical-plane-index.ts";
import type { ChannelChatJudgment, ChannelPostingLedger } from "../../helpers/channel-chat.ts";

/** A channel's Roles v2 posting ledger and the judgment a Chat author is held to under it. */
export interface ChannelWriterPolicy {
  /** The accepted writer ledger; `"unavailable"` while the channel needs one that is not accepted. */
  readonly ledger: ChannelPostingLedger;
  /** Membership, standing and permission predicates at the accepted coordinate. */
  readonly judgment: ChannelChatJudgment;
}

/** Inputs a {@link WriterPolicy} reads live. */
export interface WriterPolicyOptions {
  /** The accepted authority view; its state judges posting. */
  readonly view: ValueStream<Pick<ConcordCommunityView, "state">>;
  /** Committed material: the root coordinate and its retired public roots. */
  readonly material: ValueStream<JoinMaterial>;
  /** Posting members and departures from the Guestbook projection. */
  readonly membership: Pick<MembershipProjections, "current">;
}

/** Judges Roles v2 posting in a channel (CORD-03 §1) from accepted Control state, material and membership. */
export class WriterPolicy {
  /** @param options The live inputs. */
  constructor(private readonly options: WriterPolicyOptions) {}

  /**
   * @param channelId The channel id.
   * @returns The channel's writer ledger and posting judgment, or nothing before Roles v2 (no `@everyone`).
   */
  writerPolicy(channelId: string): ChannelWriterPolicy | undefined {
    const state = this.options.view.value.state;
    const material = this.options.material.value;
    if (!state.everyone) return;
    const scope = state.channelSync?.get(channelId) ?? channelId;
    const needsWriter = state.suspendedChannelPolicy?.has(scope) || state.suspendedChannelPolicy?.has(channelId)
      ? undefined
      : channelRestrictionRequired(
        BigInt(state.everyone.permissions),
        scope,
        state.channelOverwrites?.get(scope) ?? [],
      );
    const known = state.controlVerification?.writerLedgers?.get(channelId);
    const ledger = needsWriter === undefined || (!known && needsWriter) ? "unavailable" : known;
    const isBanned = (member: string) => state.banlist.has(member);
    const nowMs = Date.now();
    const departures = this.options.membership.current.departures;
    return {
      ledger,
      judgment: {
        communityId: material.community_id,
        owner: material.owner,
        nowMs,
        rootEpoch: material.root_epoch,
        rootCutoverMs: (epoch) => {
          const retired = retiredPublicRoots(this.options.material.value).find((root) => root.epoch === epoch)
            ?.retired_at;
          return retired === undefined ? undefined : (retired + 1) * 1000;
        },
        ledger,
        isBanned,
        isMember: (member) =>
          member === this.options.material.value.owner ||
          this.options.membership.current.postingMembers.has(member),
        manages: (member) => refoundAuthority(state, PERM.MANAGE_CHANNELS)(member),
        canSend: (member, kind) => {
          if (kind === 5) return !isBanned(member);
          if (activeMemberTimeout(state, member, Math.floor(nowMs / 1000))) return false;
          const permissions = communityChannelPermissions(state, channelId, member);
          const bit = kind === 7
            ? PERM.ADD_REACTIONS
            : kind === 1111
            ? PERM.SEND_IN_THREADS
            : kind === 23313 || kind === 23314
            ? PERM.CONNECT
            : PERM.SEND_MESSAGES;
          return permissions !== undefined && (permissions & (PERM.VIEW_CHANNEL | bit)) === (PERM.VIEW_CHANNEL | bit);
        },
        departures: (member) => departures.get(member) ?? [],
      },
    };
  }
}
