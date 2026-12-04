// CORD-06 §3 Refounding planning: the pure checks and records a Refounding is prepared from. Nothing here reads the
// network, signs, persists or waits; the initiator calls each step at the point of preparation that needs it.
import type { NostrEvent } from "applesauce-core/helpers/event";
import { canonicalJson } from "../../helpers/community-list.ts";
import type { GroupKey } from "../../helpers/crypto.ts";
import type { ConcordKeys, RefoundingPlan } from "../../helpers/keys.ts";
import {
  channelRotationAuthority,
  communityChannelPermissions,
  isCurrentStaff,
  refoundAuthority,
  vacVerifier,
} from "../../helpers/permissions.ts";
import { parseRekeyResult } from "../../helpers/rekey.ts";
import { type ChannelKey, type CommunityState, type JoinMaterial, PERM } from "../../types.ts";
import { decodeReceivedWrap } from "../sync/receive.ts";
import { isPreparedSuccessor, type RefoundingRequest } from "./refounding-pending.ts";
import type { PendingRefoundingRecord, PendingRefoundingRefusal } from "./refounding.ts";

/** The authority citation (VAC) a rekey carries, checked with `vacVerifier`. */
export type Vac = [string, string, string];

/** The admitted shape of one Refounding: who receives the new root, who is excluded, which channels rotate with it. */
export interface RefoundingIntent {
  readonly sever?: boolean;
  readonly recipients: readonly string[];
  readonly excluded: ReadonlySet<string>;
  readonly requests: readonly { channelId: string; keep: readonly string[] }[];
}

/** The preparation a Refounding was signed against no longer holds. */
export class PreparationChangedError extends Error {
  constructor() {
    super("refounding preparation changed; operation blocked");
  }
}

/** A fresh {@link PreparationChangedError}. */
export function preparationChanged(): Error {
  return new PreparationChangedError();
}

/** A stable identity of a folded state, comparing Maps, Sets and bigints by value. */
export function stateIdentity(state: CommunityState): string {
  return JSON.stringify(
    state,
    (_key, value) =>
      value instanceof Map || value instanceof Set ? [...value] : typeof value === "bigint" ? value.toString() : value,
  );
}

/** Whether two materials name the same community root coordinate. */
export function sameCoordinate(left: JoinMaterial, right: JoinMaterial): boolean {
  const fields = ["community_id", "owner", "owner_salt", "community_root", "root_epoch", "control_pk"] as const;
  return fields.every((field) => left[field] === right[field]);
}

/** Whether two materials are identical, treating absent held roots as empty. */
export function sameMaterial(left: JoinMaterial, right: JoinMaterial): boolean {
  return canonicalJson({ ...left, held_roots: left.held_roots ?? [] }) ===
    canonicalJson({ ...right, held_roots: right.held_roots ?? [] });
}

/** The pure Refounding plan of one actor: request shaping, authority checks and the prepared record (CORD-06 §3). */
export class RefoundingPlanner {
  /** @param actor The local user who initiates every Refounding planned here. */
  constructor(
    private readonly actor: string,
    private readonly legacyRecipients: (channel: ChannelKey) => readonly string[] = () => [],
  ) {}

  /**
   * Rotate every held private channel with the root, each to the recipients entitled to it (CORD-06 §3).
   * Throws when a requested channel recipient is not entitled, or when the actor cannot keep a held channel.
   */
  bundleChannelRekeys(
    now: { keys: ConcordKeys; state: CommunityState },
    request: RefoundingRequest,
    recipients: readonly string[],
  ): RefoundingRequest {
    const actor = this.actor;
    const requested = new Map((request.channelRekeys ?? []).map(({ channelId, keep }) => [channelId, keep]));
    const bundled = now.state.channels.flatMap((channel) => {
      if (
        !channel.private || channel.deleted ||
        !now.keys.material.channels.some(({ id }) => id === channel.channel_id)
      ) return [];
      const entitled = recipients.filter((member) => this.canReceiveChannel(now.state, channel.channel_id, member));
      if ((requested.get(channel.channel_id) ?? []).some((member) => !entitled.includes(member))) {
        throw new Error("bundled private channel rotation includes an ineligible recipient");
      }
      if (!entitled.includes(actor)) {
        throw new Error("cannot safely rotate a held private channel without current access");
      }
      return [{ channelId: channel.channel_id, keep: entitled }];
    });
    return { ...request, channelRekeys: bundled };
  }

  /** The user-facing error for a stored Refounding that `refound()` refuses to finish. */
  refusalError(refusal: PendingRefoundingRefusal): Error {
    const why = refusal === "other-epoch"
      ? "pending refounding epoch does not match current material"
      : "refounding preparation changed; pending operation blocked";
    return new Error(`${why}; remove it with discardPendingRefounding()`);
  }

  /**
   * Check that the actor may run `request` over `state`, and return its admitted intent. CORD-04/CORD-06 §3: excluding
   * a target requires strict rank, not merely a permission bit.
   */
  intent(state: CommunityState, request: RefoundingRequest, recipients: readonly string[]): RefoundingIntent {
    const actor = this.actor;
    if (!refoundAuthority(state)(actor)) throw new Error("need BAN or ownership to refound");
    const requests = request.channelRekeys ?? [];
    if (requests.length && !channelRotationAuthority(state)(actor)) {
      throw new Error("need channel authority for bundled private channel rekeys");
    }
    const excluded = new Set(request.exclude ?? []);
    // CORD-04/CORD-06 §3: excluding a target requires strict rank, not merely a permission bit.
    for (const target of excluded) {
      if (!refoundAuthority(state, PERM.BAN, target)(actor)) {
        throw new Error(`cannot exclude ${target} — you do not outrank them`);
      }
      if (requests.length && !channelRotationAuthority(state, target)(actor)) {
        throw new Error(`cannot exclude ${target} from bundled channels — you do not outrank them`);
      }
    }
    if (!recipients.includes(actor)) throw new Error("refounding recipients must include self");
    return { recipients, excluded, requests, sever: request.sever === true };
  }

  /**
   * Whether `current` still authorizes the intent: refound authority, the signed citation `vac` when one was taken,
   * channel rotation authority, each bundled recipient's channel entitlement and strict rank over every excluded target.
   */
  authorizes(current: CommunityState, intent: RefoundingIntent, vac: Vac | undefined): boolean {
    const actor = this.actor;
    const { recipients, excluded, requests } = intent;
    return !(
      !refoundAuthority(current)(actor) ||
      (vac !== undefined && !vacVerifier(current, PERM.BAN)(actor, vac)) ||
      (requests.length && !channelRotationAuthority(current)(actor)) ||
      (requests.some(({ channelId, keep }) =>
        keep.some((member) =>
          !recipients.includes(member) || !this.canReceiveChannel(current, channelId, member, false)
        )
      )) ||
      [...excluded].some((target) =>
        !refoundAuthority(current, PERM.BAN, target)(actor) ||
        (requests.length && !channelRotationAuthority(current, target)(actor))
      )
    );
  }

  /** Throw unless the installed `keys` sit at the stored Refounding's prior coordinate or at its exact successor. */
  assertStoredCoordinate(stored: PendingRefoundingRecord, keys: ConcordKeys): void {
    const material = keys.material;
    const held = stored.plan.next.material.held_roots?.find((h) =>
      h.epoch === stored.priorEpoch && h.key === material.community_root
    );
    const atPrior = material.root_epoch === stored.priorEpoch && held &&
      held.control_pk === material.control_pk && held.control_root === material.control_root &&
      stored.plan.rekeyKey.pk === keys.nextBaseRekey.key.pk;
    const atNext = isPreparedSuccessor(stored, material);
    if (!atPrior && !atNext) throw new Error("pending refounding material does not match current coordinate");
    if ((stored.stage === "adopted" || stored.stage === "snapshot-attempted") && !atNext) {
      throw new Error("pending refounding adoption does not match current coordinate");
    }
  }

  /** The held channels the intent rotates, each with its recipients: the actor and the kept members, minus exclusions. */
  channelRekeys(material: JoinMaterial, intent: RefoundingIntent): { channel: ChannelKey; recipients: string[] }[] {
    const { requests, excluded } = intent;
    return requests.flatMap(({ channelId, keep }) => {
      const channel = material.channels.find((c) => c.id === channelId);
      return channel
        ? [{ channel, recipients: [...new Set([this.actor, ...keep])].filter((pk) => !excluded.has(pk)) }]
        : [];
    });
  }

  /** The durable record of a freshly signed Refounding at its first stage. */
  preparedRecord(
    material: JoinMaterial,
    plan: RefoundingPlan,
    state: CommunityState,
    intent: RefoundingIntent,
    channelIds: readonly string[],
    protocol: string[],
    fingerprint: string,
  ): PendingRefoundingRecord {
    const { recipients, excluded, requests } = intent;
    return {
      version: 1,
      communityId: material.community_id,
      priorEpoch: material.root_epoch,
      rotationId: plan.rekeyWraps[0]?.id ?? plan.compactionWraps[0]?.id ?? `epoch-${plan.newEpoch}`,
      stage: "prepared",
      plan,
      mandatoryEvidence: [],
      commonRelays: [],
      warnings: [],
      protocolRelays: protocol,
      unrekeyedMembers: requests.map(({ channelId, keep }) => ({
        channelId,
        members: [...state.members].filter((member) =>
          recipients.includes(member) && !excluded.has(member) && !state.banlist.has(member) && !keep.includes(member)
        ).sort(),
      })).filter(({ members }) => members.length > 0),
      preparation: {
        fingerprint,
        request: JSON.stringify({
          sever: intent.sever,
          recipients: [...recipients].sort(),
          excluded: [...excluded].sort(),
          channels: requests.map((c) => [c.channelId, [...new Set(c.keep)].sort()]).sort(),
        }),
        recipients: recipients.map((pubkey) => ({ pubkey, staff: isCurrentStaff(state, pubkey) })),
        excluded: [...excluded],
        channelIds: [...channelIds],
      },
    };
  }

  /**
   * Whether `member` has evidenced channel access. Fresh plans require known membership too;
   * revalidation of a captured recipient must survive the successor Guestbook awaiting its snapshot.
   */
  canReceiveChannel(state: CommunityState, channel: string, member: string, requireMember = true): boolean {
    const admitted = !requireMember || member === this.actor || member === state.material.owner ||
      state.members.has(member);
    if (!state.everyone) {
      if (state.banlist.has(member)) return false;
      const held = state.material.channels.find(({ id }) => id === channel);
      return member === state.material.owner ||
        admitted &&
          (state.roles.some((role) =>
            !role.deleted && role.scope?.channel_id === channel && state.grants.get(member)?.includes(role.role_id)
          ) || !!held && this.legacyRecipients(held).includes(member));
    }
    return admitted &&
      ((communityChannelPermissions(state, channel, member) ?? 0n) & PERM.VIEW_CHANNEL) !== 0n;
  }

  /** The citation a rekey wrap signed by the actor carries; a wrap this actor did not author changes the preparation. */
  rekeyCitation(wrap: NostrEvent, key: GroupKey | undefined): Vac | undefined {
    const decoded = key && decodeReceivedWrap(wrap, { type: "rekey", convKey: key.convKey });
    const parsed = decoded && parseRekeyResult(decoded);
    if (!parsed || parsed.kind !== "parsed" || parsed.value.rotator !== this.actor) throw preparationChanged();
    return parsed.value.vac;
  }
}
