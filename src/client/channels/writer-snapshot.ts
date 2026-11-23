import { hexToBytes } from "@noble/hashes/utils.js";
import type { ChannelDelivery } from "../../helpers/channel-access.ts";
import { channelRestrictionRequired } from "../../helpers/channel-permissions.ts";
import { channelAccessGroupKey } from "../../helpers/crypto.ts";
import type { ConcordKeys } from "../../helpers/keys.ts";
import { resolveStanding } from "../../helpers/permissions.ts";
import type { ConcordPlaneSyncCoverage, JoinMaterial } from "../../types.ts";
import type { ValueStream } from "../runtime/value-stream.ts";
import type { MembershipProjections } from "../state/membership-projections.ts";
import { controlPairScope } from "../sync/historical.ts";
import { sameMaterialCoordinate } from "../sync/root-coordinate.ts";
import type { ChannelAccessPlane } from "./access-delivery.ts";
import type { PrivateChannelHost } from "./private-channel-host.ts";
import { type WriterBackstopSnapshot, writerClosingStops } from "./writer-backstop.ts";
import type { WriterCapabilityStore } from "./writer-capabilities.ts";
import type { WriterPolicy } from "./writer-policy.ts";
import type { WriterRuntime, WriterWork } from "./writer-work.ts";

/**
 * @param material The committed material.
 * @param channelId The channel id.
 * @returns The channel's Access plane at `material`'s root.
 */
export function channelAccessPlane(material: JoinMaterial, channelId: string): ChannelAccessPlane {
  return { channelId, root: hexToBytes(material.community_root), rootEpoch: material.root_epoch };
}

/**
 * Bounded, shared Access evidence: the verified deliveries seen per Access address (truncated past 1024, which makes
 * that address's evidence incomplete), and the members a delivery ever showed as a channel's writers. Removal of a
 * private channel does not delete it.
 */
export class ChannelAccessEvidence {
  readonly #deliveries = new Map<string, Map<string, ChannelDelivery>>();
  readonly #truncated = new Set<string>();
  readonly #priorWriters = new Map<string, Set<string>>();

  /**
   * Record a verified delivery seen at an Access address.
   *
   * @param address The Access address.
   * @param delivery The opened delivery.
   */
  record(address: string, delivery: ChannelDelivery): void {
    const evidence = this.#deliveries.get(address) ?? new Map<string, ChannelDelivery>();
    if (evidence.has(delivery.source.rumor.id)) return;
    evidence.set(delivery.source.rumor.id, delivery);
    if (evidence.size > 1024) {
      evidence.delete(evidence.keys().next().value!);
      this.#truncated.add(address);
    }
    this.#deliveries.set(address, evidence);
  }

  /**
   * @param address The Access address.
   * @returns The retained deliveries, oldest first.
   */
  deliveries(address: string): ChannelDelivery[] {
    return [...(this.#deliveries.get(address)?.values() ?? [])];
  }

  /**
   * @param address The Access address.
   * @returns Whether older deliveries at the address were dropped.
   */
  truncated(address: string): boolean {
    return this.#truncated.has(address);
  }

  /**
   * @param channelId The channel id.
   * @returns Every member a delivery has shown as one of the channel's writers.
   */
  priorWriters(channelId: string): ReadonlySet<string> | undefined {
    return this.#priorWriters.get(channelId);
  }

  /**
   * Remember members a delivery showed as one of the channel's writers.
   *
   * @param channelId The channel id.
   * @param writers The served writers.
   */
  notePriorWriters(channelId: string, writers: Iterable<string>): void {
    const held = this.#priorWriters.get(channelId) ?? new Set<string>();
    for (const member of writers) held.add(member);
    this.#priorWriters.set(channelId, held);
  }
}

/**
 * Inputs a {@link WriterSnapshots} reads live. The snapshot assembles every fact a backstop decision rests on, so it
 * reads the accepted coordinate, keys and coverage, membership, the posting policy, held capabilities, Access evidence
 * and the private engines' known writer posts.
 */
export interface WriterSnapshotsOptions {
  /** Who acts, committed material and the accepted authority view. */
  readonly runtime: Pick<WriterRuntime, "self" | "material" | "authority">;
  /** The current composed keys. */
  keys(): ConcordKeys;
  /** Per-author current-lane sync coverage. */
  readonly coverage: ValueStream<ReadonlyMap<string, ConcordPlaneSyncCoverage>>;
  /** Membership, departures and whether the writer Guestbook read is complete. */
  readonly membership: Pick<MembershipProjections, "current">;
  /** The writers' shared lifecycle. */
  readonly work: Pick<WriterWork, "disposed" | "sealed">;
  readonly policy: Pick<WriterPolicy, "writerPolicy">;
  /** Held posting material and certifiers; records posting eligibility. */
  readonly capabilities: Pick<
    WriterCapabilityStore,
    "holdsPosting" | "holdsCertifier" | "noteEligibility" | "eligibleSince"
  >;
  readonly evidence: Pick<ChannelAccessEvidence, "deliveries" | "truncated" | "priorWriters">;
  /** Private engines report the writer posts they know, which close an ending writer window. */
  readonly privateChannels: Pick<PrivateChannelHost, "get">;
}

/** Projects the evidence a channel's writer backstop decides from (CORD-03 §1 writer ledgers). */
export class WriterSnapshots {
  /** @param options The live inputs. */
  constructor(private readonly options: WriterSnapshotsOptions) {}

  /**
   * Project the channel's backstop evidence. Not a pure read: as a pre-existing side effect it records this member's
   * posting eligibility in the capability store (first eligible sighting, cleared once ineligible).
   *
   * @param channelId The channel id.
   * @param completeRead Whether a complete authority reread just settled, standing in for current coverage.
   * @returns The snapshot, or nothing while the channel's writer policy is not judgeable at the accepted coordinate.
   */
  writerBackstopSnapshot(channelId: string, completeRead = false): WriterBackstopSnapshot | undefined {
    const { capabilities, evidence } = this.options;
    const pubkey = this.options.runtime.self;
    if (this.options.work.disposed || this.options.work.sealed) return;
    const state = this.options.runtime.authority.view$.value.state;
    const material = () => this.options.runtime.material.value;
    if (!state.everyone || !sameMaterialCoordinate(state.material, material())) return;
    const verification = state.controlVerification;
    const channel = state.channels.find((entry) => entry.channel_id === channelId);
    if (!channel || !verification || verification.incomplete || verification.suspended.size > 0) return;
    const scope = state.channelSync?.get(channelId) ?? channelId;
    if (state.suspendedChannelPolicy?.has(channelId) || state.suspendedChannelPolicy?.has(scope)) return;
    const policy = this.options.policy.writerPolicy(channelId);
    if (!policy) return;
    const restricted = channelRestrictionRequired(
      BigInt(state.everyone.permissions),
      scope,
      state.channelOverwrites?.get(scope) ?? [],
    );
    if (restricted === undefined) return;
    const ledger = verification.writerLedgers?.get(channelId);
    const active = ledger?.activeWriter;
    const keys = new Set([
      pubkey,
      material().owner,
      ...state.members,
      ...state.grants.keys(),
      ...state.banlist,
      ...evidence.priorWriters(channelId) ?? [],
      ...(active ? [active.by] : []),
    ]);
    for (const member of this.options.membership.current.departures.keys()) keys.add(member);
    const roleLookup = new Map(state.roles.map((role) => [role.role_id, role]));
    const members = new Map([...keys].map((member) => {
      const standing = resolveStanding(member, material().owner, roleLookup, state.grants);
      const departures = policy.judgment.departures(member);
      return [member, {
        present: policy.judgment.isMember(member),
        manager: policy.judgment.manages(member),
        poster: policy.judgment.canSend(member, 9),
        rank: standing.rank ?? null,
        banned: policy.judgment.isBanned(member),
        owner: member === material().owner,
        wasWriter: evidence.priorWriters(channelId)?.has(member),
        kicked: !!active &&
          departures.some((entry) => entry.kickedAt !== undefined && (entry.to ?? Infinity) > active.at),
      }] as const;
    }));
    const access = channelAccessGroupKey(
      hexToBytes(material().community_root),
      hexToBytes(channelId),
      material().root_epoch,
    );
    const hasCurrentCoverage = (author: string) => {
      const coverage = this.options.coverage.value.get(author);
      return coverage?.state === "complete" && coverage.lane === "current" &&
        coverage.epoch === material().root_epoch;
    };
    const closeStops = ledger
      ? writerClosingStops(ledger, policy.judgment.departures, [
        ...(this.options.privateChannels.get(channelId)?.knownWriterPosts() ?? []),
      ])
      : undefined;
    // Side effect inside this projection: eligibility is recorded whenever a snapshot is taken.
    capabilities.noteEligibility(channelId, !!(members.get(pubkey)?.poster && members.get(pubkey)?.present));
    return {
      communityId: material().community_id,
      channelId,
      rootEpoch: material().root_epoch,
      rootAddress: controlPairScope(material()),
      ledger,
      restricted,
      actor: pubkey,
      members,
      complete: {
        control: completeRead || hasCurrentCoverage(this.options.keys().control.pk),
        memberlist: this.options.membership.current.writerComplete &&
          (completeRead || hasCurrentCoverage(this.options.keys().guestbook.pk)),
        access: !evidence.truncated(access.pk) &&
          (completeRead || hasCurrentCoverage(access.pk)),
      },
      deliveries: evidence.deliveries(access.pk),
      hasWriter: !!active && capabilities.holdsPosting(channelId, active.epoch),
      hasCertifier: !!active && capabilities.holdsCertifier(channelId, active.epoch),
      closeStops,
      eligibleSinceMs: capabilities.eligibleSince(channelId),
    };
  }
}
