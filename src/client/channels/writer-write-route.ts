import type { EventTemplate, Rumor } from "applesauce-core/helpers/event";
import { bytesToHex, hexToBytes, utf8ToBytes } from "@noble/hashes/utils.js";
import { sha256 } from "@noble/hashes/sha2.js";
import { canonicalJson } from "../../helpers/community-list.ts";
import { channelGroupKey, controlKeyFor } from "../../helpers/crypto.ts";
import {
  channelEpochOf,
  type ConcordKeys,
  deriveBaseKeys,
  deriveChannelKeys,
  type PlaneInfo,
  privateHistoryPlanes,
} from "../../helpers/keys.ts";
import { refoundAuthority } from "../../helpers/permissions.ts";
import { type CommunityState, type ConcordSyncPhase, type JoinMaterial, PERM } from "../../types.ts";
import type { CommunityRuntime } from "../runtime/community-runtime.ts";
import type { MaterialLedger } from "../runtime/material-ledger.ts";
import type { PlaneDraft } from "../runtime/publisher.ts";
import type { ValueStream } from "../runtime/value-stream.ts";
import type { ConcordCommunityView } from "../state/authority.ts";
import type { MembershipProjections } from "../state/membership-projections.ts";
import type { AccountCleanupCoordinator } from "../storage/cleanup-coordinator.ts";
import type { Envelope, EnvelopeSource } from "../storage/envelopes/database.ts";
import { readEnvelopeSource } from "../sync/history-evidence.ts";
import type { HistorySync } from "../sync/history-sync.ts";
import { controlPairScope, explicitAncestors } from "../sync/historical.ts";
import { sameMaterialCoordinate } from "../sync/root-coordinate.ts";
import type { ChannelAccess, ChannelVisibilityPolicy } from "./channel-access.ts";
import type { PrivateChannelHost, PrivateChannelMaterialStage } from "./private-channel-host.ts";
import {
  type ChannelChatJudgment,
  type ChannelChatReadKey,
  channelKindMoves,
  type RoutedChannelChat,
} from "./writer-chat.ts";
import type { WriterCapabilityStore } from "./writer-capabilities.ts";
import type { WriterDeliveryService } from "./writer-delivery-service.ts";
import type { ChannelWriterPolicy, WriterPolicy } from "./writer-policy.ts";
import type { WriterWork } from "./writer-work.ts";

/**
 * Proves a deletion is this member's scrub of its own historical Chat, the only Chat publication allowed after
 * Dissolution (CORD-02 §9).
 */
export type SelfDeleteProof = (info: PlaneInfo, rumor: Pick<Rumor, "kind" | "tags" | "pubkey">) => Promise<boolean>;

/** Inputs and ports a {@link WriterWriteRoute} reads live. */
export interface WriterWriteRouteOptions {
  /** The acting account's pubkey. */
  readonly pubkey: string;
  /** The current composed keys. */
  keys(): ConcordKeys;
  /** The accepted authority view. */
  readonly view: ValueStream<Pick<ConcordCommunityView, "state">>;
  /** Committed material. */
  readonly ledger: Pick<MaterialLedger<PrivateChannelMaterialStage>, "current">;
  /** The community lifecycle; a disposed community stops publication and visibility. */
  readonly lifecycle: CommunityRuntime["lifecycle"];
  /** The writers' shared lifecycle. */
  readonly work: Pick<WriterWork, "disposed" | "sealed">;
  /** The authority phase; take-backs settle only while it is live. */
  readonly authorityPhase: ValueStream<ConcordSyncPhase>;
  /** Whether the stored terminal evidence has been checked. */
  readonly terminalProved: ValueStream<boolean>;
  /** Whether accepted authority is locally durable. */
  readonly authority: { readonly hydrated: boolean };
  /** Throws once the community is dissolved or disposed, or while authority is still synchronizing. */
  assertActive(): void;
  /** Throws unless a local authority effect may run now. */
  assertEffect(): void;
  readonly policy: Pick<WriterPolicy, "writerPolicy">;
  /** Held posting material for public writer routes. */
  readonly capabilities: Pick<WriterCapabilityStore, "postingMaterial">;
  /** Replays this member's held writer delivery before a moving Chat kind is routed. */
  readonly delivery: Pick<WriterDeliveryService, "replayHeldWriterDelivery">;
  /** Routes a public Chat draft to its read or writer address. */
  readonly channelAccess: Pick<ChannelAccess, "routeWrite">;
  /** Private engines route their own Chat and resolve their own read capabilities. */
  readonly privateChannels: Pick<PrivateChannelHost, "get" | "assertPrivateWrite" | "fenced">;
  /** Public-plane retirement cutoffs and whether a sibling Control pair is still pending. */
  readonly history: Pick<HistorySync, "channelCutoffs" | "siblingPending">;
  /** Departures and their completeness from the Guestbook projection. */
  readonly membership: Pick<MembershipProjections, "current">;
  readonly cleanup: Pick<AccountCleanupCoordinator, "blocked">;
  /** Proves a deletion is a historical self-scrub. */
  readonly selfDeleteProof: SelfDeleteProof;
}

/**
 * Channel write routing and read judgment: binds outgoing Chat to its signing plane and fences publication, resolves
 * retained rows' read keys, and supplies the visibility policy channel access judges retained Chat by.
 */
export class WriterWriteRoute {
  /** @param options The live inputs and ports. */
  constructor(private readonly options: WriterWriteRouteOptions) {}

  private get material(): JoinMaterial {
    return this.options.ledger.current.material;
  }

  private get state(): CommunityState {
    return this.options.view.value.state;
  }

  private get communityId(): string {
    return this.material.community_id;
  }

  private get pubkey(): string {
    return this.options.pubkey;
  }

  private get keys(): ConcordKeys {
    return this.options.keys();
  }

  private get disposed(): boolean {
    return this.options.work.disposed;
  }

  private get sealed(): boolean {
    return this.options.work.sealed;
  }

  private get authorityStorageReady(): boolean {
    return this.options.authority.hydrated;
  }

  private get terminalProved(): boolean {
    return this.options.terminalProved.value;
  }

  private authorityPhase(): ConcordSyncPhase {
    return this.options.authorityPhase.value;
  }

  private assertAuthorityEffect(): void {
    this.options.assertEffect();
  }

  private writerPolicy(channelId: string): ChannelWriterPolicy | undefined {
    return this.options.policy.writerPolicy(channelId);
  }

  /**
   * Bind a Chat draft to its signing plane: a private engine's writer route, or the public channel's read or writer
   * address under the accepted Roles v2 ledger.
   *
   * @param channelId The channel id.
   * @param draft The Chat draft.
   * @returns The route, or nothing before Roles v2.
   */
  resolveWriteRoute(channelId: string, draft: EventTemplate): RoutedChannelChat | undefined {
    const policy = this.writerPolicy(channelId);
    if (!policy) return;
    const channel = this.state.channels.find(({ channel_id }) => channel_id === channelId);
    if (!channel) throw new Error("unknown channel");
    const privateEngine = channel.private && this.options.privateChannels.get(channelId);
    if (privateEngine) {
      const route = privateEngine.routeWriterChat(draft);
      if (!route) throw new Error("private channel posting authority or writer key is unavailable");
      return route;
    }
    const read = this.keys.channels.get(channelId);
    if (!read || channel.private) throw new Error("channel read key is unavailable");
    const route = this.options.channelAccess.routeWrite(
      channelId,
      draft,
      { address: read.pk, convKey: read.convKey, secret: read.sk, epoch: channelEpochOf(this.keys, channelId) },
      (epoch) => this.options.capabilities.postingMaterial(channelId, epoch),
    );
    if (!route) {
      throw new Error(
        channelKindMoves(draft.kind)
          ? "channel posting authority or writer key is unavailable"
          : "channel permission does not allow this action",
      );
    }
    return route;
  }

  /**
   * Channel-only publication hook. The Publisher still owns sealing, AUTH and the final dispatch point.
   *
   * @param channelId The channel id.
   * @param rumor The draft to publish.
   * @returns The write route and the check the Publisher runs again before dispatch.
   */
  async prepareWrite(
    channelId: string,
    rumor: PlaneDraft,
  ): Promise<{ route?: RoutedChannelChat; assertCurrent: () => void }> {
    const { lifecycle } = this.options;
    const read = rumor.kind === 5 ? this.keys.channels.get(channelId) : undefined;
    // CORD-02 §9: proven self-scrub is the only Chat publication allowed after Dissolution.
    const selfDelete = !!read && await this.options.selfDeleteProof({
      type: "channel",
      channelId,
      epoch: channelEpochOf(this.keys, channelId),
      readAddress: read.pk,
      convKey: read.convKey,
    }, { ...rumor, pubkey: this.pubkey });
    if (!selfDelete) this.options.assertActive();
    const material = this.material;
    if (!selfDelete && this.state.everyone) {
      this.assertAuthorityEffect();
      if (channelKindMoves(rumor.kind)) await this.options.delivery.replayHeldWriterDelivery(channelId);
      this.assertAuthorityEffect();
      if (!sameMaterialCoordinate(material, this.material)) {
        throw new Error("channel write route changed during publication");
      }
    }
    const draft = () => ({ ...rumor, created_at: rumor.created_at ?? Math.floor(Date.now() / 1000) });
    const route = !selfDelete && this.state.everyone ? this.resolveWriteRoute(channelId, draft()) : undefined;
    return {
      route,
      assertCurrent: () => {
        if (lifecycle.disposed) throw new Error("community disposed during publication");
        if (this.sealed && !selfDelete) throw new Error("community dissolved");
        if (!selfDelete) {
          this.options.assertActive();
          if (this.state.everyone) this.assertAuthorityEffect();
        }
        if (this.state.channels.find((channel) => channel.channel_id === channelId)?.private !== false) {
          this.options.privateChannels.assertPrivateWrite(channelId);
        }
        if (route) {
          const latest = this.resolveWriteRoute(channelId, draft());
          if (!latest || latest.address !== route.address || bytesToHex(latest.convKey) !== bytesToHex(route.convKey)) {
            throw new Error("channel write route changed during publication");
          }
        }
        if (!selfDelete && this.state.everyone && !route) {
          throw new Error("Roles v2 activation changed the channel write route");
        }
      },
    };
  }

  private writerTakeBackScope(): string | undefined {
    const material = this.material;
    if (
      this.disposed || this.sealed || this.authorityPhase() !== "live" ||
      this.state.controlVerification?.incomplete ||
      !sameMaterialCoordinate(this.state.material, material)
    ) return;
    if (this.options.history.siblingPending) return;
    return controlPairScope(material);
  }

  /**
   * Resolve the read key a retained row was opened with from its recorded source, if that source is still held.
   *
   * @param envelope The retained row.
   * @param source One of its recorded sources.
   * @returns The read key and its exclusive cutoff.
   */
  channelReadCapability(envelope: Envelope, source: EnvelopeSource): ChannelChatReadKey | undefined {
    const address = source.readAddress;
    const epoch = source.readEpoch;
    if (!address || epoch === undefined || !envelope.plane.channelId) return;
    const possible = envelope.partition === "channels"
      ? [this.material, ...deriveBaseKeys(this.material).archived.map(({ material }) => material)]
      : [this.material, ...explicitAncestors(this.material)];
    const material = possible.find((m) => {
      if (m.root_epoch !== source.rootEpoch) return false;
      if (envelope.partition === "channels" && source.controlAddress === undefined) {
        return source.rootId === readEnvelopeSource("channel", m.root_epoch, address).rootId &&
          channelGroupKey(hexToBytes(m.community_root), hexToBytes(envelope.plane.channelId!), m.root_epoch).pk ===
            address;
      }
      return controlPairScope(m) === source.rootId && controlKeyFor(m).pk === source.controlAddress;
    });
    if (!material) return;
    if (envelope.partition.startsWith("channel:")) {
      const resolved = this.options.privateChannels.get(envelope.plane.channelId)?.readCapability(source);
      if (resolved) return resolved;
      const archived = privateHistoryPlanes(this.material).get(address);
      if (archived?.epoch === epoch && archived.channelId === envelope.plane.channelId) {
        return { address, epoch, convKey: archived.convKey, beforeMs: archived.beforeMs };
      }
      const own = this.material.channels.find(({ id }) => id === envelope.plane.channelId);
      const current = own && deriveChannelKeys(this.material, own).planes.get(address);
      if (current?.epoch === epoch && current.type === "channel") {
        return { address, epoch, convKey: current.convKey, beforeMs: current.beforeMs };
      }
      return;
    }
    if (epoch !== material.root_epoch) return;
    const key = channelGroupKey(hexToBytes(material.community_root), hexToBytes(envelope.plane.channelId), epoch);
    if (key.pk !== address) return;
    const cutoff = this.options.history.channelCutoffs(envelope.plane.channelId).get(address)?.retiredAt;
    const publicUntil = this.state.channels.find(({ channel_id }) => channel_id === envelope.plane.channelId)
      ?.public_until;
    const beforeMs = Math.min(
      source.beforeMs ?? Infinity,
      cutoff === undefined ? Infinity : (cutoff + 1) * 1000,
      typeof publicUntil === "number" ? publicUntil : Infinity,
    );
    return { address, epoch, convKey: key.convKey, beforeMs: Number.isFinite(beforeMs) ? beforeMs : undefined };
  }

  /**
   * The visibility policy channel access judges a channel's retained Chat by.
   *
   * @param channelId The channel id.
   * @returns The policy, or nothing once the community is disposed or its cleanup blocks reads.
   */
  visibilityPolicy(channelId: string): ChannelVisibilityPolicy | undefined {
    const state = this.state;
    // CORD-02 §9: sealing stops effects, not projection of retained reads or a proven self-scrub.
    if (this.options.lifecycle.disposed || this.options.cleanup.blocked(this.communityId)) return;
    const legacy = !state.everyone;
    const policy = this.writerPolicy(channelId);
    const judgment: ChannelChatJudgment = policy?.judgment ?? {
      communityId: this.communityId,
      owner: this.material.owner,
      nowMs: Date.now(),
      rootEpoch: this.material.root_epoch,
      ledger: undefined,
      isBanned: (member) => state.banlist.has(member),
      isMember: (member) => member === this.material.owner || state.members.has(member),
      manages: (member) => refoundAuthority(state, PERM.MANAGE_CHANNELS)(member),
      canSend: () => true,
      departures: () => [],
    };
    const departures = this.options.membership.current.departures;
    const root = controlPairScope(this.material);
    const heads = state.controlVerification?.heads;
    const revision = bytesToHex(sha256(utf8ToBytes(canonicalJson([
      root,
      [...heads ?? []].map(([id, head]) => [id, head.hash]).sort(),
      [...state.banlist].sort(),
      [...state.members].sort(),
      [...departures].sort(([left], [right]) => left.localeCompare(right)),
    ]))));
    return {
      revision,
      settled: legacy || (!!this.writerTakeBackScope() && this.authorityStorageReady && this.terminalProved),
      departureComplete: this.options.membership.current.departureComplete,
      judgment,
      departures,
      acceptsSource: (row, source) => {
        if (
          row.partition.startsWith("channel:") && (this.options.privateChannels.fenced(channelId) ||
            this.options.cleanup.blocked(this.communityId, channelId))
        ) return false;
        const channel = state.channels.find(({ channel_id }) => channel_id === channelId);
        if (channel?.deleted) return false;
        const read = this.channelReadCapability(row, source);
        if (read) return row.ms < (read.beforeMs ?? Infinity);
        // A lost read key is not itself revocation of a previously authenticated private source.
        return row.partition === `channel:${channelId}` &&
          [this.material, ...explicitAncestors(this.material)].some((m) =>
            controlPairScope(m) === source.rootId && controlKeyFor(m).pk === source.controlAddress
          );
      },
    };
  }
}
