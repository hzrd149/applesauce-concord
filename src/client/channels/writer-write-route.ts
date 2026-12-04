import type { EventTemplate, Rumor } from "applesauce-core/helpers/event";
import { defer, distinctUntilChanged, EMPTY, map, merge, type Observable, of } from "rxjs";
import { bytesToHex, hexToBytes, utf8ToBytes } from "@noble/hashes/utils.js";
import { sha256 } from "../../helpers/crypto-provider.ts";
import { canonicalJson } from "../../helpers/community-list.ts";
import { channelGroupKey, type GroupKey } from "../../helpers/crypto.ts";
import {
  channelEpochOf,
  type ConcordKeys,
  controlPairScope,
  controlPkFor,
  deriveBaseKeys,
  deriveChannelKeys,
  type PlaneInfo,
  privateHistoryPlanes,
} from "../../helpers/keys.ts";
import { communityChannelPermissions, refoundAuthority } from "../../helpers/permissions.ts";
import { writerPostingAllowed } from "../../helpers/channel-chat.ts";
import {
  CHANNEL_WRITE_KINDS,
  ChannelReadinessPending,
  type ConcordChannelWriteAction,
  type ConcordChannelWriteReadiness,
} from "./write-readiness.ts";
import { type CommunityState, type ConcordSyncPhase, type JoinMaterial, PERM } from "../../types.ts";
import type { PlaneDraft } from "../runtime/publisher.ts";
import type { MembershipProjections } from "../state/membership-projections.ts";
import type { AccountCleanupCoordinator } from "../storage/cleanup-coordinator.ts";
import type { Envelope, EnvelopeSource } from "../storage/envelopes/database.ts";
import { readEnvelopeSource } from "../sync/history-evidence.ts";
import type { HistorySync } from "../sync/history-sync.ts";
import { explicitAncestors } from "../sync/historical.ts";
import { sameMaterialCoordinate } from "../sync/root-coordinate.ts";
import type { ChannelAccess, ChannelVisibilityPolicy } from "./channel-access.ts";
import type { PrivateChannelHost } from "./private-channel-host.ts";
import {
  type ChannelChatJudgment,
  type ChannelChatReadKey,
  channelKindMoves,
  type RoutedChannelChat,
} from "../../helpers/channel-chat.ts";
import type { WriterCapabilityStore } from "./writer-capabilities.ts";
import type { WriterDeliveryService } from "./writer-delivery-service.ts";
import type { ChannelWriterPolicy, WriterPolicy } from "./writer-policy.ts";
import type { WriterRuntime, WriterWork } from "./writer-work.ts";
import { channelPartition, CHANNELS_PARTITION, parsePartition } from "../storage/envelopes/partitions.ts";

/** A candidate epoch a retained row's recorded source may name, with its ECDH-backed coordinates derived once. */
type SourceCandidate = {
  readonly material: JoinMaterial;
  scope(): string;
  address(): string;
  channel(channelId: string): GroupKey;
};

/** Coordinates derived from one accepted material object, which is replaced rather than mutated. */
type MaterialCoordinates = {
  readonly tip: SourceCandidate;
  readonly publicCandidates: readonly SourceCandidate[];
  readonly privateCandidates: readonly SourceCandidate[];
};

const coordinates = new WeakMap<JoinMaterial, MaterialCoordinates>();

function candidate(material: JoinMaterial): SourceCandidate {
  let scope: string | undefined;
  let address: string | undefined;
  const channels = new Map<string, GroupKey>();
  return {
    material,
    scope: () => scope ??= controlPairScope(material),
    address: () => address ??= controlPkFor(material),
    channel: (channelId) => {
      let key = channels.get(channelId);
      if (!key) {
        key = channelGroupKey(hexToBytes(material.community_root), hexToBytes(channelId), material.root_epoch);
        channels.set(channelId, key);
      }
      return key;
    },
  };
}

/**
 * Channel access re-reads the visibility policy on every currency check and judges every retained row's source, so
 * derive each accepted material's Control pair scope, source candidates and public channel keys once.
 */
function materialCoordinates(material: JoinMaterial): MaterialCoordinates {
  let cached = coordinates.get(material);
  if (!cached) {
    const tip = candidate(material);
    cached = {
      tip,
      publicCandidates: [tip, ...deriveBaseKeys(material).archived.map(({ material }) => candidate(material))],
      privateCandidates: [tip, ...explicitAncestors(material).map(candidate)],
    };
    coordinates.set(material, cached);
  }
  return cached;
}

/**
 * Proves a deletion is this member's scrub of its own historical Chat, the only Chat publication allowed after
 * Dissolution (CORD-02 §9).
 */
export type SelfDeleteProof = (info: PlaneInfo, rumor: Pick<Rumor, "kind" | "tags" | "pubkey">) => Promise<boolean>;

/** The private engines a write is routed through, and whether a channel is fenced from reads. */
export type RouteChannels = Pick<PrivateChannelHost, "get" | "assertPrivateWrite"> & {
  /** Whether the channel's private engine is fenced or account cleanup blocks it. */
  fenced(channelId: string): boolean;
};

/**
 * Inputs and ports a {@link WriterWriteRoute} reads live. Routing a write and judging a retained read both need the
 * accepted coordinate and gates, the posting policy and held posting material, the public and private routers, and the
 * retirement and departure facts that bound reads.
 */
export interface WriterWriteRouteOptions {
  /** Existing authority, key, membership and private-engine invalidations; no independent readiness state. */
  readonly changes$?: Observable<unknown>;
  /**
   * Who acts, committed material, the accepted view and its durability, the authority phase, terminal proof and the
   * gates. The community lifecycle is read directly, not through the writers' work: sealing disposes the writers but
   * still allows a proven self-scrub and the projection of retained reads (CORD-02 §9).
   */
  readonly runtime: Pick<
    WriterRuntime,
    | "self"
    | "lifecycle"
    | "material"
    | "authority"
    | "authorityPhase"
    | "terminalProved"
    | "assertActive"
    | "assertEffect"
  >;
  /** The current composed keys. */
  keys(): ConcordKeys;
  /** The writers' shared lifecycle. */
  readonly work: Pick<WriterWork, "disposed" | "sealed">;
  readonly policy: Pick<WriterPolicy, "writerPolicy">;
  /** Held posting material for public writer routes. */
  readonly capabilities: Pick<WriterCapabilityStore, "postingMaterial">;
  /** Replays this member's held writer delivery before a moving Chat kind is routed. */
  readonly delivery: Pick<WriterDeliveryService, "replayHeldWriterDelivery">;
  /** Routes a public Chat draft to its read or writer address. */
  readonly channelAccess: Pick<ChannelAccess, "routeWrite">;
  readonly channels: RouteChannels;
  /** Public-plane retirement cutoffs and whether a sibling Control pair is still pending. */
  readonly history:
    & Pick<HistorySync, "channelCutoffs" | "siblingPending">
    & Partial<Pick<HistorySync, "recoveredMaterials">>;
  /** Departures and their completeness from the Guestbook projection. */
  readonly membership: Pick<MembershipProjections, "current">;
  /** Whether account cleanup blocks the whole community's reads. */
  readonly cleanup: Pick<AccountCleanupCoordinator, "blocked">;
  /** Proves a deletion is a historical self-scrub. */
  readonly selfDeleteProof: SelfDeleteProof;
}

/**
 * Channel write routing and read judgment: binds outgoing Chat to its signing plane and fences publication, resolves
 * retained rows' read keys, and supplies the visibility policy channel access judges retained Chat by.
 */
export class WriterWriteRoute {
  private visibilityRevision?: {
    root: string;
    heads: NonNullable<CommunityState["controlVerification"]>["heads"] | undefined;
    bans: CommunityState["banlist"];
    members: CommunityState["members"];
    departures: MembershipProjections["current"]["departures"];
    value: string;
  };

  /** @param options The live inputs and ports. */
  constructor(private readonly options: WriterWriteRouteOptions) {}

  private get material(): JoinMaterial {
    return this.options.runtime.material.value;
  }

  private get state(): CommunityState {
    return this.options.runtime.authority.view$.value.state;
  }

  private get communityId(): string {
    return this.material.community_id;
  }

  private get pubkey(): string {
    return this.options.runtime.self;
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
    return this.options.runtime.authority.hydrated;
  }

  private get terminalProved(): boolean {
    return this.options.runtime.terminalProved.value;
  }

  private authorityPhase(): ConcordSyncPhase {
    return this.options.runtime.authorityPhase.value;
  }

  private writerPolicy(channelId: string): ChannelWriterPolicy | undefined {
    return this.options.policy.writerPolicy(channelId);
  }

  /** Observe an action's shared dependencies without acquiring history or waiting for relay completion. */
  observeReadiness(channelId: string, action: ConcordChannelWriteAction): Observable<ConcordChannelWriteReadiness> {
    return defer(() =>
      merge(
        of(undefined),
        this.options.changes$ ?? EMPTY,
        this.options.runtime.authority.view$,
        this.options.runtime.material,
        this.options.runtime.terminalProved,
      ).pipe(
        map(() => this.readiness(channelId, CHANNEL_WRITE_KINDS[action])),
        distinctUntilChanged((a, b) => a.ready === b.ready && (a.ready || (!b.ready && a.reason === b.reason))),
      )
    );
  }

  /** CORD-03 §1: judge the selected channel against the accepted fold, independently of cohort settlement. */
  readiness(channelId: string, kind: number): ConcordChannelWriteReadiness {
    const { runtime } = this.options;
    if (!runtime.lifecycle.active || this.state.dissolved) return { ready: false, reason: "unavailable" };
    if (!this.authorityStorageReady || !this.terminalProved) return { ready: false, reason: "loading" };
    if (!sameMaterialCoordinate(this.state.material, this.material)) return { ready: false, reason: "authority" };
    if (this.options.cleanup.blocked(this.communityId)) return { ready: false, reason: "loading" };
    const channel = this.state.channels.find(({ channel_id }) => channel_id === channelId);
    if (!channel || channel.deleted) return { ready: false, reason: "unavailable" };
    const key = this.keys.channels.get(channelId);
    if (!key) return { ready: false, reason: "read-key" };
    if (channel.private) {
      try {
        this.options.channels.assertPrivateWrite(channelId);
      } catch {
        return { ready: false, reason: "read-key" };
      }
      if (this.state.everyone && !this.options.channels.get(channelId)) return { ready: false, reason: "read-key" };
    }
    const policy = this.writerPolicy(channelId);
    if (!policy) return { ready: true };
    const { ledger, judgment } = policy;
    if (this.pubkey !== this.material.owner && judgment.isBanned(this.pubkey)) {
      return { ready: false, reason: "denied" };
    }
    if (this.pubkey !== this.material.owner && !judgment.isMember(this.pubkey)) {
      const departed = judgment.departures(this.pubkey).some((interval) => interval.to === undefined);
      return { ready: false, reason: departed ? "denied" : "authority" };
    }
    if (communityChannelPermissions(this.state, channelId, this.pubkey) === undefined) {
      return { ready: false, reason: "authority" };
    }
    if (channelKindMoves(kind) && ledger === "unavailable") return { ready: false, reason: "authority" };
    if (
      this.pubkey !== this.material.owner &&
      (!judgment.canSend(this.pubkey, kind) ||
        (channelKindMoves(kind) &&
          !writerPostingAllowed(ledger, this.pubkey, judgment.nowMs, judgment.departures(this.pubkey))))
    ) return { ready: false, reason: "denied" };
    const draft = {
      kind,
      content: "",
      created_at: Math.floor(Date.now() / 1000),
      tags: [["channel", channelId], ["epoch", String(channelEpochOf(this.keys, channelId))]],
    };
    try {
      this.resolveWriteRoute(channelId, draft);
      return { ready: true };
    } catch {
      return { ready: false, reason: channelKindMoves(kind) ? "writer-key" : "denied" };
    }
  }

  /** Replay a missing held writer delivery before the caller starts signer or attachment preparation. */
  async prepareReadiness(channelId: string, kind: number): Promise<void> {
    const ready = this.readiness(channelId, kind);
    if (!ready.ready && ready.reason === "writer-key") {
      await this.options.delivery.replayHeldWriterDelivery(channelId);
    }
    this.assertReady(channelId, kind);
  }

  /** Re-read dependencies at an effect boundary; the caller owns classification relative to its committed effects. */
  assertReady(channelId: string, kind: number): void {
    if (this.options.runtime.lifecycle.sealed) throw new Error("community dissolved");
    if (this.options.runtime.lifecycle.disposed) throw new Error("community disposed");
    if (!Object.values(CHANNEL_WRITE_KINDS).includes(kind)) {
      this.options.runtime.assertActive();
      if (this.state.everyone) this.options.runtime.assertEffect();
      return;
    }
    const ready = this.readiness(channelId, kind);
    if (ready.ready) return;
    if (ready.reason === "denied" || ready.reason === "unavailable") {
      throw new Error(`channel publication ${ready.reason}`);
    }
    throw new ChannelReadinessPending(channelId, ready.reason);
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
    const privateEngine = channel.private && this.options.channels.get(channelId);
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
    const { lifecycle } = this.options.runtime;
    if (lifecycle.sealed && rumor.kind !== 5) throw new Error("community dissolved");
    const read = rumor.kind === 5 ? this.keys.channels.get(channelId) : undefined;
    // CORD-02 §9: proven self-scrub is the only Chat publication allowed after Dissolution.
    const selfDelete = !!read && await this.options.selfDeleteProof({
      type: "channel",
      channelId,
      epoch: channelEpochOf(this.keys, channelId),
      readAddress: read.pk,
      convKey: read.convKey,
    }, { ...rumor, pubkey: this.pubkey });
    if (!selfDelete) {
      if (lifecycle.sealed) throw new Error("community dissolved");
      const readiness = this.readiness(channelId, rumor.kind);
      if (readiness.ready || readiness.reason !== "writer-key") this.assertReady(channelId, rumor.kind);
    }
    const material = this.material;
    if (!selfDelete && this.state.everyone) {
      if (channelKindMoves(rumor.kind)) await this.options.delivery.replayHeldWriterDelivery(channelId);
      this.assertReady(channelId, rumor.kind);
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
          this.assertReady(channelId, rumor.kind);
          if (!sameMaterialCoordinate(material, this.material)) {
            throw new ChannelReadinessPending(channelId, "authority");
          }
        }
        if (this.state.channels.find((channel) => channel.channel_id === channelId)?.private !== false) {
          this.options.channels.assertPrivateWrite(channelId);
        }
        if (route) {
          let latest: RoutedChannelChat | undefined;
          try {
            latest = this.resolveWriteRoute(channelId, draft());
          } catch {
            // This draft already resolved once; a now-invalid binding is a changed dependency.
            throw new ChannelReadinessPending(channelId, "authority");
          }
          if (
            !latest || latest.address !== route.address || bytesToHex(latest.convKey) !== bytesToHex(route.convKey) ||
            canonicalJson(latest.draft.tags) !== canonicalJson(route.draft.tags)
          ) {
            throw new ChannelReadinessPending(channelId, "authority");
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
    return materialCoordinates(material).tip.scope();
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
    const known = materialCoordinates(this.material);
    const possible = [
      ...(envelope.partition === CHANNELS_PARTITION ? known.publicCandidates : known.privateCandidates),
      ...(this.options.history.recoveredMaterials?.() ?? []).map((material) => materialCoordinates(material).tip),
    ];
    const match = possible.find((m) => {
      if (m.material.root_epoch !== source.rootEpoch) return false;
      if (envelope.partition === CHANNELS_PARTITION && source.controlAddress === undefined) {
        return source.rootId === readEnvelopeSource("channel", m.material.root_epoch, address).rootId &&
          m.channel(envelope.plane.channelId!).pk === address;
      }
      return m.scope() === source.rootId && m.address() === source.controlAddress;
    });
    if (!match) return;
    const material = match.material;
    if (parsePartition(envelope.partition)?.type === "channel") {
      const resolved = this.options.channels.get(envelope.plane.channelId)?.readCapability(source);
      if (resolved) return resolved;
      const archived = privateHistoryPlanes(this.material).get(address);
      if (archived?.epoch === epoch && archived.channelId === envelope.plane.channelId) {
        return { address, epoch, convKey: archived.convKey, beforeMs: archived.beforeMs };
      }
      const own = material.channels.find(({ id }) => id === envelope.plane.channelId);
      const current = own && deriveChannelKeys(material, own).planes.get(address);
      if (current?.epoch === epoch && current.type === "channel") {
        return { address, epoch, convKey: current.convKey, beforeMs: current.beforeMs };
      }
      return;
    }
    if (epoch !== material.root_epoch) return;
    const key = match.channel(envelope.plane.channelId);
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
    if (this.options.runtime.lifecycle.disposed || this.options.cleanup.blocked(this.communityId)) return;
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
    const root = materialCoordinates(this.material).tip.scope();
    const heads = state.controlVerification?.heads;
    // Authority and membership publish replacement collections. Reuse only the shared digest,
    // never the time-sensitive judgment or live settlement/source gates below.
    let cached = this.visibilityRevision;
    if (
      !cached || cached.root !== root || cached.heads !== heads || cached.bans !== state.banlist ||
      cached.members !== state.members || cached.departures !== departures
    ) {
      cached = this.visibilityRevision = {
        root,
        heads,
        bans: state.banlist,
        members: state.members,
        departures,
        value: bytesToHex(sha256(utf8ToBytes(canonicalJson([
          root,
          [...heads ?? []].map(([id, head]) => [id, head.hash]).sort(),
          [...state.banlist].sort(),
          [...state.members].sort(),
          [...departures].sort(([left], [right]) => left.localeCompare(right)),
        ])))),
      };
    }
    const revision = cached.value;
    return {
      revision,
      settled: legacy || (!!this.writerTakeBackScope() && this.authorityStorageReady && this.terminalProved),
      departureComplete: this.options.membership.current.departureComplete,
      judgment,
      departures,
      acceptsSource: (row, source) => {
        if (
          parsePartition(row.partition)?.type === "channel" && this.options.channels.fenced(channelId)
        ) return false;
        const channel = state.channels.find(({ channel_id }) => channel_id === channelId);
        if (channel?.deleted) return false;
        const read = this.channelReadCapability(row, source);
        if (read) return row.ms < (read.beforeMs ?? Infinity);
        // A lost read key is not itself revocation of a previously authenticated private source.
        return row.partition === channelPartition(channelId) &&
          materialCoordinates(this.material).privateCandidates.some((m) =>
            m.scope() === source.rootId && m.address() === source.controlAddress
          );
      },
    };
  }
}
