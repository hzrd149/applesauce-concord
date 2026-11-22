import type { Debugger, EventStore } from "applesauce-core";
import type { EventTemplate, NostrEvent } from "applesauce-core/helpers/event";
import { getPublicKey } from "applesauce-core/helpers/keys";
import type { ISigner } from "applesauce-signers";
import { bytesToHex, hexToBytes } from "@noble/hashes/utils.js";
import { utf8ToBytes } from "@noble/hashes/utils.js";
import { sha256 } from "@noble/hashes/sha2.js";
import {
  combineLatest,
  filter,
  firstValueFrom,
  fromEvent,
  map,
  merge,
  type Observable,
  takeUntil,
  timeout,
} from "rxjs";
import { type ChannelDelivery, channelDeliveryBlobs } from "../../helpers/channel-access.ts";
import { channelRestrictionRequired } from "../../helpers/channel-permissions.ts";
import { hasChannelKey } from "../../helpers/community.ts";
import { canonicalJson } from "../../helpers/community-list.ts";
import {
  channelAccessGroupKey,
  channelGroupKey,
  channelRekeyGroupKey,
  controlKeyFor,
  writerGroupKey,
  writersLocator,
} from "../../helpers/crypto.ts";
import { activeMemberTimeout } from "../../helpers/guestbook-policy.ts";
import {
  channelEpochOf,
  type ConcordKeys,
  deriveBaseKeys,
  deriveChannelKeys,
  type PlaneInfo,
  privateHistoryPlanes,
} from "../../helpers/keys.ts";
import {
  channelRotationAuthority,
  channelRotationVac,
  communityChannelPermissions,
  refoundAuthority,
  resolveStanding,
} from "../../helpers/permissions.ts";
import {
  base64ToBytes,
  checkContinuity,
  decodeWrappedKey,
  findBlob,
  groupRotations,
  parseRekeyResult,
  rekeyLocator,
} from "../../helpers/rekey.ts";
import { signWriterCertificate } from "../../helpers/writers.ts";
import {
  type ChannelKey,
  type CommunityState,
  type ConcordPlaneSyncCoverage,
  type ConcordSyncPhase,
  type ControlVerification,
  type JoinMaterial,
  PERM,
  VSK,
} from "../../types.ts";
import type { ControlEditionWriter } from "../administration/edition-writer.ts";
import type { ChannelAdministration } from "../administration/channel-administration.ts";
import { requirePublishAck } from "../invites/revocation.ts";
import type { CommunityPins } from "../pins/pins.ts";
import type { StreamSigners } from "../runtime/auth.ts";
import type { CommunityRuntime } from "../runtime/community-runtime.ts";
import type { ValueStream } from "../runtime/value-stream.ts";
import type { DiagnosticsSink } from "../runtime/diagnostics.ts";
import type { MaterialLedger } from "../runtime/material-ledger.ts";
import type { PlaneDraft, Publisher } from "../runtime/publisher.ts";
import type { MembershipProjections } from "../state/membership-projections.ts";
import type { AccountCleanupCoordinator } from "../storage/cleanup-coordinator.ts";
import type { Envelope, EnvelopeRelay, EnvelopeSource, StoredEnvelope } from "../storage/envelopes/database.ts";
import type { ConcordEnvelopePartition } from "../storage/envelopes/store.ts";
import type { NormalizedConcordStorage } from "../storage/key-value/storage.ts";
import { sharedSyncScheduler } from "../sync/budget.ts";
import { readEnvelopeSource } from "../sync/history-evidence.ts";
import type { HistorySync } from "../sync/history-sync.ts";
import { controlPairScope, explicitAncestors } from "../sync/historical.ts";
import { createReceiveDecoder } from "../sync/receive.ts";
import { coordinateSignal } from "../sync/coordinate-signal.ts";
import { sameMaterialCoordinate } from "../sync/root-coordinate.ts";
import type { SyncRead } from "../sync/context.ts";
import { streamAuthorBatch, type StreamRouteOutcome } from "../sync/sync-stream.ts";
import { buildChannelAccessWraps, openChannelAccess } from "./access-delivery.ts";
import type { ChannelAccess, ChannelVisibilityPolicy } from "./channel-access.ts";
import type { PrivateChannelHost, PrivateChannelMaterialStage } from "./private-channel-host.ts";
import type { PrivateChannelWriterChat } from "./private-channel.ts";
import {
  type WriterBackstopAction,
  WriterBackstopCoordinator,
  type WriterBackstopSnapshot,
  writerClosingStops,
  writerDeliveryCoverage,
} from "./writer-backstop.ts";
import {
  type ChannelChatJudgment,
  type ChannelChatReadKey,
  channelKindMoves,
  type ChannelPostingLedger,
  type RoutedChannelChat,
  writerPostingAllowed,
  type WriterPostingMaterial,
} from "./writer-chat.ts";
import { WriterLedgerEffects, type WriterLedgerEffectSnapshot } from "./writer-ledger-effects.ts";

interface WriterTransport {
  urls(): string[];
  /** The held community sync transport. */
  sync: SyncRead;
  /** The installed material; work planned at one root coordinate stops when it changes. */
  material$: ValueStream<JoinMaterial>;
  coverage: ValueStream<ReadonlyMap<string, ConcordPlaneSyncCoverage>>;
  retainAccess(wrap: NostrEvent, info: PlaneInfo): Promise<boolean>;
  route(
    info: PlaneInfo,
    decoded: import("../../types.ts").DecodedEvent,
    report?: (outcome: StreamRouteOutcome) => void,
    wire?: NostrEvent,
  ): Promise<void>;
  echo(wrap: NostrEvent, relays: EnvelopeRelay[]): Promise<void>;
}

interface CommunityWritersOptions {
  pubkey: string;
  signer: ISigner;
  eventStore: EventStore;
  storage: NormalizedConcordStorage;
  diagnostics: Pick<DiagnosticsSink, "report">;
  syncLog: Debugger;
  signers: Pick<StreamSigners, "register">;
  publisher: Pick<Publisher, "sendUnchanged">;
  ledger: Pick<MaterialLedger<PrivateChannelMaterialStage>, "current">;
  membership: Pick<MembershipProjections, "current" | "view$">;
  history: Pick<HistorySync, "retiredPublicRoots" | "historicalRoots" | "channelCutoffs" | "siblingPending">;
  cleanup: Pick<AccountCleanupCoordinator, "blocked">;
  channelAccess: ChannelAccess;
  /**
   * Late-bound: the private channel host and these writers reference each other (the host resolves writer capabilities
   * through `forPrivateChannel`), so one side is read after the wiring constructor has returned. Only called from
   * effects, never during construction.
   */
  privateChannels(): Pick<PrivateChannelHost, "get" | "adoptDeliveredKey" | "assertPrivateWrite" | "fenced">;
  editions: Pick<ControlEditionWriter, "publishEdition">;
  channelAdministration: Pick<ChannelAdministration<PrivateChannelMaterialStage>, "rotateChannel">;
  pins: Pick<CommunityPins, "isHistoricalSelfDelete">;
  keys(): ConcordKeys;
  partition(name: string): Promise<ConcordEnvelopePartition>;
  transport: WriterTransport;
  runtime: Pick<
    CommunityRuntime,
    | "authority"
    | "lifecycle"
    | "phase"
    | "authorityPhase"
    | "terminalProved"
    | "ready"
    | "assertActive"
    | "assertEffect"
  >;
  /** Resolves once the accepted authority view matches `material`. */
  waitForAuthorityView(material: JoinMaterial): Promise<void>;
}

/** Owns the writer ledger effects, accepted per-epoch delivery capabilities, bootstrap, and write publication policy. */
export class CommunityWriters {
  private readonly writerPosting = new Map<string, Map<number, WriterPostingMaterial>>();
  private readonly writerLedgerEffects: WriterLedgerEffects;
  private readonly writerBackstop: WriterBackstopCoordinator;
  private readonly writerBackstopNotice = new Map<string, string>();
  private readonly channelAccessEvidence = new Map<string, Map<string, ChannelDelivery>>();
  private readonly bootstrapReplays = new Map<string, Promise<void>>();
  private readonly truncatedChannelAccess = new Set<string>();
  private readonly priorWriterEvidence = new Map<string, Set<string>>();
  private readonly writerCertifiers = new Map<string, Map<number, Uint8Array>>();
  private readonly writerDeliveryReplays = new Map<string, Promise<void>>();
  private readonly writerDeliveryReplayProofs = new Map<string, string>();
  private readonly channelReadHistory = new Map<string, Map<number, ChannelChatReadKey>>();
  private readonly writerEligibilitySince = new Map<string, number>();
  private readonly pending = new Set<Promise<unknown>>();
  private readonly cancelled = new AbortController();
  /** Sync phase, authority readiness or data coverage moved. */
  private readonly changes$: Observable<unknown>;
  private readonly decodeHeld = createReceiveDecoder(4096);
  private cachedV2Planes?: {
    state: ControlVerification | undefined;
    material: JoinMaterial;
    planes: Map<string, PlaneInfo>;
  };

  constructor(private readonly options: CommunityWritersOptions) {
    this.changes$ = combineLatest([
      options.runtime.phase,
      options.runtime.authority.authority$,
      options.transport.coverage,
    ]);
    this.writerLedgerEffects = new WriterLedgerEffects({
      communityId: this.communityId,
      actor: this.pubkey,
      signer: () =>
        this.signer.nip44
          ? {
            getPublicKey: () => this.signer.getPublicKey(),
            signEvent: (draft) => this.signer.signEvent(draft),
            nip44: this.signer.nip44,
          }
          : undefined,
      ready: () => options.runtime.ready(),
      snapshot: (id) => this.writerLedgerSnapshot(id),
      heldPostTimes: (id, now, signal) => this.heldPostTimes(id, now, signal),
      confirm: async (id, expected, signal) => {
        const checked = await this.rereadWriterEvidence(id, signal);
        return !!checked && checked.rootAddress === expected.coordinate &&
          checked.ledger?.head.hash === expected.ledger?.head.hash &&
          Object.values(checked.complete).every(Boolean);
      },
      loadCheckpoint: async (id) => (await this.writerCheckpoint(id)).checkpoint<string>(`writer-mint:${id}`),
      saveCheckpoint: async (id, sealed, check, expected) => {
        const handle = await this.writerCheckpoint(id);
        check();
        await handle.setCheckpoint(`writer-mint:${id}`, sealed, {
          compare: {
            expected,
            stillCurrent: () => {
              check();
              return true;
            },
          },
        });
        check();
      },
      publishEdition: (id, content, stage, expectedHead, check) =>
        options.editions.publishEdition(VSK.WRITERS, writersLocator(hexToBytes(this.communityId), id), content, stage, {
          expectedHead,
          check,
        }),
      registerAccess: (access) => this.signers.register([access]),
      publishDelivery: async (wrap, check) => {
        const result = await this.publisher.sendUnchanged(this.transport(), wrap, check);
        requirePublishAck("channel writer delivery", result);
        await options.transport.echo(
          wrap,
          result.filter(({ ok }) => ok).map(({ from }) => ({ url: from, type: "published" })),
        );
      },
    });
    this.writerBackstop = new WriterBackstopCoordinator({
      snapshot: (id) =>
        this.authorityPhase() === "live" && this.authorityStorageReady && this.terminalProved
          ? this.writerBackstopSnapshot(id)
          : undefined,
      reread: (id, _action, signal) => this.rereadWriterEvidence(id, signal),
      execute: (id, action, checked, signal) => this.executeWriterBackstop(id, action, checked, signal),
      storage: options.storage,
      onError: (key, error) => options.diagnostics.report({ stage: "channel-grant-publish", key, error }),
    });
  }

  private get material(): JoinMaterial {
    return this.options.ledger.current.material;
  }

  private get state(): CommunityState {
    return this.options.runtime.authority.current.state;
  }

  private get communityId(): string {
    return this.material.community_id;
  }

  private get pubkey(): string {
    return this.options.pubkey;
  }

  private get signer(): ISigner {
    return this.options.signer;
  }

  private get eventStore(): EventStore {
    return this.options.eventStore;
  }

  private get publisher(): CommunityWritersOptions["publisher"] {
    return this.options.publisher;
  }

  private get signers(): CommunityWritersOptions["signers"] {
    return this.options.signers;
  }

  private get keys(): ConcordKeys {
    return this.options.keys();
  }

  private get disposed(): boolean {
    return this.cancelled.signal.aborted || this.options.runtime.lifecycle.disposed;
  }

  private get sealed(): boolean {
    return this.options.runtime.lifecycle.sealed;
  }

  private channelFenced(id: string): boolean {
    return this.options.privateChannels().fenced(id) || this.options.cleanup.blocked(this.communityId, id);
  }

  /** Forget plaintext delivery capability on a committed removal, without deleting shared Access evidence. */
  removePrivateCapabilities(id: string): void {
    this.writerPosting.delete(id);
    this.writerCertifiers.delete(id);
    this.channelReadHistory.delete(id);
    this.writerDeliveryReplayProofs.delete(id);
    this.writerBackstopNotice.delete(id);
    this.writerEligibilitySince.delete(id);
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

  private transport(): string[] {
    return this.options.transport.urls();
  }

  private assertAuthorityEffect(): void {
    this.options.runtime.assertEffect();
  }

  private channelPermissions(channelId: string, member = this.pubkey): bigint | undefined {
    return communityChannelPermissions(this.state, channelId, member);
  }

  private partition(name: string): Promise<ConcordEnvelopePartition> {
    return this.options.partition(name);
  }

  forPrivateChannel(id: string): PrivateChannelWriterChat {
    return {
      policy: () => this.writerPolicy(id),
      postingMaterial: (epoch) => this.writerPosting.get(id)?.get(epoch),
      readHistory: () => [...(this.channelReadHistory.get(id)?.values() ?? [])],
      scopedAccess: this.options.channelAccess,
    };
  }

  private track<T>(work: Promise<T>): Promise<T> {
    this.pending.add(work);
    const finish = () => this.pending.delete(work);
    void work.then(finish, finish);
    return work;
  }

  /** Aborted when `material`'s root coordinate is lost, on dispose (the community disposes writers when it seals),
   *  or with `scope`, which ends the watch. */
  private coordinateSignal(material: JoinMaterial, scope: AbortSignal): AbortSignal {
    return coordinateSignal(
      this.options.transport.material$,
      material,
      AbortSignal.any([scope, this.cancelled.signal]),
    );
  }

  dispose(): void {
    this.cancelled.abort();
    this.writerLedgerEffects.dispose();
    this.writerBackstop.dispose();
  }

  async drain(): Promise<void> {
    await Promise.all([this.writerLedgerEffects.drain(), this.writerBackstop.drain()]);
    while (this.pending.size) await Promise.allSettled(this.pending);
  }

  private channelAccessPlane(channelId: string) {
    return { channelId, root: hexToBytes(this.material.community_root), rootEpoch: this.material.root_epoch };
  }

  writerPolicy(channelId: string): { ledger: ChannelPostingLedger; judgment: ChannelChatJudgment } | undefined {
    const state = this.state;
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
        communityId: this.communityId,
        owner: this.material.owner,
        nowMs,
        rootEpoch: this.material.root_epoch,
        rootCutoverMs: (epoch) => {
          const retired = this.options.history.retiredPublicRoots().find((root) => root.epoch === epoch)?.retired_at;
          return retired === undefined ? undefined : (retired + 1) * 1000;
        },
        ledger,
        isBanned,
        isMember: (member) =>
          member === this.material.owner ||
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

  private writerBackstopSnapshot(channelId: string, completeRead = false): WriterBackstopSnapshot | undefined {
    if (this.disposed || this.sealed) return;
    const state = this.state;
    if (!state.everyone || !sameMaterialCoordinate(state.material, this.material)) return;
    const verification = state.controlVerification;
    const channel = state.channels.find((entry) => entry.channel_id === channelId);
    if (!channel || !verification || verification.incomplete || verification.suspended.size > 0) return;
    const scope = state.channelSync?.get(channelId) ?? channelId;
    if (state.suspendedChannelPolicy?.has(channelId) || state.suspendedChannelPolicy?.has(scope)) return;
    const policy = this.writerPolicy(channelId);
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
      this.pubkey,
      this.material.owner,
      ...state.members,
      ...state.grants.keys(),
      ...state.banlist,
      ...this.priorWriterEvidence.get(channelId) ?? [],
      ...(active ? [active.by] : []),
    ]);
    for (const member of this.options.membership.current.departures.keys()) keys.add(member);
    const roleLookup = new Map(state.roles.map((role) => [role.role_id, role]));
    const members = new Map([...keys].map((member) => {
      const standing = resolveStanding(member, this.material.owner, roleLookup, state.grants);
      const departures = policy.judgment.departures(member);
      return [member, {
        present: policy.judgment.isMember(member),
        manager: policy.judgment.manages(member),
        poster: policy.judgment.canSend(member, 9),
        rank: standing.rank ?? null,
        banned: policy.judgment.isBanned(member),
        owner: member === this.material.owner,
        wasWriter: this.priorWriterEvidence.get(channelId)?.has(member),
        kicked: !!active &&
          departures.some((entry) => entry.kickedAt !== undefined && (entry.to ?? Infinity) > active.at),
      }] as const;
    }));
    const access = channelAccessGroupKey(
      hexToBytes(this.material.community_root),
      hexToBytes(channelId),
      this.material.root_epoch,
    );
    const hasCurrentCoverage = (author: string) => {
      const coverage = this.options.transport.coverage.value.get(author);
      return coverage?.state === "complete" && coverage.lane === "current" &&
        coverage.epoch === this.material.root_epoch;
    };
    const closeStops = ledger
      ? writerClosingStops(ledger, policy.judgment.departures, [
        ...(this.options.privateChannels().get(channelId)?.knownWriterPosts() ?? []),
      ])
      : undefined;
    if (members.get(this.pubkey)?.poster && members.get(this.pubkey)?.present) {
      if (!this.writerEligibilitySince.has(channelId)) this.writerEligibilitySince.set(channelId, Date.now());
    } else this.writerEligibilitySince.delete(channelId);
    return {
      communityId: this.communityId,
      channelId,
      rootEpoch: this.material.root_epoch,
      rootAddress: controlPairScope(this.material),
      ledger,
      restricted,
      actor: this.pubkey,
      members,
      complete: {
        control: completeRead || hasCurrentCoverage(this.keys.control.pk),
        memberlist: this.completeWriterGuestbook() &&
          (completeRead || hasCurrentCoverage(this.keys.guestbook.pk)),
        access: !this.truncatedChannelAccess.has(access.pk) &&
          (completeRead || hasCurrentCoverage(access.pk)),
      },
      deliveries: [...(this.channelAccessEvidence.get(access.pk)?.values() ?? [])],
      hasWriter: !!active && this.writerPosting.get(channelId)?.has(active.epoch) === true,
      hasCertifier: !!active && this.writerCertifiers.get(channelId)?.has(active.epoch) === true,
      closeStops,
      eligibleSinceMs: this.writerEligibilitySince.get(channelId),
    };
  }

  private completeWriterGuestbook(): boolean {
    return this.options.membership.current.writerComplete;
  }

  notifyWriterBackstop(channelId: string): void {
    if (this.authorityPhase() !== "live" || !this.authorityStorageReady || !this.terminalProved) {
      this.writerBackstopNotice.delete(channelId);
      return;
    }
    const snapshot = this.writerBackstopSnapshot(channelId);
    if (!snapshot || !Object.values(snapshot.complete).every(Boolean)) {
      this.writerBackstopNotice.delete(channelId);
      return;
    }
    const key = JSON.stringify([
      snapshot.rootAddress,
      snapshot.ledger?.head.hash,
      snapshot.restricted,
      snapshot.complete,
      [...snapshot.members],
      snapshot.deliveries.map((delivery) => delivery.source.rumor.id),
      snapshot.hasWriter,
      snapshot.hasCertifier,
      [...snapshot.closeStops ?? []],
    ]);
    if (key === this.writerBackstopNotice.get(channelId)) return;
    this.writerBackstopNotice.set(channelId, key);
    this.writerBackstop.notify(channelId);
  }

  private async rereadWriterEvidence(
    channelId: string,
    signal: AbortSignal,
  ): Promise<WriterBackstopSnapshot | undefined> {
    const initial = this.material;
    const control = this.keys.control.pk;
    const guestbook = this.keys.guestbook.pk;
    const access = channelAccessGroupKey(
      hexToBytes(initial.community_root),
      hexToBytes(channelId),
      initial.root_epoch,
    );
    const planes = new Map([...this.keys.planes, ...this.rolesV2Planes()]);
    const alive = () =>
      !signal.aborted && !this.disposed && !this.sealed && this.authorityPhase() === "live" &&
      sameMaterialCoordinate(initial, this.material);
    if (!alive()) return;
    const { result } = await sharedSyncScheduler(this.eventStore).schedule("authority", (jobSignal) => {
      const current = () => alive() && !jobSignal.aborted;
      // The authority phase is not signal-backed: leaving live stops the read, as the cooperative check did.
      const scope = new AbortController();
      const phase = this.changes$.subscribe(() => {
        if (!alive()) scope.abort();
      });
      if (!alive()) scope.abort();
      return streamAuthorBatch(
        {
          ...this.options.transport.sync,
          signal: this.coordinateSignal(initial, AbortSignal.any([jobSignal, scope.signal])),
          route: async (info, decoded, report, wire) => {
            if (!current()) {
              report?.("unclassified");
              return;
            }
            if (info.type === "channel-access") {
              const wrap = wire ?? this.eventStore.getEvent(decoded.wrapId);
              const opened = wrap && openChannelAccess(wrap, this.channelAccessPlane(channelId));
              if (!opened || !wrap || !await this.options.transport.retainAccess(wrap, info)) {
                report?.("rejected");
                return;
              }
              if (!current()) {
                report?.("unclassified");
                return;
              }
              this.recordChannelAccess(opened.accessAddress, opened.delivery);
              report?.("retained");
            } else await this.options.transport.route(info, decoded, report, wire);
          },
        },
        [control, guestbook, access.pk],
        planes,
        {},
        { onCleanRelay: () => {} },
      ).finally(() => {
        phase.unsubscribe();
        scope.abort();
      });
    }, signal);
    const batch = await result;
    if (!batch.complete || batch.unclassified > 0 || !alive()) return;
    await this.options.waitForAuthorityView(initial);
    return alive() ? this.writerBackstopSnapshot(channelId, true) : undefined;
  }

  private async executeWriterBackstop(
    channelId: string,
    action: WriterBackstopAction,
    checked: WriterBackstopSnapshot,
    signal: AbortSignal,
  ): Promise<void> {
    const initial = this.material;
    const assertCurrent = () => {
      signal.throwIfAborted();
      this.assertAuthorityEffect();
      if (
        this.authorityPhase() !== "live" ||
        !sameMaterialCoordinate(initial, this.material) ||
        controlPairScope(this.material) !== checked.rootAddress ||
        !this.writerPolicy(channelId)?.judgment.isMember(this.pubkey) ||
        !refoundAuthority(this.state, PERM.MANAGE_CHANNELS)(this.pubkey)
      ) {
        throw new Error("writer backstop authority changed");
      }
    };
    assertCurrent();
    if (action.kind === "serve") {
      await this.redeliverChannelWriters(channelId, action.writers, action.managers, assertCurrent);
      return;
    }
    if (action.kind === "stop") {
      await this.stopChannelWriter(channelId, action.member, action.from);
      return;
    }
    for (const stop of action.closingStops) {
      assertCurrent();
      await this.stopChannelWriter(channelId, stop.member, stop.from);
    }
    assertCurrent();
    if (action.kind === "mint") await this.mintChannelWriters(channelId);
    else await this.reopenChannelWriters(channelId);
  }

  private recordChannelAccess(address: string, delivery: ChannelDelivery): void {
    const evidence = this.channelAccessEvidence.get(address) ?? new Map<string, ChannelDelivery>();
    if (evidence.has(delivery.source.rumor.id)) return;
    evidence.set(delivery.source.rumor.id, delivery);
    if (evidence.size > 1024) {
      evidence.delete(evidence.keys().next().value!);
      this.truncatedChannelAccess.add(address);
    }
    this.channelAccessEvidence.set(address, evidence);
  }

  private async readAccessEvidence(
    info: PlaneInfo,
    address: string,
    material: JoinMaterial,
  ): Promise<StoredEnvelope[]> {
    const partition = await this.partition("access");
    const source = readEnvelopeSource(info.type, material.root_epoch, address, info.epoch);
    const rows: StoredEnvelope[] = [];
    let cursor: string | undefined;
    for (let pages = 0; pages < 16; pages++) {
      if (this.disposed || this.sealed || !sameMaterialCoordinate(material, this.material)) return [];
      const page = await partition.envelopes(
        { wrapAddress: address },
        { limit: 64, cursor },
        { planeType: info.type, channelId: info.channelId, source },
        { priority: "authority" },
      );
      rows.push(...page.rows);
      cursor = page.cursor;
      if (!cursor) return rows;
    }
    throw new Error("channel access evidence exceeds its bounded replay");
  }

  resolveWriteRoute(channelId: string, draft: EventTemplate): RoutedChannelChat | undefined {
    const policy = this.writerPolicy(channelId);
    if (!policy) return;
    const channel = this.state.channels.find(({ channel_id }) => channel_id === channelId);
    if (!channel) throw new Error("unknown channel");
    const privateEngine = channel.private && this.options.privateChannels().get(channelId);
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
      (epoch) => this.writerPosting.get(channelId)?.get(epoch),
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

  /** Channel-only publication hook. The Publisher still owns sealing, AUTH and the final dispatch point. */
  async prepareWrite(
    channelId: string,
    rumor: PlaneDraft,
  ): Promise<{ route?: RoutedChannelChat; assertCurrent: () => void }> {
    const { lifecycle } = this.options.runtime;
    const read = rumor.kind === 5 ? this.keys.channels.get(channelId) : undefined;
    // CORD-02 §9: proven self-scrub is the only Chat publication allowed after Dissolution.
    const selfDelete = !!read && await this.options.pins.isHistoricalSelfDelete({
      type: "channel",
      channelId,
      epoch: channelEpochOf(this.keys, channelId),
      readAddress: read.pk,
      convKey: read.convKey,
    }, { ...rumor, pubkey: this.pubkey });
    if (!selfDelete) this.options.runtime.assertActive();
    const material = this.material;
    if (!selfDelete && this.state.everyone) {
      this.assertAuthorityEffect();
      if (channelKindMoves(rumor.kind)) await this.replayHeldWriterDelivery(channelId);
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
          this.options.runtime.assertActive();
          if (this.state.everyone) this.assertAuthorityEffect();
        }
        if (this.state.channels.find((channel) => channel.channel_id === channelId)?.private !== false) {
          this.options.privateChannels().assertPrivateWrite(channelId);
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

  replayHeldWriterDelivery(channelId: string): Promise<void> | undefined {
    if (this.disposed || this.sealed || this.authorityPhase() !== "live") return;
    const previous = this.writerDeliveryReplays.get(channelId);
    if (previous) return previous;
    const policy = this.writerPolicy(channelId);
    const active = policy && policy.ledger !== "unavailable" ? policy.ledger?.activeWriter : undefined;
    const branch = this.material;
    if (
      !policy?.judgment.isMember(this.pubkey) || active?.root !== branch.root_epoch ||
      !sameMaterialCoordinate(branch, this.state.material)
    ) return;
    const mayPost = policy.judgment.canSend(this.pubkey, 9) &&
      writerPostingAllowed(policy.ledger, this.pubkey, policy.judgment.nowMs, policy.judgment.departures(this.pubkey));
    const manages = policy.judgment.manages(this.pubkey);
    const heldWriter = this.writerPosting.get(channelId)?.get(active.epoch);
    const posting =
      heldWriter && writerGroupKey(heldWriter.secret, hexToBytes(channelId), active.epoch).pk === active.writer
        ? heldWriter
        : undefined;
    const certifier = this.writerCertifiers.get(channelId)?.get(active.epoch);
    const needWriter = (mayPost && !posting?.certificate) || (manages && !posting);
    const needCertifier = manages && (!certifier || getPublicKey(certifier) !== active.certifier);
    if (!needWriter && !needCertifier) return;
    const plane = this.channelAccessPlane(channelId);
    const key = channelAccessGroupKey(plane.root, hexToBytes(channelId), plane.rootEpoch);
    const info: PlaneInfo = { type: "channel-access", channelId, epoch: branch.root_epoch, convKey: key.convKey };
    if (this.writerDeliveryReplays.size >= 32) return;
    const job = Promise.resolve().then(async () => {
      const rows = await this.readAccessEvidence(info, key.pk, branch);
      const proof = canonicalJson([
        controlPairScope(branch),
        active.epoch,
        active.writer,
        active.certifier,
        mayPost,
        manages,
        rows.map(({ wrapId }) => wrapId).sort(),
      ]);
      if (this.writerDeliveryReplayProofs.get(channelId) === proof) return;
      for (const { wrap } of rows) {
        if (this.disposed || this.sealed || !sameMaterialCoordinate(branch, this.material)) return;
        await this.applyChannelAccess(info, wrap);
      }
      this.writerDeliveryReplayProofs.set(channelId, proof);
    }).catch((error) => {
      this.options.syncLog("writer delivery replay failed: %O", error);
    }).then(() => undefined).finally(() => {
      this.writerDeliveryReplays.delete(channelId);
    });
    this.writerDeliveryReplays.set(channelId, job);
    this.track(job);
    return job;
  }

  mintChannelWriters(channelId: string): Promise<void> {
    return this.writerLedgerEffects.mint(channelId);
  }

  /** Finish a required writer rotation when adoption of the new root has completed. */
  finishRootWriter(channelId: string, assertCurrent: () => void): Promise<void> {
    if (this.disposed || this.sealed || this.pending.size >= 256) {
      return Promise.reject(new Error("Writer rollover is closed or busy"));
    }
    return this.track(this.finishRootWriterWhenReady(channelId, assertCurrent));
  }

  private async finishRootWriterWhenReady(channelId: string, assertCurrent: () => void): Promise<void> {
    const initial = this.material;
    const read = () => this.state.controlVerification?.writerLedgers?.get(channelId)?.activeWriter;
    let stored = await (await this.writerCheckpoint(channelId)).checkpoint<string>(`writer-mint:${channelId}`);
    if (sameMaterialCoordinate(initial, this.material) && read()?.root === initial.root_epoch && !stored) {
      assertCurrent();
      return;
    }
    // Installing the successor is separate from settling its local Control and Guestbook projections.
    // A pending mint can be retried, but neither a partial successor projection nor predecessor coverage
    // can supply its recipient inventory.
    const ready = () => {
      if (
        this.disposed || this.sealed || this.authorityPhase() !== "live" || !this.authorityStorageReady ||
        !this.terminalProved || !sameMaterialCoordinate(initial, this.material)
      ) return false;
      assertCurrent();
      const snapshot = this.writerLedgerSnapshot(channelId);
      return snapshot?.manages && snapshot.membershipComplete;
    };
    if (!ready()) {
      const scope = new AbortController();
      const signal = this.coordinateSignal(initial, scope.signal);
      try {
        signal.throwIfAborted();
        const settled = await firstValueFrom(
          merge(
            this.options.runtime.authority.view$,
            this.options.membership.view$,
            this.changes$,
          ).pipe(
            map(() => ready()),
            filter(Boolean),
            takeUntil(fromEvent(signal, "abort")),
            timeout({
              first: 5_000,
              with: () => {
                throw new Error(
                  "Current Channel management and a complete memberlist are required for writer rollover",
                );
              },
            }),
          ),
          { defaultValue: false },
        );
        if (!settled) throw new Error("Writer rollover authority was cancelled");
      } finally {
        scope.abort();
      }
    }
    stored = await (await this.writerCheckpoint(channelId)).checkpoint<string>(`writer-mint:${channelId}`);
    assertCurrent();
    if (read()?.root !== this.material.root_epoch || stored) await this.mintChannelWriters(channelId);
  }

  private writerCheckpoint(channelId: string): Promise<ConcordEnvelopePartition> {
    const privateChannel = this.state.channels.find(({ channel_id }) => channel_id === channelId)?.private;
    return this.partition(privateChannel ? `channel:${channelId}` : "channels");
  }

  private writerLedgerSnapshot(channelId: string): WriterLedgerEffectSnapshot | undefined {
    const state = this.state;
    const snapshot = this.writerBackstopSnapshot(channelId);
    if (!snapshot || !sameMaterialCoordinate(state.material, this.material)) return;
    return {
      coordinate: snapshot.rootAddress,
      controlAddress: this.keys.control.pk,
      plane: this.channelAccessPlane(channelId),
      ledger: snapshot.ledger,
      membershipComplete: snapshot.complete.memberlist,
      members: [...snapshot.members].flatMap(([pubkey, member]) =>
        member.present && !member.banned ? [{ pubkey, posts: member.poster, manages: member.manager }] : []
      ),
      manages: refoundAuthority(state, PERM.MANAGE_CHANNELS)(this.pubkey),
      canStop: (target) => refoundAuthority(state, PERM.MANAGE_CHANNELS, target)(this.pubkey),
      closingStops: snapshot.closeStops,
    };
  }

  async reconcileChannelAccess(before: CommunityState): Promise<void> {
    if (this.disposed || this.sealed) return;
    await this.options.waitForAuthorityView(before.material);
    const state = this.state;
    if (
      !state.everyone || this.disposed || this.sealed || !sameMaterialCoordinate(before.material, this.material)
    ) return;
    this.assertAuthorityEffect();
    const manages = refoundAuthority(state, PERM.MANAGE_CHANNELS)(this.pubkey);
    const known = new Set([
      this.pubkey,
      state.material.owner,
      ...state.members,
      ...state.grants.keys(),
      ...before.grants.keys(),
    ]);
    const includes = (snapshot: CommunityState, id: string, member: string, bit: bigint) =>
      ((communityChannelPermissions(snapshot, id, member) ?? 0n) & bit) === bit;
    for (const channel of state.channels) {
      const id = channel.channel_id;
      // Conversion has already rotated and delivered its first private key.
      if (channel.private && !before.channels.some((prior) => prior.channel_id === id && !prior.private)) {
        const current = this.material.channels.find((entry) => entry.id === id);
        if (current) {
          const canRead = [...known].filter((member) => includes(state, id, member, PERM.VIEW_CHANNEL));
          const added = canRead.filter((member) => !includes(before, id, member, PERM.VIEW_CHANNEL));
          const needsFresh = added.some((member) => !includes(state, id, member, PERM.READ_MESSAGE_HISTORY));
          const removed = [...known].filter((member) =>
            includes(before, id, member, PERM.VIEW_CHANNEL) && !canRead.includes(member)
          );
          if (
            (removed.length || (needsFresh && before.channels.some((prior) => prior.channel_id === id))) &&
            manages && canRead.includes(this.pubkey)
          ) {
            await this.options.channelAdministration.rotateChannel(id, { keep: canRead, exclude: removed });
          } else if (added.length) await this.deliverChannelRead(id, current, added);
        }
      }
      if (!manages) continue;
      const scope = state.channelSync?.get(id) ?? id;
      const priorScope = before.channelSync?.get(id) ?? id;
      if (state.suspendedChannelPolicy?.has(id) || state.suspendedChannelPolicy?.has(scope)) continue;
      const restricted = channelRestrictionRequired(
        BigInt(state.everyone.permissions),
        scope,
        state.channelOverwrites?.get(scope) ?? [],
      );
      const wasRestricted = channelRestrictionRequired(
        before.everyone ? BigInt(before.everyone.permissions) : undefined,
        priorScope,
        before.channelOverwrites?.get(priorScope) ?? [],
      );
      const active = state.controlVerification?.writerLedgers?.get(id)?.activeWriter;
      const lost = active
        ? [...known].filter((member) =>
          includes(before, id, member, PERM.VIEW_CHANNEL | PERM.SEND_MESSAGES) &&
          !includes(state, id, member, PERM.VIEW_CHANNEL | PERM.SEND_MESSAGES) &&
          !refoundAuthority(state, PERM.MANAGE_CHANNELS)(member)
        )
        : [];
      if (restricted && (!wasRestricted || lost.length > 1)) await this.mintChannelWriters(id);
      if (restricted && active && lost.length === 1) await this.stopChannelWriter(id, lost[0]);
      if (!restricted && wasRestricted && active) await this.reopenChannelWriters(id);
      if (restricted && active && !lost.length && wasRestricted) {
        const added = [...known].filter((member) =>
          includes(state, id, member, PERM.VIEW_CHANNEL | PERM.SEND_MESSAGES) &&
          !includes(before, id, member, PERM.VIEW_CHANNEL | PERM.SEND_MESSAGES)
        );
        if (added.length) {
          const snapshot = this.writerBackstopSnapshot(id);
          const coverage = snapshot && writerDeliveryCoverage(snapshot);
          const window = snapshot?.ledger?.windows.find((entry) => entry.epoch === active.epoch);
          const fresh = added.some((member) =>
            window?.stops.has(member) ||
            (snapshot?.members.get(member)?.wasWriter && coverage?.mintComplete && !coverage.mintWriters.has(member))
          );
          if (fresh || !this.writerCertifiers.get(id)?.has(active.epoch)) await this.mintChannelWriters(id);
          else await this.redeliverChannelWriters(id, added);
        }
      }
    }
  }

  async deliverChannelRead(
    channelId: string,
    key: ChannelKey,
    members: readonly string[],
    check?: () => void,
  ): Promise<void> {
    check?.();
    if (!this.signer.nip44 || members.length === 0) return;
    this.assertAuthorityEffect();
    const signer = {
      getPublicKey: () => this.signer.getPublicKey(),
      signEvent: (draft: EventTemplate) => this.signer.signEvent(draft),
      nip44: this.signer.nip44,
    };
    const plane = this.channelAccessPlane(channelId);
    const branch = this.material;
    const isEntitled = (member: string, bit: bigint) =>
      ((this.channelPermissions(channelId, member) ?? 0n) & bit) === bit;
    const membersToRead = members.filter((member) =>
      member !== this.pubkey &&
      isEntitled(member, PERM.VIEW_CHANNEL | PERM.READ_MESSAGE_HISTORY)
    );
    if (!membersToRead.length || !isEntitled(this.pubkey, PERM.VIEW_CHANNEL)) return;
    const timestamp = Math.floor(Date.now() / 1000);
    const wraps = [
      ...await buildChannelAccessWraps({
        plane,
        epoch: key.epoch,
        material: { kind: "read", secret: hexToBytes(key.key) },
        recipients: membersToRead,
        createdAt: timestamp,
      }, signer),
    ];
    const history = membersToRead.filter((member) => isEntitled(member, PERM.READ_MESSAGE_HISTORY));
    if (history.length) {
      for (const old of key.held ?? []) {
        const read = channelGroupKey(hexToBytes(old.key), hexToBytes(channelId), old.epoch);
        wraps.push(
          ...await buildChannelAccessWraps({
            plane,
            epoch: old.epoch,
            material: { kind: "history", address: read.pk, convKey: read.convKey },
            recipients: history,
            createdAt: timestamp,
          }, signer),
        );
      }
    }
    this.signers.register([channelAccessGroupKey(plane.root, hexToBytes(channelId), plane.rootEpoch)]);
    const assertDeliveryCurrent = () => {
      check?.();
      this.assertAuthorityEffect();
      if (
        this.material !== branch || !isEntitled(this.pubkey, PERM.VIEW_CHANNEL) ||
        membersToRead.some((member) => !isEntitled(member, PERM.VIEW_CHANNEL)) ||
        history.some((member) => !isEntitled(member, PERM.READ_MESSAGE_HISTORY))
      ) {
        throw new Error("channel delivery entitlement changed");
      }
    };
    for (const wrap of wraps) {
      requirePublishAck(
        "channel read access",
        await this.publisher.sendUnchanged(this.transport(), wrap, assertDeliveryCurrent),
      );
    }
  }

  private async redeliverChannelWriters(
    channelId: string,
    members: readonly string[],
    managers: readonly string[] = [],
    check?: () => void,
  ): Promise<void> {
    this.assertAuthorityEffect();
    const ledger = this.state.controlVerification?.writerLedgers?.get(channelId);
    const active = ledger?.activeWriter;
    if (!active || active.root !== this.material.root_epoch || !this.signer.nip44) return;
    const secret = this.writerPosting.get(channelId)?.get(active.epoch)?.secret;
    const certifier = this.writerCertifiers.get(channelId)?.get(active.epoch);
    if (!secret || !certifier) return;
    if (
      writerGroupKey(secret, hexToBytes(channelId), active.epoch).pk !== active.writer ||
      getPublicKey(certifier) !== active.certifier
    ) return;
    const plane = this.channelAccessPlane(channelId);
    const branch = this.material;
    const key = channelAccessGroupKey(plane.root, hexToBytes(channelId), plane.rootEpoch);
    const assertCurrent = () => {
      this.assertAuthorityEffect();
      check?.();
      const state = this.state;
      const policy = this.writerPolicy(channelId);
      if (
        !sameMaterialCoordinate(this.material, branch) ||
        state.controlVerification?.writerLedgers?.get(channelId)?.head.hash !== ledger.head.hash ||
        !policy?.judgment.isMember(this.pubkey) || !policy.judgment.manages(this.pubkey)
      ) throw new Error("writer delivery authority changed");
    };
    assertCurrent();
    const certificates = new Map(members.map((member) => [
      member,
      signWriterCertificate(this.communityId, channelId, active.epoch, member, certifier),
    ]));
    const signer = {
      getPublicKey: () => this.signer.getPublicKey(),
      signEvent: (draft: EventTemplate) => this.signer.signEvent(draft),
      nip44: this.signer.nip44,
    };
    const wraps = [
      ...await buildChannelAccessWraps({
        plane,
        epoch: active.epoch,
        writer: active.writer,
        material: { kind: "writer", secret },
        recipients: [...new Set([...members, ...managers])],
        certificates,
        createdAt: Math.floor(Date.now() / 1000),
      }, signer),
    ];
    if (managers.length && active.certifier) {
      wraps.push(
        ...await buildChannelAccessWraps({
          plane,
          epoch: active.epoch,
          writer: active.certifier,
          material: { kind: "certifier", secret: certifier },
          recipients: managers,
          createdAt: Math.floor(Date.now() / 1000),
        }, signer),
      );
    }
    assertCurrent();
    this.signers.register([key]);
    for (const wrap of wraps) {
      assertCurrent();
      const delivery = openChannelAccess(wrap, plane)?.delivery;
      if (!delivery) throw new Error("invalid writer redelivery");
      requirePublishAck(
        "channel writer delivery",
        await this.publisher.sendUnchanged(this.transport(), wrap, () => {
          assertCurrent();
          this.assertWriterDeliveryRecipients(
            channelId,
            [...new Set([...members, ...managers])].filter((member) => channelDeliveryBlobs(delivery, member).length),
            delivery,
          );
        }),
      );
    }
  }

  private assertWriterDeliveryRecipients(
    channelId: string,
    recipients: readonly string[],
    delivery: ChannelDelivery,
  ): void {
    const policy = this.writerPolicy(channelId);
    if (
      delivery.source.author !== this.pubkey || !policy || policy.ledger === "unavailable" ||
      (delivery.kind !== "writer" && delivery.kind !== "certifier") || recipients.length !== delivery.blobs.length ||
      recipients.some((member) => {
        if (!policy.judgment.isMember(member)) return true;
        if (delivery.kind === "certifier" || !delivery.certificates.has(member)) {
          return !policy.judgment.manages(member);
        }
        return !policy.judgment.canSend(member, 9) ||
          !writerPostingAllowed(policy.ledger, member, policy.judgment.nowMs, policy.judgment.departures(member));
      })
    ) throw new Error("writer delivery entitlement changed");
  }

  private stopChannelWriter(channelId: string, member: string, from?: number): Promise<void> {
    return this.writerLedgerEffects.stop(channelId, member, from);
  }

  private reopenChannelWriters(channelId: string): Promise<void> {
    return this.writerLedgerEffects.reopen(channelId);
  }

  private async heldPostTimes(channelId: string, nowMs: number, signal: AbortSignal): Promise<number[]> {
    const times: number[] = [];
    for (const name of ["channels", `channel:${channelId}`]) {
      signal.throwIfAborted();
      if (name !== "channels" && !hasChannelKey(this.material, channelId)) continue;
      const handle = await this.partition(name);
      let cursor: string | undefined;
      for (let page = 0; page < 20; page++) {
        const result = await handle.envelopes({ minMs: nowMs }, { cursor, limit: 64 }, { channelId }, { signal });
        for (const row of result.rows) {
          if ([9, 11, 1111, 3302].includes(row.rumor.kind)) times.push(row.ms);
        }
        cursor = result.cursor;
        if (!cursor) break;
      }
      if (cursor) throw new Error("held post-time evidence exceeds its bound");
    }
    return times;
  }

  applyChannelAccess(info: PlaneInfo, source: NostrEvent): Promise<void> {
    if (this.disposed || this.sealed || this.pending.size >= 256) return Promise.resolve();
    return this.track(this.applyChannelAccessInner(info, source));
  }

  private async applyChannelAccessInner(info: PlaneInfo, event: NostrEvent): Promise<void> {
    const id = info.channelId;
    if (!id || info.epoch !== this.material.root_epoch || !this.signer.nip44 || this.channelFenced(id)) return;
    const plane = this.channelAccessPlane(id);
    const received = openChannelAccess(event, plane);
    if (!received) return;
    this.recordChannelAccess(received.accessAddress, received.delivery);
    const coverage = this.writerBackstopSnapshot(id);
    const writers = this.priorWriterEvidence.get(id) ?? new Set<string>();
    if (coverage) {
      for (const member of writerDeliveryCoverage(coverage).writers) writers.add(member);
      this.priorWriterEvidence.set(id, writers);
    }
    const material = this.material;
    const scope = new AbortController();
    const signal = this.coordinateSignal(material, scope.signal);
    const current = () => !this.disposed && !this.sealed && material === this.material && !this.channelFenced(id);
    const adopted = await this.options.channelAccess.collectDelivery(
      received,
      {
        getPublicKey: () => this.signer.getPublicKey(),
        signEvent: (draft) => this.signer.signEvent(draft),
        nip44: this.signer.nip44,
      },
      (source) => {
        if (!current() || source.rootEpoch !== this.material.root_epoch) {
          return;
        }
        const state = this.state;
        const channel = state.channels.find((entry) => entry.channel_id === id);
        if (!channel || !sameMaterialCoordinate(material, state.material)) return;
        const ledger = state.controlVerification?.writerLedgers?.get(id);
        if (source.delivery.kind === "writer" || source.delivery.kind === "certifier") {
          const policy = this.writerPolicy(id);
          const writer = ledger?.activeWriter;
          if (
            !writer || writer.root !== material.root_epoch || writer.epoch !== source.delivery.epoch ||
            source.delivery.writer !== (source.delivery.kind === "writer" ? writer.writer : writer.certifier) ||
            !policy?.judgment.isMember(this.pubkey) ||
            (source.delivery.source.author !== writer.by && !policy.judgment.manages(source.delivery.source.author))
          ) return;
        }
        const held = this.material.channels.find((entry) => entry.id === id)?.epoch;
        const advertised = typeof channel.sealedEpoch === "string" ? Number(channel.sealedEpoch) : undefined;
        if (source.delivery.kind === "read" && advertised && source.delivery.epoch < advertised) return;
        const can = (member: string, bit: bigint) =>
          ((communityChannelPermissions(state, id, member) ?? 0n) & bit) === bit;
        return {
          communityId: this.communityId,
          recipient: this.pubkey,
          rootEpoch: this.material.root_epoch,
          reachedChannelEpoch: Math.max(held ?? 0, advertised && Number.isSafeInteger(advertised) ? advertised : 0),
          heldChannelEpoch: held,
          ledger,
          canRead: (member) => can(member, PERM.VIEW_CHANNEL),
          canReadHistory: (member) => can(member, PERM.VIEW_CHANNEL | PERM.READ_MESSAGE_HISTORY),
          canPost: (member) => can(member, PERM.VIEW_CHANNEL | PERM.SEND_MESSAGES),
          manages: (member) => refoundAuthority(state, PERM.MANAGE_CHANNELS)(member),
          isBanned: (member) => state.banlist.has(member),
          isMember: (member) =>
            member === this.material.owner ||
            (member === this.pubkey && (source.delivery.kind === "read" || source.delivery.kind === "history") &&
              !this.writerPolicy(id)?.judgment.departures(member).some((entry) => entry.to === undefined)) ||
            state.members.has(member),
          cutFromWriter: (member, channel, epoch) => {
            const snapshot = this.writerBackstopSnapshot(channel);
            if (!snapshot || snapshot.ledger?.activeWriter?.epoch !== epoch) return true;
            const served = writerDeliveryCoverage(snapshot);
            const facts = snapshot.members.get(member);
            return facts?.kicked === true ||
              (facts?.wasWriter === true && snapshot.complete.access && served.mintComplete &&
                !served.mintWriters.has(member));
          },
        };
      },
      current,
      signal,
    ).catch((error) => {
      if (!signal.aborted) throw error;
    }).finally(() => scope.abort());
    if (!adopted || !current()) return;
    const { material: capability, delivery, certificate } = adopted;
    if (capability.kind === "read") {
      const current = this.material.channels.find((channel) => channel.id === id);
      if (current && current.epoch >= delivery.epoch) return;
      await this.options.privateChannels().adoptDeliveredKey(
        { id, key: bytesToHex(capability.secret), epoch: delivery.epoch, name: "" },
        material,
      );
    } else if (capability.kind === "history") {
      const held = this.channelReadHistory.get(id) ?? new Map();
      held.set(delivery.epoch, { address: capability.address, epoch: delivery.epoch, convKey: capability.convKey });
      this.channelReadHistory.set(id, held);
    } else if (capability.kind === "writer") {
      const held = this.writerPosting.get(id) ?? new Map();
      held.set(delivery.epoch, { secret: capability.secret, certificate });
      this.writerPosting.set(id, held);
    } else {
      const held = this.writerCertifiers.get(id) ?? new Map();
      held.set(delivery.epoch, capability.secret);
      this.writerCertifiers.set(id, held);
    }
    this.options.privateChannels().get(id)?.refreshWriterChat();
    this.notifyWriterBackstop(id);
  }

  replayHeldBootstraps(): void {
    for (const [address, info] of this.rolesV2Planes()) {
      if (this.bootstrapReplays.size >= 8) break;
      if (info.type !== "channel-bootstrap" || this.bootstrapReplays.has(address)) continue;
      const work = this.applyChannelBootstrap(info, address).then(() => undefined);
      this.bootstrapReplays.set(address, work);
      this.track(work);
      void work.catch((error) => this.options.syncLog("private bootstrap replay failed: %O", error)).finally(() => {
        this.bootstrapReplays.delete(address);
      });
    }
  }

  applyChannelBootstrap(info: PlaneInfo, source: string): Promise<void> {
    if (this.disposed || this.sealed || this.pending.size >= 256) return Promise.resolve();
    return this.track(this.applyChannelBootstrapInner(info, source));
  }

  private async applyChannelBootstrapInner(info: PlaneInfo, source: string): Promise<void> {
    const id = info.channelId;
    const expectedEpoch = info.epoch;
    if (
      !id || !expectedEpoch || !source || !this.signer.nip44 ||
      this.material.channels.some(({ id: held }) => held === id)
    ) return;
    const initial = this.material;
    const epoch = BigInt(expectedEpoch);
    const authority = () => {
      const descriptor = this.state.channels.find((channel) => channel.channel_id === id);
      return this.material === initial && !this.disposed && !this.sealed && !this.channelFenced(id) &&
        descriptor?.private &&
        descriptor.sealedEpoch === String(expectedEpoch) &&
        ((this.channelPermissions(id) ?? 0n) & PERM.VIEW_CHANNEL) !== 0n;
    };
    if (!authority()) return;
    const rows = await this.readAccessEvidence(info, source, initial);
    if (!authority()) return;
    const parsed = rows.flatMap(({ wrap }) => {
      const event = this.decodeHeld(wrap, info);
      const result = event && parseRekeyResult(event);
      return result?.kind === "parsed" && result.value.scopeIdHex === id &&
          result.value.newEpoch === epoch && result.value.prevEpoch === epoch - 1n
        ? [result.value]
        : [];
    });
    const verified = groupRotations(parsed).filter((candidate) => {
      const state = this.state;
      if (!candidate.complete || !channelRotationVac(state)(candidate.rotator, candidate.vac)) return false;
      const conversion = checkContinuity(candidate, epoch - 1n, hexToBytes(initial.community_root)).ok;
      return conversion
        ? refoundAuthority(state, PERM.MANAGE_CHANNELS)(candidate.rotator)
        : epoch > 1n && channelRotationAuthority(state)(candidate.rotator);
    });
    const keys: string[] = [];
    for (const candidate of verified) {
      const match = findBlob(candidate, rekeyLocator(candidate.rotator, this.pubkey, id, epoch));
      if (!match) continue;
      try {
        const clear = await this.signer.nip44.decrypt(candidate.rotator, match.wrapped);
        if (!authority() || !channelRotationVac(this.state)(candidate.rotator, candidate.vac)) return;
        keys.push(bytesToHex(decodeWrappedKey(base64ToBytes(clear), hexToBytes(id), epoch)));
      } catch { /* A corrupt delivery is not a removal verdict. */ }
    }
    const key = keys.sort()[0];
    if (key && authority()) {
      await this.options.privateChannels().adoptDeliveredKey({ id, epoch: expectedEpoch, key, name: "" }, initial);
    }
  }

  rolesV2Planes(): Map<string, PlaneInfo> {
    const state = this.state;
    const previous = this.cachedV2Planes;
    if (previous?.state === state.controlVerification && previous?.material === this.material) return previous.planes;
    const result = new Map<string, PlaneInfo>();
    if (!state.everyone) return result;
    for (const channel of state.channels) {
      const id = channel.channel_id;
      const access = channelAccessGroupKey(
        hexToBytes(this.material.community_root),
        hexToBytes(id),
        this.material.root_epoch,
      );
      result.set(access.pk, {
        type: "channel-access",
        channelId: id,
        convKey: access.convKey,
        epoch: this.material.root_epoch,
      });
      if (channel.private) {
        const held = this.material.channels.find((entry) => entry.id === id);
        const epoch = Number(channel.sealedEpoch);
        if ((!held || held.epoch < epoch) && Number.isSafeInteger(epoch) && epoch > 0) {
          const bootstrap = channelRekeyGroupKey(hexToBytes(this.material.community_root), hexToBytes(id), epoch);
          result.set(bootstrap.pk, { type: "channel-bootstrap", channelId: id, convKey: bootstrap.convKey, epoch });
        }
        continue; // the private engine owns its Chat inputs
      }
      for (const window of state.controlVerification?.writerLedgers?.get(id)?.windows ?? []) {
        if (window.root === undefined) {
          const held = [
            { key: this.material.community_root, epoch: this.material.root_epoch, retired_at: undefined },
            ...this.options.history.historicalRoots(),
          ];
          const writerReads = held.slice(0, 65).flatMap((root) => {
            try {
              const read = channelGroupKey(hexToBytes(root.key), hexToBytes(id), root.epoch);
              return [{
                address: read.pk,
                epoch: root.epoch,
                convKey: read.convKey,
                beforeMs: root.retired_at === undefined ? undefined : (root.retired_at + 1) * 1000,
              }];
            } catch {
              return [];
            }
          });
          if (writerReads.length) {
            result.set(window.writer, {
              type: "channel",
              channelId: id,
              convKey: writerReads[0].convKey,
              epoch: writerReads[0].epoch,
              writerEpoch: window.epoch,
              writerReads,
            });
          }
          continue;
        }
        if (window.root > this.material.root_epoch) continue;
        const retained = window.root === this.material.root_epoch
          ? { key: this.material.community_root, epoch: this.material.root_epoch, retired_at: undefined }
          : this.options.history.retiredPublicRoots().find((root) => root.epoch === window.root);
        if (!retained) continue;
        const read = channelGroupKey(hexToBytes(retained.key), hexToBytes(id), retained.epoch);
        result.set(window.writer, {
          type: "channel",
          channelId: id,
          convKey: read.convKey,
          epoch: retained.epoch,
          retiredAt: retained.retired_at,
          writerEpoch: window.epoch,
          readAddress: read.pk,
        });
      }
    }
    this.cachedV2Planes = { state: state.controlVerification, material: this.material, planes: result };
    return result;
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
      const resolved = this.options.privateChannels().get(envelope.plane.channelId)?.readCapability(source);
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
          row.partition.startsWith("channel:") && (this.options.privateChannels().fenced(channelId) ||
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
