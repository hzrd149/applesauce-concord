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
  Subscription,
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
  controlKeyFor,
  writerGroupKey,
  writersLocator,
} from "../../helpers/crypto.ts";
import {
  channelEpochOf,
  type ConcordKeys,
  deriveBaseKeys,
  deriveChannelKeys,
  type PlaneInfo,
  privateHistoryPlanes,
} from "../../helpers/keys.ts";
import { communityChannelPermissions, refoundAuthority } from "../../helpers/permissions.ts";
import { signWriterCertificate } from "../../helpers/writers.ts";
import {
  type ChannelKey,
  type CommunityState,
  type ConcordPlaneSyncCoverage,
  type ConcordSyncPhase,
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
import type { Envelope, EnvelopeRelay, EnvelopeSource } from "../storage/envelopes/database.ts";
import type { ConcordEnvelopePartition } from "../storage/envelopes/store.ts";
import type { NormalizedConcordStorage } from "../storage/key-value/storage.ts";
import { sharedSyncScheduler } from "../sync/budget.ts";
import { readEnvelopeSource } from "../sync/history-evidence.ts";
import type { HistorySync } from "../sync/history-sync.ts";
import { controlPairScope, explicitAncestors } from "../sync/historical.ts";
import { sameMaterialCoordinate } from "../sync/root-coordinate.ts";
import type { SyncRead } from "../sync/context.ts";
import type { StreamRouteOutcome } from "../sync/sync-stream.ts";
import { WriterEvidenceReread } from "../sync/writer-evidence-reread.ts";
import { buildChannelAccessWraps, openChannelAccess } from "./access-delivery.ts";
import type { ChannelAccess, ChannelVisibilityPolicy } from "./channel-access.ts";
import type { PrivateChannelHost, PrivateChannelMaterialStage } from "./private-channel-host.ts";
import {
  type WriterBackstopAction,
  WriterBackstopCoordinator,
  type WriterBackstopSnapshot,
  writerDeliveryCoverage,
} from "./writer-backstop.ts";
import {
  type ChannelChatJudgment,
  type ChannelChatReadKey,
  channelKindMoves,
  type RoutedChannelChat,
  writerPostingAllowed,
} from "./writer-chat.ts";
import { WriterLedgerEffects, type WriterLedgerEffectSnapshot } from "./writer-ledger-effects.ts";
import type { WriterCapabilityStore } from "./writer-capabilities.ts";
import { ChannelAccessIngest } from "./channel-access-ingest.ts";
import { ChannelAccessEvidence, channelAccessPlane, WriterSnapshots } from "./writer-snapshot.ts";
import { WriterWork } from "./writer-work.ts";
import type { ChannelWriterPolicy, WriterPolicy } from "./writer-policy.ts";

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
  /** Delivered writer capabilities, shared with the private channel host. */
  capabilities: WriterCapabilityStore;
  /** Roles v2 posting judgment, shared with the private channel host. */
  policy: Pick<WriterPolicy, "writerPolicy">;
  /** The private channel host, built first; it reads capabilities and policy directly, never these writers. */
  privateChannels: Pick<PrivateChannelHost, "get" | "adoptDeliveredKey" | "assertPrivateWrite" | "fenced">;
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
  private readonly writerLedgerEffects: WriterLedgerEffects;
  private readonly writerBackstop: WriterBackstopCoordinator;
  private readonly writerBackstopNotice = new Map<string, string>();
  private readonly writerDeliveryReplays = new Map<string, Promise<void>>();
  private readonly writerDeliveryReplayProofs = new Map<string, string>();
  /** Sync phase, authority readiness or data coverage moved. */
  private readonly changes$: Observable<unknown>;

  private readonly capabilities: WriterCapabilityStore;
  private readonly reread: WriterEvidenceReread<
    WriterBackstopSnapshot,
    NonNullable<ReturnType<typeof openChannelAccess>>
  >;
  private readonly notifications = new Subscription();
  private readonly work: WriterWork;
  private readonly evidence = new ChannelAccessEvidence();
  private readonly snapshots: WriterSnapshots;
  /** Inbound Access deliveries, bootstrap rekeys and the Roles v2 planes they arrive on. */
  readonly ingest: ChannelAccessIngest;

  constructor(private readonly options: CommunityWritersOptions) {
    this.capabilities = options.capabilities;
    this.work = new WriterWork({ lifecycle: options.runtime.lifecycle, material$: options.transport.material$ });
    this.snapshots = new WriterSnapshots({
      pubkey: options.pubkey,
      view: options.runtime.authority.view$,
      material: options.transport.material$,
      keys: () => this.keys,
      coverage: options.transport.coverage,
      membership: options.membership,
      work: this.work,
      policy: options.policy,
      capabilities: options.capabilities,
      evidence: this.evidence,
      privateChannels: options.privateChannels,
    });
    this.ingest = new ChannelAccessIngest({
      pubkey: options.pubkey,
      signer: options.signer,
      view: options.runtime.authority.view$,
      material: options.transport.material$,
      work: this.work,
      policy: options.policy,
      capabilities: options.capabilities,
      evidence: this.evidence,
      snapshots: this.snapshots,
      channelAccess: options.channelAccess,
      privateChannels: options.privateChannels,
      cleanup: options.cleanup,
      history: options.history,
      partition: (name) => options.partition(name),
      log: options.syncLog,
    });
    // A committed removal forgets the channel's capabilities; caches judged from them go with them.
    this.notifications.add(options.capabilities.removed$.subscribe((id) => {
      this.writerDeliveryReplayProofs.delete(id);
      this.writerBackstopNotice.delete(id);
    }));
    this.notifications.add(this.ingest.adopted$.subscribe((id) => this.notifyWriterBackstop(id)));
    this.changes$ = combineLatest([
      options.runtime.phase,
      options.runtime.authority.authority$,
      options.transport.coverage,
    ]);
    this.reread = new WriterEvidenceReread({
      scheduler: sharedSyncScheduler(options.eventStore),
      sync: options.transport.sync,
      wraps: options.eventStore,
      material: options.transport.material$,
      keys: () => this.keys,
      planes: () => this.ingest.rolesV2Planes(),
      authorityPhase: options.runtime.authorityPhase,
      changes$: this.changes$,
      active: () => !this.disposed && !this.sealed,
      stopped: this.work.signal,
      access: {
        open: (wrap, channelId) => openChannelAccess(wrap, channelAccessPlane(this.material, channelId)),
        record: (opened) => this.evidence.record(opened.accessAddress, opened.delivery),
      },
      retainAccess: (wrap, info) => options.transport.retainAccess(wrap, info),
      route: (info, decoded, report, wire) => options.transport.route(info, decoded, report, wire),
      waitForAuthorityView: (material) => options.waitForAuthorityView(material),
      snapshot: (id) => this.snapshots.writerBackstopSnapshot(id, true),
    });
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
        const checked = await this.reread.reread(id, signal);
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
          ? this.snapshots.writerBackstopSnapshot(id)
          : undefined,
      reread: (id, _action, signal) => this.reread.reread(id, signal),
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
    return this.work.disposed;
  }

  private get sealed(): boolean {
    return this.work.sealed;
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

  private track<T>(work: Promise<T>): Promise<T> {
    return this.work.track(work);
  }

  dispose(): void {
    this.work.dispose();
    this.notifications.unsubscribe();
    this.writerLedgerEffects.dispose();
    this.writerBackstop.dispose();
  }

  async drain(): Promise<void> {
    await Promise.all([this.writerLedgerEffects.drain(), this.writerBackstop.drain()]);
    await this.work.drain();
  }

  private writerPolicy(channelId: string): ChannelWriterPolicy | undefined {
    return this.options.policy.writerPolicy(channelId);
  }

  notifyWriterBackstop(channelId: string): void {
    if (this.authorityPhase() !== "live" || !this.authorityStorageReady || !this.terminalProved) {
      this.writerBackstopNotice.delete(channelId);
      return;
    }
    const snapshot = this.snapshots.writerBackstopSnapshot(channelId);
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
      (epoch) => this.capabilities.postingMaterial(channelId, epoch),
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
    const heldWriter = this.capabilities.postingMaterial(channelId, active.epoch);
    const posting =
      heldWriter && writerGroupKey(heldWriter.secret, hexToBytes(channelId), active.epoch).pk === active.writer
        ? heldWriter
        : undefined;
    const certifier = this.capabilities.certifier(channelId, active.epoch);
    const needWriter = (mayPost && !posting?.certificate) || (manages && !posting);
    const needCertifier = manages && (!certifier || getPublicKey(certifier) !== active.certifier);
    if (!needWriter && !needCertifier) return;
    const plane = channelAccessPlane(this.material, channelId);
    const key = channelAccessGroupKey(plane.root, hexToBytes(channelId), plane.rootEpoch);
    const info: PlaneInfo = { type: "channel-access", channelId, epoch: branch.root_epoch, convKey: key.convKey };
    if (this.writerDeliveryReplays.size >= 32) return;
    const job = Promise.resolve().then(async () => {
      const rows = await this.ingest.readAccessEvidence(info, key.pk, branch);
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
        await this.ingest.applyChannelAccess(info, wrap);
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
    if (this.disposed || this.sealed || this.work.size >= 256) {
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
      const signal = this.work.coordinateSignal(initial, scope.signal);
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
    const snapshot = this.snapshots.writerBackstopSnapshot(channelId);
    if (!snapshot || !sameMaterialCoordinate(state.material, this.material)) return;
    return {
      coordinate: snapshot.rootAddress,
      controlAddress: this.keys.control.pk,
      plane: channelAccessPlane(this.material, channelId),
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
          const snapshot = this.snapshots.writerBackstopSnapshot(id);
          const coverage = snapshot && writerDeliveryCoverage(snapshot);
          const window = snapshot?.ledger?.windows.find((entry) => entry.epoch === active.epoch);
          const fresh = added.some((member) =>
            window?.stops.has(member) ||
            (snapshot?.members.get(member)?.wasWriter && coverage?.mintComplete && !coverage.mintWriters.has(member))
          );
          if (fresh || !this.capabilities.holdsCertifier(id, active.epoch)) await this.mintChannelWriters(id);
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
    const plane = channelAccessPlane(this.material, channelId);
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
    const secret = this.capabilities.postingMaterial(channelId, active.epoch)?.secret;
    const certifier = this.capabilities.certifier(channelId, active.epoch);
    if (!secret || !certifier) return;
    if (
      writerGroupKey(secret, hexToBytes(channelId), active.epoch).pk !== active.writer ||
      getPublicKey(certifier) !== active.certifier
    ) return;
    const plane = channelAccessPlane(this.material, channelId);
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
