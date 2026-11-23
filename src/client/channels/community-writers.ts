import type { Debugger, EventStore } from "applesauce-core";
import type { NostrEvent } from "applesauce-core/helpers/event";
import type { ISigner } from "applesauce-signers";
import { hexToBytes } from "@noble/hashes/utils.js";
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
import { hasChannelKey } from "../../helpers/community.ts";
import { writersLocator } from "../../helpers/crypto.ts";
import type { ConcordKeys, PlaneInfo } from "../../helpers/keys.ts";
import { refoundAuthority } from "../../helpers/permissions.ts";
import {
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
import type { StreamSigners } from "../runtime/auth.ts";
import type { CommunityRuntime } from "../runtime/community-runtime.ts";
import type { ValueStream } from "../runtime/value-stream.ts";
import type { MaterialLedger } from "../runtime/material-ledger.ts";
import type { Publisher } from "../runtime/publisher.ts";
import type { MembershipProjections } from "../state/membership-projections.ts";
import type { AccountCleanupCoordinator } from "../storage/cleanup-coordinator.ts";
import type { EnvelopeRelay } from "../storage/envelopes/database.ts";
import type { ConcordEnvelopePartition } from "../storage/envelopes/store.ts";
import { sharedSyncScheduler } from "../sync/budget.ts";
import type { HistorySync } from "../sync/history-sync.ts";
import { controlPairScope } from "../sync/historical.ts";
import { sameMaterialCoordinate } from "../sync/root-coordinate.ts";
import type { SyncRead } from "../sync/context.ts";
import type { StreamRouteOutcome } from "../sync/sync-stream.ts";
import { WriterEvidenceReread } from "../sync/writer-evidence-reread.ts";
import { openChannelAccess } from "./access-delivery.ts";
import type { ChannelAccess } from "./channel-access.ts";
import type { PrivateChannelHost, PrivateChannelMaterialStage } from "./private-channel-host.ts";
import {
  type WriterBackstopAction,
  WriterBackstopCoordinator,
  type WriterBackstopHost,
  type WriterBackstopSnapshot,
} from "./writer-backstop.ts";
import { WriterLedgerEffects, type WriterLedgerEffectSnapshot } from "./writer-ledger-effects.ts";
import type { WriterCapabilityStore } from "./writer-capabilities.ts";
import { ChannelAccessIngest } from "./channel-access-ingest.ts";
import { ChannelAccessEvidence, channelAccessPlane, WriterSnapshots } from "./writer-snapshot.ts";
import { WriterWork } from "./writer-work.ts";
import { WriterDeliveryService } from "./writer-delivery-service.ts";
import { type SelfDeleteProof, WriterWriteRoute } from "./writer-write-route.ts";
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
  /** The backstop's own durable attempt storage and error sink, handed to it unchanged. */
  backstop: Pick<WriterBackstopHost, "storage" | "onError">;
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
  /** Proves a deletion is a historical self-scrub, the only Chat publication allowed after Dissolution. */
  selfDeleteProof: SelfDeleteProof;
  keys(): ConcordKeys;
  partition(name: string): Promise<ConcordEnvelopePartition>;
  transport: WriterTransport;
  /** The accepted authority, read through its value stream, its readiness and its local durability. */
  authority: Pick<CommunityRuntime["authority"], "view$" | "authority$" | "hydrated">;
  runtime: Pick<
    CommunityRuntime,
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

/**
 * Owns the writer ledger effects and the writer backstop, and composes the writer parts they share one lifecycle with:
 * Access ingest, Access delivery and write routing over the shared capability store and posting policy.
 */
export class CommunityWriters {
  private readonly writerLedgerEffects: WriterLedgerEffects;
  private readonly writerBackstop: WriterBackstopCoordinator;
  private readonly writerBackstopNotice = new Map<string, string>();
  /** Sync phase, authority readiness or data coverage moved. */
  private readonly changes$: Observable<unknown>;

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
  /** Access publication: reconciliation after policy writes, read delivery and writer re-service. */
  readonly delivery: WriterDeliveryService;
  /** Write routing, retained read keys and the visibility policy channel access judges by. */
  readonly route: WriterWriteRoute;

  constructor(private readonly options: CommunityWritersOptions) {
    this.work = new WriterWork({ lifecycle: options.runtime.lifecycle, material$: options.transport.material$ });
    this.snapshots = new WriterSnapshots({
      pubkey: options.pubkey,
      view: options.authority.view$,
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
      view: options.authority.view$,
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
    this.notifications.add(options.capabilities.removed$.subscribe((id) => this.writerBackstopNotice.delete(id)));
    this.notifications.add(this.ingest.adopted$.subscribe((id) => this.notifyWriterBackstop(id)));
    this.changes$ = combineLatest([
      options.runtime.phase,
      options.authority.authority$,
      options.transport.coverage,
    ]);
    this.reread = new WriterEvidenceReread({
      source: {
        scheduler: sharedSyncScheduler(options.eventStore),
        sync: options.transport.sync,
        wraps: options.eventStore,
      },
      ingress: {
        retainAccess: (wrap, info) => options.transport.retainAccess(wrap, info),
        route: (info, decoded, report, wire) => options.transport.route(info, decoded, report, wire),
      },
      runtime: { material: options.transport.material$, authorityPhase: options.runtime.authorityPhase },
      work: this.work,
      evidence: {
        planes: () => this.ingest.rolesV2Planes(),
        open: (wrap, channelId) => openChannelAccess(wrap, channelAccessPlane(this.material, channelId)),
        record: (opened) => this.evidence.record(opened.accessAddress, opened.delivery),
        snapshot: (id) => this.snapshots.writerBackstopSnapshot(id, true),
      },
      keys: () => this.keys,
      changes$: this.changes$,
      waitForAuthorityView: (material) => options.waitForAuthorityView(material),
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
    this.delivery = new WriterDeliveryService({
      pubkey: options.pubkey,
      signer: options.signer,
      view: options.authority.view$,
      ledger: options.ledger,
      authorityPhase: options.runtime.authorityPhase,
      assertEffect: () => options.runtime.assertEffect(),
      waitForAuthorityView: (material) => options.waitForAuthorityView(material),
      work: this.work,
      policy: options.policy,
      capabilities: options.capabilities,
      snapshots: this.snapshots,
      ingest: this.ingest,
      effects: this.writerLedgerEffects,
      channelAdministration: options.channelAdministration,
      publisher: options.publisher,
      signers: options.signers,
      relays: () => options.transport.urls(),
      log: options.syncLog,
    });
    this.route = new WriterWriteRoute({
      pubkey: options.pubkey,
      keys: () => this.keys,
      view: options.authority.view$,
      ledger: options.ledger,
      lifecycle: options.runtime.lifecycle,
      work: this.work,
      authorityPhase: options.runtime.authorityPhase,
      terminalProved: options.runtime.terminalProved,
      authority: options.authority,
      assertActive: () => options.runtime.assertActive(),
      assertEffect: () => options.runtime.assertEffect(),
      policy: options.policy,
      capabilities: options.capabilities,
      delivery: this.delivery,
      channelAccess: options.channelAccess,
      privateChannels: options.privateChannels,
      history: options.history,
      membership: options.membership,
      cleanup: options.cleanup,
      selfDeleteProof: options.selfDeleteProof,
    });
    this.writerBackstop = new WriterBackstopCoordinator({
      snapshot: (id) =>
        this.authorityPhase() === "live" && this.authorityStorageReady && this.terminalProved
          ? this.snapshots.writerBackstopSnapshot(id)
          : undefined,
      reread: (id, _action, signal) => this.reread.reread(id, signal),
      execute: (id, action, checked, signal) => this.executeWriterBackstop(id, action, checked, signal),
      storage: options.backstop.storage,
      onError: options.backstop.onError,
    });
  }

  private get material(): JoinMaterial {
    return this.options.ledger.current.material;
  }

  private get state(): CommunityState {
    return this.options.authority.view$.value.state;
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
    return this.options.authority.hydrated;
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

  private partition(name: string): Promise<ConcordEnvelopePartition> {
    return this.options.partition(name);
  }

  private track<T>(work: Promise<T>): Promise<T> {
    return this.work.track(work);
  }

  dispose(): void {
    this.work.dispose();
    this.notifications.unsubscribe();
    this.delivery.dispose();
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
      await this.delivery.redeliverChannelWriters(channelId, action.writers, action.managers, assertCurrent);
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
            this.options.authority.view$,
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
}
