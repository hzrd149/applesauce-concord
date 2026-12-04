import type { Debugger, EventStore } from "applesauce-core";
import { generateSecretKey, sha256 } from "../../helpers/crypto-provider.ts";
import type { RelayPool } from "applesauce-relay";
import type { ISigner } from "applesauce-signers";
import { bytesToHex, hexToBytes, utf8ToBytes } from "@noble/hashes/utils.js";
import {
  BehaviorSubject,
  combineLatest,
  map,
  merge,
  type Observable,
  of,
  share,
  shareReplay,
  type Subscription,
  switchMap,
} from "rxjs";
import { canonicalJson } from "../../helpers/community-list.ts";
import { buildChannelRekey, controlPairScope, deriveChannelKeys } from "../../helpers/keys.ts";
import {
  channelRotationAuthority,
  channelRotationVac,
  communityChannelPermissions,
  refoundAuthority,
} from "../../helpers/permissions.ts";
import {
  type ChannelKey,
  type CommunityState,
  type ConcordPrivateChannelStatus,
  type JoinMaterial,
  PERM,
  type VerifiedControlHead,
} from "../../types.ts";
import type { CommunityRuntime } from "../runtime/community-runtime.ts";
import type { DiagnosticsSink } from "../runtime/diagnostics.ts";
import type { StreamSigners } from "../runtime/auth.ts";
import type { Publisher } from "../runtime/publisher.ts";
import { requirePublishAck } from "../runtime/required-publish.ts";
import type { MaterialCapabilityChange, MaterialLedger } from "../runtime/material-ledger.ts";
import type { AccountCleanupCoordinator } from "../storage/cleanup-coordinator.ts";
import { materialRemovalHooks, privateCapabilityCleanupFingerprint } from "../runtime/material-cleanup.ts";
import type { ConcordEnvelopePartition, ConcordEnvelopeStore } from "../storage/envelopes/store.ts";
import type { PrivateWriteProofIndex } from "../storage/key-value/private-write-proofs.ts";
import { acceptedPredecessor } from "../sync/capabilities.ts";
import { archiveMaterial, controlBranchScope, explicitAncestors } from "../sync/historical.ts";
import { sameMaterialCoordinate } from "../sync/root-coordinate.ts";
import type { ChannelEphemerals } from "./ephemerals.ts";
import {
  ConcordPrivateChannel,
  type PrivateChannelAuthority,
  type PrivateChannelKeyCommit,
  type PrivateChannelRemoval,
  type PrivateChannelWriterChat,
} from "./private-channel.ts";
import { moderationAuthority } from "./messaging.ts";
import type { ChannelAdmission } from "./channel-admissions.ts";
import { type ValueStream, valueStream } from "../runtime/value-stream.ts";
import type { WriterCapabilityStore } from "./writer-capabilities.ts";
import type { WriterPolicy } from "./writer-policy.ts";
import { channelPartition } from "../storage/envelopes/partitions.ts";
import { PrivateEraRetention } from "./private/era-retention.ts";
import type { ChannelSyncPolicies } from "./sync-policy.ts";

/** A private capability commit couples the child effect to the owning ledger's synchronous install. */
export interface PrivateChannelMaterialStage {
  install(material: JoinMaterial): void;
}

/** The community facts private-channel hosting reads. */
export type PrivateChannelRuntime = Pick<
  CommunityRuntime,
  | "authority"
  | "phase"
  | "authorityPhase"
  | "lifecycle"
  | "terminalProved"
  | "authorityPending"
  | "ready"
  | "assertActive"
>;

/** Accepted Control as private channels read it; readiness is separate from the first readable projection. */
class PrivateChannelAuthorityView {
  /** Accepted Control, sync phase or authority readiness moved. */
  readonly changes$: Observable<unknown>;

  constructor(private readonly runtime: PrivateChannelRuntime) {
    this.changes$ = combineLatest([runtime.authority.state$, runtime.phase, runtime.authority.authority$]);
  }

  get state$(): Observable<CommunityState> {
    return this.runtime.authority.state$;
  }

  get current(): CommunityState {
    return this.runtime.authority.current.state;
  }

  get present(): boolean {
    return this.runtime.lifecycle.active;
  }

  get rotationReady(): boolean {
    return this.present && this.runtime.authority.hydrated && !this.runtime.authorityPending();
  }

  get live(): boolean {
    return this.runtime.authorityPhase.value === "live";
  }

  get removalReady(): boolean {
    return this.rotationReady && this.runtime.terminalProved.value;
  }

  ready(): Promise<void> {
    return this.runtime.ready();
  }

  assertActive(): void {
    this.runtime.assertActive();
  }
}

interface PrivateChannelHostOptions {
  channelSync?: ChannelSyncPolicies;
  /** The community clock every child channel's sync folds judge time-bounded evidence against. */
  now?: () => number;
  pubkey: string;
  signer: ISigner;
  pool: RelayPool;
  eventStore: EventStore;
  log: Debugger;
  historySync: "off" | "background";
  protocolRelays(): string[];
  transportRelays: Observable<string[]>;
  bans: Observable<Set<string>>;
  ledger: MaterialLedger<PrivateChannelMaterialStage>;
  runtime: PrivateChannelRuntime;
  store: Pick<ConcordEnvelopeStore, "partition" | "partitionState">;
  cleanup: Pick<AccountCleanupCoordinator, "blocked" | "waitForCleanup" | "begin" | "handOff">;
  /** The persisted write proofs this account verified on its accepted branch. */
  writeProofs: Pick<PrivateWriteProofIndex, "load" | "save">;
  diagnostics: Pick<DiagnosticsSink, "report">;
  signals: ChannelEphemerals;
  /** Posting policy, delivered writer capabilities and scoped admission every private engine's writer chat reads. */
  writerChat: {
    policy: Pick<WriterPolicy, "writerPolicy">;
    capabilities: Pick<WriterCapabilityStore, "postingMaterial" | "readHistory">;
    scopedAccess: PrivateChannelWriterChat["scopedAccess"];
  };
  /** Update shared derived state around the coupled child effect, without another material mutation. */
  installMaterial(material: JoinMaterial, install: () => void): void;
  storageEffects: {
    opened(id: string, partition: ConcordEnvelopePartition): void;
    fence(id: string): void;
    removed(id: string): void;
    /** An already admitted partition acquisition outside the private engine path. Never wait for cleanup itself. */
    pendingOpen?(id: string): Promise<ConcordEnvelopePartition> | undefined;
  };
}

interface CapabilityChange {
  validate?(held: JoinMaterial): boolean;
  capability?: MaterialCapabilityChange;
  persistEvidence?(): Promise<void>;
  evidenceRecoveryKey?: string;
  install?(): void;
}

interface PrivateChannelGenesis {
  operation?: import("../runtime/write-operation.ts").WriteOperation;
  assertAuthorityEffect(): void;
  vacFor(actor: string): Promise<[string, string, string] | undefined>;
  transport(): string[];
  signers: Pick<StreamSigners, "register">;
  publisher: Pick<Publisher, "sendUnchanged">;
}

/** Most private channel opens (cleanup wait plus partition acquisition) in flight at once; later ones wait their turn. */
const MAX_CONCURRENT_OPENS = 64;

/** Owns scoped private engines and serializes their distinct read, write, conversion and removal capabilities. */
export class PrivateChannelHost {
  #engines = new Map<string, ConcordPrivateChannel>();
  #opens = new Map<string, Promise<void>>();
  #deferredOpens = new Set<string>();
  #acquiring = new Map<string, Promise<ConcordEnvelopePartition>>();
  #closing = new Set<Promise<void>>();
  #work = new Set<Promise<unknown>>();
  #removing = new Map<string, Promise<boolean>>();
  #fenced = new Set<string>();
  readonly #eras: PrivateEraRetention;
  #proofs = new Set<string>();
  #authorityMaterial?: { held: JoinMaterial; authority: JoinMaterial };
  #changes = new BehaviorSubject<void>(undefined);
  #closed = false;

  readonly changes$: Observable<void> = this.#changes.asObservable();
  readonly status$: Observable<ReadonlyMap<string, ConcordPrivateChannelStatus>> = this.changes$.pipe(
    switchMap(() => {
      const entries = [...this.#engines];
      return entries.length
        ? combineLatest(entries.map(([id, engine]) => engine.status$.pipe(map((status) => [id, status] as const))))
          .pipe(map((statuses) => new Map(statuses)))
        : of(new Map<string, ConcordPrivateChannelStatus>());
    }),
    shareReplay({ bufferSize: 1, refCount: true }),
  );

  /** Every open engine's admissions, merged; emitted synchronously from the admitting engine. */
  readonly admission$: Observable<ChannelAdmission> = this.changes$.pipe(
    switchMap(() => merge(...[...this.#engines.values()].map((engine) => engine.admission$))),
    share(),
  );

  readonly #authority: PrivateChannelAuthorityView;
  readonly #engineSubs = new Map<ConcordPrivateChannel, Subscription>();

  constructor(private readonly options: PrivateChannelHostOptions) {
    this.#authority = new PrivateChannelAuthorityView(options.runtime);
    this.#eras = new PrivateEraRetention({
      restored: options.ledger.current.material.channels.map(({ id }) => id),
      changes$: combineLatest([
        options.runtime.authority.state$,
        options.runtime.authorityPhase,
        options.ledger.committed$,
      ]),
      state: () => this.#authority.current,
      material: () => this.#material(),
      live: () => this.#authority.live,
      active: () => this.#active(),
      convert: (id, head, original) => this.#retainPrivateEra(id, head, original),
    });
  }

  #material(): JoinMaterial {
    return this.options.ledger.current.material;
  }

  #active(): boolean {
    return !this.#closed && this.#authority.present;
  }

  get(id: string): ConcordPrivateChannel | undefined {
    return this.#engines.get(id);
  }

  /** Retry optional historical reads in every open private channel. */
  retryHistory(): void {
    for (const engine of this.#engines.values()) engine.retryHistory();
  }

  fenced(id: string): boolean {
    return this.#fenced.has(id);
  }

  #blocked(id: string): boolean {
    return this.fenced(id) || this.options.cleanup.blocked(this.#material().community_id, id);
  }

  #capability(id: string, channel: CommunityState["channels"][number]): ChannelKey | "historical" | undefined {
    if (channel.deleted || this.#blocked(id)) return;
    const material = this.#material();
    if (channel.private) return material.channels.find((key) => key.id === id);
    return material.private_history?.some((read) => read.channel_id === id) ? "historical" : undefined;
  }

  /** Read-only startup may open capable channels but cannot retire or erase on a provisional Control view. */
  reconcile(channels: CommunityState["channels"] = this.#authority.current.channels, readOnly = false): void {
    if (!this.#active()) return;
    const authority = this.#authority;
    const material = this.#material();
    if (!readOnly && authority.removalReady) {
      const { controlVerification } = authority.current;
      const ids = new Set([
        ...material.channels.map(({ id }) => id),
        ...material.private_history?.map(({ channel_id }) => channel_id) ?? [],
      ]);
      for (const id of ids) {
        const removal = controlVerification?.removals.get(id);
        if (!removal || this.#blocked(id)) continue;
        void this.#remove(
          id,
          "revocation",
          undefined,
          () =>
            authority.rotationReady && sameMaterialCoordinate(this.#material(), material) &&
            authority.current.controlVerification?.removals.get(id)?.hash === removal.hash,
        ).catch((error) => this.options.diagnostics.report({ stage: "storage-cleanup", key: id, error }));
      }
    }
    const retained = new Set<string>();
    for (const channel of channels) {
      const id = channel.channel_id;
      const capability = this.#capability(id, channel);
      if (!capability && !(this.#eras.converting(id) && !channel.deleted && !this.#blocked(id))) continue;
      retained.add(id);
      if (capability !== undefined && !this.#engines.has(id)) this.#open(id, capability);
    }
    if (!readOnly) {
      for (const id of this.#engines.keys()) if (!retained.has(id) && !this.#removing.has(id)) this.retire(id);
    }
  }

  /** Replan only after the account journal confirms the affected scope is unblocked. */
  resumeAfterCleanup(): void {
    if (!this.#active()) return;
    const { community_id } = this.#material();
    for (const id of this.#fenced) {
      if (!this.#removing.has(id) && !this.options.cleanup.blocked(community_id, id)) {
        this.#fenced.delete(id);
        // A failed or superseded removal may have already shut down the child.
        this.retire(id);
      }
    }
    this.reconcile();
  }

  /** The capability `id` would open with now, or undefined once it may no longer open. */
  #currentCapability(id: string): ChannelKey | "historical" | undefined {
    const channel = this.#authority.current.channels.find((row) => row.channel_id === id);
    return this.#active() && channel ? this.#capability(id, channel) : undefined;
  }

  #open(id: string, capability: ChannelKey | "historical"): void {
    if (this.#opens.has(id)) return;
    if (this.#opens.size >= MAX_CONCURRENT_OPENS) {
      // Parked by id (so bounded by the channel list) and replanned when a running open settles.
      this.#deferredOpens.add(id);
      return;
    }
    this.#deferredOpens.delete(id);
    const name = channelPartition(id);
    const communityId = this.#material().community_id;
    const currentCapability = () => this.#currentCapability(id);
    const work = (async () => {
      await this.options.cleanup.waitForCleanup(communityId, id);
      if (currentCapability() !== capability) return;
      const acquiring = this.options.store.partition(name, true);
      this.#acquiring.set(id, acquiring);
      const partition = await acquiring.finally(() => this.#acquiring.delete(id));
      if (currentCapability() !== capability) return;
      this.options.storageEffects.opened(id, partition);
      this.#spawn(id, partition, capability);
    })();
    // Tracked through its settlement, so drain() also sees the opens it replans.
    const tracked = work.catch((error) => this.options.diagnostics.report({ stage: "storage-cleanup", key: id, error }))
      .finally(() => {
        this.#opens.delete(id);
        // A rekey or conversion may have arrived while the old open was parked.
        const planned = currentCapability();
        if (planned && planned !== capability && !this.#engines.has(id)) this.#open(id, planned);
        this.#openDeferred();
      });
    this.#opens.set(id, tracked);
  }

  /** Start parked opens that still have a capability, up to the concurrency bound. */
  #openDeferred(): void {
    for (const id of this.#deferredOpens) {
      if (this.#opens.size >= MAX_CONCURRENT_OPENS) return;
      this.#deferredOpens.delete(id);
      const planned = this.#currentCapability(id);
      if (planned !== undefined && !this.#engines.has(id)) this.#open(id, planned);
    }
  }

  #spawn(id: string, partition: ConcordEnvelopePartition, capability: ChannelKey | "historical"): void {
    const {
      bans,
      eventStore,
      historySync,
      log,
      pool,
      pubkey,
      signer,
      transportRelays,
    } = this.options;
    const protocolRelays = this.options.protocolRelays;
    const engine: ConcordPrivateChannel = new ConcordPrivateChannel({
      ...(capability === "historical" ? { channelId: id, historical: true } : { channelKey: capability }),
      partition,
      now: this.options.now,
      sharedSync: this.options.channelSync,
      historySync,
      signer,
      pubkey,
      pool,
      eventStore,
      bans,
      logger: log.extend("channel").extend(id.slice(0, 8)),
      transportRelays,
      get relays() {
        return protocolRelays();
      },
      authority: this.#authorityFor(id),
      cleanupBlocked: () => this.#blocked(id),
      commitRemoval: (evidence) =>
        this.#engines.get(id) === engine && evidence.generation === partition.lease.generation
          ? this.#remove(id, "revocation", evidence)
          : Promise.resolve(false),
      commitKeyChange: (key, guards) =>
        this.commitKeyChange(key, {
          proof: guards.proof,
          validate: () => this.#engines.get(id) === engine && !this.#blocked(id) && guards.validate(),
          install: () => guards.install(),
        }),
      writerChat: this.#writerChat(id),
    });
    this.#engines.set(id, engine);
    this.#engineSubs.set(
      engine,
      engine.ephemeral$.subscribe(({ decoded }) => {
        this.options.signals.offer(
          id,
          decoded.rumor,
          () => this.#active() && this.#engines.get(id) === engine && !this.#blocked(id),
        );
      }),
    );
    this.#changes.next();
    this.#reportWork(id, engine.start());
  }

  /**
   * One engine's authority snapshot over the accepted Control view and held material. Emits whenever accepted Control,
   * sync phase or authority readiness moves; `.value` always reads the current material. Predicates are rebuilt only
   * when their inputs change, so a snapshot is stable between changes.
   */
  #writerChat(id: string): PrivateChannelWriterChat {
    const { policy, capabilities, scopedAccess } = this.options.writerChat;
    return {
      policy: () => policy.writerPolicy(id),
      postingMaterial: (epoch) => capabilities.postingMaterial(id, epoch),
      readHistory: () => capabilities.readHistory(id),
      scopedAccess,
    };
  }

  #authorityFor(id: string): ValueStream<PrivateChannelAuthority> {
    const authority = this.#authority;
    const { pubkey } = this.options;
    const deny = () => false;
    let display: {
      state: CommunityState;
      canManageMetadata: (author: string) => boolean;
      canModerate: PrivateChannelAuthority["canModerate"];
    } | undefined;
    let rotation: {
      state: CommunityState;
      ready: boolean;
      isAuthorized: (rotator: string) => boolean;
      canRemoveSelf: (rotator: string) => boolean;
    } | undefined;
    let snapshot: PrivateChannelAuthority | undefined;
    const read = (): PrivateChannelAuthority => {
      const material = this.#material();
      const authorityMaterial = this.authorityMaterial();
      const state = authority.current;
      const ready = authority.rotationReady;
      if (display?.state !== state) {
        display = {
          state,
          canManageMetadata: refoundAuthority(state, PERM.MANAGE_METADATA),
          canModerate: moderationAuthority(state, id),
        };
      }
      if (rotation?.state !== state || rotation.ready !== ready) {
        // CORD-04: even a permitted rotator must strictly outrank the member they remove.
        rotation = {
          state,
          ready,
          isAuthorized: ready ? channelRotationAuthority(state) : deny,
          canRemoveSelf: ready ? channelRotationAuthority(state, pubkey) : deny,
        };
      }
      if (
        snapshot?.material !== material || snapshot.authorityMaterial !== authorityMaterial ||
        snapshot.isAuthorized !== rotation.isAuthorized || snapshot.canModerate !== display.canModerate
      ) {
        snapshot = {
          material,
          authorityMaterial,
          isAuthorized: rotation.isAuthorized,
          canRemoveSelf: rotation.canRemoveSelf,
          verifyVac: channelRotationVac(state),
          canManageMetadata: display.canManageMetadata,
          canModerate: display.canModerate,
        };
      }
      return snapshot;
    };
    return valueStream(read, authority.changes$.pipe(map(read)));
  }

  #reportWork(id: string, work: Promise<unknown>): void {
    this.#work.add(work);
    const finish = () => this.#work.delete(work);
    void work.then(finish, (error) => {
      finish();
      this.options.diagnostics.report({ stage: "storage-cleanup", key: id, error });
    });
  }

  retire(id: string): void {
    const engine = this.#engines.get(id);
    if (!engine) return;
    this.#engines.delete(id);
    this.#engineSubs.get(engine)?.unsubscribe();
    this.#engineSubs.delete(engine);
    engine.dispose();
    const work = engine.drain();
    this.#closing.add(work);
    void work.finally(() => this.#closing.delete(work)).catch(() => {});
    this.#changes.next();
  }

  refreshForCommunityEpoch(): void {
    for (const [id, engine] of this.#engines) this.#reportWork(id, engine.refreshForCommunityEpoch());
  }

  /** Apply channel-owned message policy without stopping required rekey/access evidence. */
  refreshSync(id: string): void {
    this.#engines.get(id)?.refreshSync();
  }

  /** Terminal authority stops admission, but accepted cleanup remains owned by the account journal. */
  seal(): void {
    this.#closed = true;
    this.#eras.dispose();
    this.#deferredOpens.clear();
    for (const id of this.#engines.keys()) this.retire(id);
  }

  dispose(): void {
    this.seal();
    this.#changes.complete();
  }

  async drain(): Promise<void> {
    while (this.#opens.size || this.#closing.size || this.#work.size || this.#removing.size) {
      await Promise.allSettled([...this.#opens.values(), ...this.#closing, ...this.#work, ...this.#removing.values()]);
    }
  }

  /** CORD-06 §3: private Rekey authority only includes the accepted branch's proven ancestors. */
  authorityMaterial(): JoinMaterial {
    const held = this.#material();
    if (this.#authorityMaterial?.held !== held) {
      const ancestors = explicitAncestors(held);
      if (!ancestors.length && held.prev_root === undefined && !controlBranchScope(held)) {
        const predecessor = acceptedPredecessor(held);
        if (predecessor) ancestors.push(predecessor);
      }
      const coordinates = new Set(ancestors.map(controlPairScope));
      const held_roots = (held.held_roots ?? []).filter((root) => {
        if (root.candidate_id !== undefined) return false;
        try {
          return coordinates.has(controlPairScope(archiveMaterial(held, root)));
        } catch {
          return false;
        }
      });
      this.#authorityMaterial = { held, authority: { ...held, held_roots } };
    }
    return this.#authorityMaterial.authority;
  }

  async #propose(
    initial: JoinMaterial,
    reconcile: (held: JoinMaterial) => JoinMaterial | undefined,
    change: CapabilityChange = {},
  ): Promise<boolean> {
    const result = await this.options.ledger.propose({
      initial,
      validate: ({ material }) => this.#active() && (change.validate?.(material) ?? true),
      reconcile: ({ material: held }) => {
        const material = reconcile(held);
        if (!material) return;
        return {
          material,
          staged: { install: (actual) => this.options.installMaterial(actual, change.install ?? (() => {})) },
        };
      },
      capability: change.capability,
      persistEvidence: change.persistEvidence,
      evidenceRecoveryKey: change.evidenceRecoveryKey,
    });
    if (result.kind === "installed") return true;
    if ("error" in result && result.error !== undefined) throw result.error;
    if (["failed", "unknown", "blocked", "overflow"].includes(result.kind)) {
      throw new Error(`material persistence ${result.kind}`);
    }
    return false;
  }

  /** CORD-05 §6: merge a Direct Invite or channel grant without replacing held current keys on redelivery. */
  async receive(keys: readonly ChannelKey[]): Promise<boolean> {
    if (!this.#active()) return false;
    await this.#authority.ready();
    const allowed = (key: ChannelKey) => {
      const state = this.#authority.current;
      if (state.controlVerification?.removals.has(key.id) || this.#blocked(key.id)) return false;
      const expected = state.channels.find((row) => row.channel_id === key.id);
      return !expected || (expected.private && !expected.deleted &&
        (expected.sealedEpoch === undefined || Number(expected.sealedEpoch) === key.epoch));
    };
    let selected: ChannelKey[] = [];
    return await this.#propose(this.#material(), (held): JoinMaterial | undefined => {
      const channels = new Map(held.channels.map((channel) => [channel.id, channel]));
      selected = [];
      for (const key of keys) {
        if (!channels.has(key.id) && allowed(key)) {
          channels.set(key.id, key);
          selected.push(key);
        }
      }
      return selected.length ? { ...held, channels: [...channels.values()] } : undefined;
    }, {
      validate: () => selected.every(allowed),
      install: () => {
        if (this.#authority.live) queueMicrotask(() => this.reconcile());
      },
    });
  }

  /** Publish Roles v2 channel genesis, then persist the first write capability under the same authority. */
  async mint(id: string, name: string, action: PrivateChannelGenesis): Promise<void> {
    const authority = this.#authority;
    const { pubkey, signer } = this.options;
    const operation = action.operation;
    operation?.check();
    if (operation) await operation.wait(authority.ready());
    else await authority.ready();
    authority.assertActive();
    const initial = this.#material();
    const rolesV2 = Boolean(authority.current.everyone);
    const assertCurrent = () => {
      operation?.check();
      authority.assertActive();
      if (rolesV2) action.assertAuthorityEffect();
      const state = authority.current;
      if (
        !this.#active() || this.#blocked(id) ||
        !sameMaterialCoordinate(this.#material(), initial) || Boolean(state.everyone) !== rolesV2 ||
        (rolesV2 && !refoundAuthority(state, PERM.MANAGE_CHANNELS)(pubkey))
      ) throw new Error("private Channel authority changed during creation");
    };
    const key: ChannelKey = { id, name, epoch: 1, key: bytesToHex(generateSecretKey()) };
    if (rolesV2) {
      const pending = buildChannelRekey(initial, { id, name, epoch: 0, key: initial.community_root }, signer, {
        self: pubkey,
        recipients: [pubkey, initial.owner],
        newKey: hexToBytes(key.key),
        vac: operation ? await operation.wait(action.vacFor(pubkey)) : await action.vacFor(pubkey),
        assertCurrent,
      });
      const plan = operation ? await operation.wait(pending) : await pending;
      action.signers.register([plan.rekeyKey]);
      for (const wrap of plan.rekeyWraps) {
        assertCurrent();
        requirePublishAck(
          "private channel genesis",
          await action.publisher.sendUnchanged(action.transport(), wrap, assertCurrent, undefined, operation),
        );
      }
    }
    const proof = this.prepareWriteEvidence(initial, key);
    operation?.commit();
    if (
      !await this.#propose(
        initial,
        (held) =>
          held.channels.some((channel) => channel.id === id)
            ? undefined
            : { ...held, channels: [...held.channels, key] },
        {
          validate: () => {
            assertCurrent();
            return true;
          },
          persistEvidence: proof?.persistEvidence,
          evidenceRecoveryKey: proof?.evidenceRecoveryKey,
          install: proof?.install,
        },
      )
    ) throw new Error("private channel mint superseded");
  }

  /** CORD-03 §2: conversion retires posting authority without erasing permitted private-era history. */
  #retainPrivateEra(id: string, head: VerifiedControlHead, original: ChannelKey): Promise<unknown> {
    const authority = this.#authority;
    const work = this.#propose(this.#material(), (held) => held, {
      capability: { kind: "convert-private-to-public", channelId: id, beforeMs: head.edition.rumor.created_at * 1000 },
      validate: (held) =>
        authority.live && authority.current.controlVerification?.heads.get(id)?.hash === head.hash &&
        authority.current.channels.some((entry) => entry.channel_id === id && !entry.deleted && !entry.private) &&
        canonicalJson(held.channels.find((entry) => entry.id === id)) === canonicalJson(original),
      install: () => this.#engines.get(id)?.setHistorical(),
    }).catch((error) => this.options.diagnostics.report({ stage: "material-persist", key: id, error }));
    this.#reportWork(id, work);
    return work;
  }

  async persistChannelKey(key: ChannelKey, check?: () => void): Promise<void> {
    if (
      !await this.commitKeyChange(key, {
        validate: () => {
          check?.();
          return true;
        },
        install: () => {},
      })
    ) {
      throw new Error("channel material transition superseded");
    }
  }

  /** Commit a verified key transition only while its authority and original capability still hold. */
  async commitKeyChange(key: ChannelKey, guards: PrivateChannelKeyCommit): Promise<boolean> {
    await this.#authority.ready();
    this.#authority.assertActive();
    if (!this.#active()) return false;
    const initial = this.#material();
    const original = initial.channels.find((channel) => channel.id === key.id);
    if (!original || this.#blocked(key.id)) return false;
    const rekeyAuthor = deriveChannelKeys(initial, original).nextRekey[0]?.key.pk;
    const proof = rekeyAuthor && guards.proof?.rekeyAuthor === rekeyAuthor
      ? this.prepareWriteEvidence(initial, key)
      : undefined;
    return await this.#propose(initial, (held) => ({
      ...held,
      channels: held.channels.map((channel) => channel.id === key.id ? key : channel),
    }), {
      validate: (held) =>
        !this.#blocked(key.id) &&
        canonicalJson(held.channels.find((channel) => channel.id === key.id)) === canonicalJson(original) &&
        guards.validate(),
      persistEvidence: proof?.persistEvidence,
      evidenceRecoveryKey: proof?.evidenceRecoveryKey,
      install: () => {
        proof?.install();
        guards.install();
      },
    });
  }

  /** A verified delivery may adopt only on the exact branch and while the local recipient can still read it. */
  async adoptDeliveredKey(key: ChannelKey, branch: JoinMaterial): Promise<void> {
    const proof = this.prepareWriteEvidence(branch, key);
    await this.#propose(branch, (held) => {
      const expected = held.channels.find((entry) => entry.id === key.id);
      if (expected && expected.epoch >= key.epoch) return;
      return { ...held, channels: [...held.channels.filter((entry) => entry.id !== key.id), key] };
    }, {
      validate: (held) =>
        held === branch && !this.#blocked(key.id) &&
        ((communityChannelPermissions(this.#authority.current, key.id, this.options.pubkey) ?? 0n) &
            PERM.VIEW_CHANNEL) !== 0n,
      persistEvidence: proof?.persistEvidence,
      evidenceRecoveryKey: proof?.evidenceRecoveryKey,
      install: () => {
        proof?.install();
        const engine = this.#engines.get(key.id);
        if (engine && engine.epoch$.value !== key.epoch) this.retire(key.id);
      },
    });
  }

  async leave(id: string): Promise<void> {
    if (!await this.#remove(id, "leave")) throw new Error("private channel removal superseded");
    await this.options.cleanup.waitForCleanup(this.#material().community_id, id);
  }

  #remove(
    id: string,
    reason: "leave" | "revocation",
    evidence?: PrivateChannelRemoval,
    validateRemoval?: () => boolean,
  ): Promise<boolean> {
    const existing = this.#removing.get(id);
    if (existing) return existing;
    if (!this.#active()) return Promise.resolve(false);
    const initial = this.#material();
    const { community_id: communityId } = initial;
    const before = privateCapabilityCleanupFingerprint(initial, id);
    this.#fenced.add(id);
    const engine = this.#engines.get(id);
    if (!evidence) engine?.fenceAccess();
    this.options.storageEffects.fence(id);
    const work = Promise.resolve().then(async () => {
      if (!evidence) {
        // A pre-fence open may still create the generation we must erase. Do not
        // await #opens: it can itself be waiting on this cleanup decision.
        await Promise.allSettled([
          this.#acquiring.get(id),
          this.options.storageEffects.pendingOpen?.(id),
        ]);
      }
      const generation = evidence?.generation ??
        (await this.options.store.partitionState(channelPartition(id)))?.generation;
      const cleanup = materialRemovalHooks(this.options.cleanup, { communityId, channelId: id, reason, generation });
      const installed = await this.#propose(initial, (held) => held, {
        capability: {
          kind: "remove-private-channel",
          channelId: id,
          reason: reason === "leave" ? "leave" : "revoked",
          cleanup,
        },
        validate: (held) =>
          privateCapabilityCleanupFingerprint(held, id) === before &&
          (evidence?.validate() ?? true) && (validateRemoval?.() ?? true),
        install: () => {
          evidence?.install();
          this.options.storageEffects.removed(id);
          this.retire(id);
        },
      });
      // Never await child drain or erasure from the child revocation callback.
      if (installed || !this.options.cleanup.blocked(communityId, id)) {
        this.#fenced.delete(id);
        if (!installed && !evidence) this.retire(id);
      }
      return installed;
    });
    const tracked = work.finally(() => this.#removing.delete(id));
    this.#removing.set(id, tracked);
    return tracked;
  }

  /** CORD-06 §3: an inherited sibling-only key is readable, not a winning write capability. */
  assertPrivateWrite(id: string): void {
    const material = this.#material();
    if (this.#blocked(id)) throw new Error("private channel storage cleanup pending");
    const scope = controlBranchScope(material);
    if (!scope || material.prev_root === undefined) return;
    const key = material.channels.find((channel) => channel.id === id);
    if (!key || this.#proofs.has(writeProof(scope, key))) return;
    throw new Error("private channel write awaits a key verified on the accepted branch");
  }

  async restoreWriteProofs(): Promise<void> {
    const material = this.#material();
    if (!controlBranchScope(material)) return;
    try {
      const proofs = await this.options.writeProofs.load(this.options.pubkey, material.community_id);
      if (!this.#active()) return;
      for (const proof of proofs) this.#proofs.add(proof);
    } catch (error) {
      if (this.#active()) this.options.diagnostics.report({ stage: "material-persist", error });
    }
  }

  prepareWriteEvidence(
    material: JoinMaterial,
    key: ChannelKey,
  ): { evidenceRecoveryKey: string; persistEvidence(): Promise<void>; install(): void } | undefined {
    const scope = controlBranchScope(material);
    if (!scope) return;
    const proof = writeProof(scope, key);
    return {
      evidenceRecoveryKey: `private-write:${proof}`,
      persistEvidence: () => this.#saveProof(proof),
      install: () => {
        this.#proofs.add(proof);
      },
    };
  }

  async #saveProof(proof: string): Promise<void> {
    const { cleanup, writeProofs, pubkey } = this.options;
    const { community_id } = this.#material();
    if (cleanup.blocked(community_id)) throw new Error("community storage cleanup pending");
    if (this.#proofs.has(proof)) return;
    const write = writeProofs.save(pubkey, community_id, [...this.#proofs, proof]);
    this.#work.add(write);
    try {
      await write;
    } finally {
      this.#work.delete(write);
    }
  }
}

function writeProof(scope: string, channel: ChannelKey): string {
  return bytesToHex(
    sha256(utf8ToBytes(canonicalJson(["concord/private-write/v1", scope, channel.id, channel.epoch, channel.key]))),
  );
}
