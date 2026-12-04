// Initiating a Refounding is deliberately separate from following one. This owner serializes
// the protected pending slot, while Authority verifies Control and the ledger installs material.
// Planning, artifact publication and losing-root recovery are composed from their own modules.
import { type CommunityClock, foldAt } from "../runtime/clock.ts";
import type { NostrEvent } from "applesauce-core/helpers/event";
import type { PublishResponse } from "applesauce-relay";
import type { ISigner } from "applesauce-signers";
import type { GroupKey } from "../../helpers/crypto.ts";
import { GIFT_WRAP_KIND } from "../../helpers/gift-wrap.ts";
import {
  assertBaseRotationSupported,
  buildRefounding,
  type ConcordKeys,
  deriveConcordKeys,
  readChannelRekey,
} from "../../helpers/keys.ts";
import {
  channelRotationAuthority,
  channelRotationVac,
  isCurrentStaff,
  refoundAuthority,
  vacVerifier,
} from "../../helpers/permissions.ts";
import { parseWritersEdition } from "../../helpers/writers.ts";
import { type CommunityState, type JoinMaterial, PERM } from "../../types.ts";
import type { Debugger } from "applesauce-core";
import { readMembershipSnapshotChunk, type SnapshotIdentity } from "../state/membership-projections.ts";
import { foldControl } from "../../helpers/control.ts";
import { acceptedPredecessor } from "../sync/capabilities.ts";
import { coordinateSignal } from "../sync/coordinate-signal.ts";
import { decodeReceivedWrap } from "../sync/receive.ts";
import { LosingRootRecovery } from "./losing-root-recovery.ts";
import type { PendingRefoundingStore } from "./pending-refounding-store.ts";
import { type RefoundingProof, type RefoundingProofPort, RefoundingProofRetryError } from "./refounding-proof.ts";
export { createRefoundingProofPort } from "./refounding-proof.ts";
import {
  discardRefusedRefounding,
  isCompletedRefounding,
  isLosingRefounding,
  isPreparedSuccessor,
  pendingPreparationFingerprint,
  preparationFingerprint,
  type PreparationView,
  preparedSuccessorMaterial,
  refoundingRecipients,
  type RefoundingRequest,
  rememberPreparedChannelSecrets,
  resumedRequest,
  storedRefoundingRefusal,
} from "./refounding-pending.ts";
import {
  preparationChanged,
  PreparationChangedError,
  RefoundingPlanner,
  sameCoordinate,
  sameMaterial,
  stateIdentity,
  type Vac,
} from "./refounding-planner.ts";
import {
  artifacts,
  type ArtifactWrap,
  mergeEvidence,
  RefoundingPublisher,
  retainedCoverage,
} from "./refounding-publisher.ts";
import { type RefoundingAuthority, RefoundingScope, type RefoundingView } from "./refounding-scope.ts";
import { type ConcordWriteOptions, WriteOperation } from "../runtime/write-operation.ts";
export type { RefoundingAuthority, RefoundingView } from "./refounding-scope.ts";
import {
  type PendingRefoundingRecord,
  type PendingRefoundingRefusal,
  RefoundingPublicationError,
  type RefoundingResult,
} from "./refounding.ts";

/** An initiating service proposes material with a proof check, never writes it directly. */
export interface RefoundingProposal {
  readonly kind: "root" | "retain-losing-root" | "repair-channels";
  readonly initial: JoinMaterial;
  readonly next: ConcordKeys;
  readonly assertCurrent: () => void;
}

/** Inputs to the internal Refounding owner; network, authority and material have separate owners. */
export interface RefoundingInitiatorOptions {
  /** Local, exact-key evidence of explicit legacy channel deliveries. */
  readonly legacyRecipients?: import("../storage/key-value/legacy-channel-recipients.ts").LegacyChannelRecipients;
  /** The community clock Control folds judge time-bounded evidence against; the wall clock when omitted. */
  now?: CommunityClock;
  readonly actor: string;
  readonly signer: ISigner;
  readonly rekeySigner: ISigner;
  readonly store: Pick<PendingRefoundingStore, "load" | "save" | "updateStage" | "remove" | "archive">;
  /** The community runtime's gates and installed material, plus the Refounding-specific authority reads. */
  readonly authority: RefoundingAuthority;
  readonly publisher: {
    protocolRelays(): string[];
    transportRelays(): string[];
    register(keys: GroupKey[]): void;
    /** Send the exact signed envelope, without a new seal, rewrap or local echo. */
    publish(relays: string[], wrap: NostrEvent, assertCurrent: () => void): Promise<PublishResponse[]>;
  };
  readonly ledger: {
    /** Retains ownership through persistence and any restoration. Runs the check at commit boundaries. */
    propose(proposal: RefoundingProposal): Promise<boolean>;
  };
  /** Optional developer logger for discarded pending work. */
  readonly log?: Debugger;
  readonly proofs: RefoundingProofPort;
  readonly hooks: {
    /** Repair writer delivery when the bundled rotation needs a writer for the installed root. */
    finishWriter(channelId: string, assertCurrent: () => void): Promise<void>;
    ingestRepair(channelId: string, wrap: NostrEvent): void;
    /** Durably admit the unchanged, already-acknowledged wraps on the exact installed successor. */
    retainSnapshot(material: JoinMaterial, wraps: readonly NostrEvent[]): Promise<void>;
    /** The locally authored, reopened base was published on the currently installed successor; not relay catch-up. */
    snapshotBasePublished?(material: JoinMaterial, identity: SnapshotIdentity): void;
  };
}

type QueuedAction = { run(): Promise<void>; reject(error: Error): void };

const MAX_WAITING_ACTIONS = 8;

/** Owns Refounding preparation, durable staged publication, and losing-branch repair (CORD-06 §3). */
export class RefoundingInitiator {
  private readonly scope: RefoundingScope;
  private readonly planner: RefoundingPlanner;
  private readonly artifacts: RefoundingPublisher;
  private readonly losing: LosingRootRecovery;
  private readonly waiting: QueuedAction[] = [];
  private running: Promise<void> | undefined;

  constructor(private readonly options: RefoundingInitiatorOptions) {
    this.scope = new RefoundingScope(options.authority);
    this.planner = new RefoundingPlanner(options.actor, (channel) => options.legacyRecipients?.get(channel) ?? []);
    this.artifacts = new RefoundingPublisher(options, this.scope);
    this.losing = new LosingRootRecovery(options, this.scope, this.planner, this.artifacts);
  }

  /** Captures the request at admission; a previously signed request always wins on retry. */
  refound(request: RefoundingRequest & ConcordWriteOptions, options?: ConcordWriteOptions): Promise<RefoundingResult> {
    const operation = WriteOperation.from(options ?? request);
    try {
      operation.check();
    } catch (error) {
      return Promise.reject(error);
    }
    const captured = {
      keep: [...request.keep],
      sever: request.sever,
      exclude: [...request.exclude ?? []],
      channelRekeys: request.channelRekeys?.map(({ channelId, keep }) => ({ channelId, keep: [...keep] })),
    };
    return operation.wait(this.enqueue(async () => {
      operation.check();
      const caller = new AbortController();
      const removeAbort = operation.onAbort((reason) => caller.abort(reason));
      const signal = AbortSignal.any([this.scope.signal, caller.signal]);
      let proof: RefoundingProof | undefined;
      try {
        await this.wait(this.options.authority.ready(), signal);
        this.assertActive();
        operation.check();
        proof = this.options.proofs.open(signal);
        return await this.prepare(captured, proof, operation);
      } finally {
        removeAbort();
        proof?.close();
      }
    }));
  }

  /** Serializes removal against preparation and publication, and only removes refused work. */
  discardPendingRefounding(): Promise<boolean> {
    return this.enqueue(async () => {
      await this.wait(this.options.authority.ready());
      this.assertActive();
      const { store, log } = this.options;
      const proof = this.options.proofs.open(this.scope.signal);
      try {
        let verify = () => {};
        return await discardRefusedRefounding({
          store: {
            load: () => this.wait(store.load(() => this.assertActive())),
            remove: () => {
              this.assertActive();
              proof.assertCurrent();
              verify();
              return store.remove();
            },
          },
          refusal: async (stored) => {
            const check = await this.checkRefusal(stored, proof);
            const reason = check();
            if (reason) await this.wait(proof.revalidateControl(), proof.signal);
            verify = () => {
              if (reason !== check()) throw preparationChanged();
            };
            return reason;
          },
          log,
        });
      } finally {
        proof.close();
      }
    });
  }

  /** Used by Banlist and discard; missing predecessor evidence is not itself grounds for discarding. */
  async refusal(stored: PendingRefoundingRecord): Promise<PendingRefoundingRefusal | undefined> {
    this.assertActive();
    const proof = this.options.proofs.open(this.scope.signal);
    try {
      return (await this.checkRefusal(stored, proof))();
    } finally {
      proof.close();
    }
  }

  private async checkRefusal(stored: PendingRefoundingRecord, proof: RefoundingProof) {
    const check = () => storedRefoundingRefusal(stored, this.preparationView(this.view.state, proof));
    if (check() || isCompletedRefounding(stored, this.material) || isLosingRefounding(stored, this.material)) {
      return check;
    }
    const request = resumedRequest(stored);
    if (!request) return check;
    await this.scope.watchControl(proof, stored);
    await this.loadControl(proof, this.view.state, true);
    const state = await this.resumeState(stored, refoundingRecipients(this.options.actor, request), proof);
    return () => {
      this.assertActive();
      proof.assertCurrent();
      return storedRefoundingRefusal(stored, this.preparationView(state(), proof));
    };
  }

  /** Close admission, abort reads, and reject queued actions immediately; in-flight durable effects still settle. */
  dispose(): void {
    if (!this.scope.close()) return;
    for (const action of this.waiting.splice(0)) action.reject(this.scope.closedError());
  }

  /** Wait for admitted actions and started irreversible effects to settle; callers may impose a drain deadline. */
  async idle(): Promise<void> {
    while (this.running) await this.running;
  }

  private enqueue<T>(work: () => Promise<T>): Promise<T> {
    if (this.scope.signal.aborted) return Promise.reject(this.scope.closedError());
    if (this.waiting.length >= MAX_WAITING_ACTIONS) return Promise.reject(new Error("refounding action queue is full"));
    return new Promise<T>((resolve, reject) => {
      this.waiting.push({
        run: async () => {
          try {
            resolve(await work());
          } catch (error) {
            reject(error);
          }
        },
        reject,
      });
      this.pump();
    });
  }

  private pump(): void {
    if (this.running || this.scope.signal.aborted) return;
    const action = this.waiting.shift();
    if (!action) return;
    this.running = Promise.resolve().then(async () => {
      if (this.scope.signal.aborted) action.reject(this.scope.closedError());
      else await action.run();
    }).finally(async () => {
      await this.scope.settlePreparation();
      this.running = undefined;
      this.pump();
    });
  }

  private assertActive(): void {
    this.scope.assertActive();
  }

  private wait<T>(value: Promise<T>, signal?: AbortSignal): Promise<T> {
    return this.scope.wait(value, signal);
  }

  private get view(): RefoundingView {
    return this.scope.view;
  }

  private get material(): JoinMaterial {
    return this.scope.material;
  }

  /** Load the selected Control heads of `state` into the proof; an optional load only survives activity. */
  private async loadControl(proof: RefoundingProof, state: CommunityState, optional = false): Promise<void> {
    try {
      await this.wait(proof.loadControl(this.view.keys, state));
    } catch (error) {
      this.assertActive();
      if (!optional) throw error;
    }
  }

  /** What a preparation fingerprint is computed over at `state`. */
  private preparationView(state: CommunityState, proof: RefoundingProof): PreparationView {
    const { keys } = this.view;
    return {
      material: keys.material,
      actor: this.options.actor,
      state,
      originals: () => proof.control(state).map((head) => JSON.stringify(head.seal)).sort(),
      evidence: () => proof.evidence(),
    };
  }

  /**
   * The state a stored Refounding resumes against: the live state, or on its exact successor the predecessor Control
   * the preparation was signed over, restored and folded under the installed material.
   */
  private async resumeState(
    stored: PendingRefoundingRecord,
    recipients: readonly string[],
    proof: RefoundingProof,
  ): Promise<() => CommunityState> {
    const live = () => this.view.state;
    if (!stored.preparation || stored.blocked || !isPreparedSuccessor(stored, this.material)) return live;
    try {
      if (
        pendingPreparationFingerprint(stored, this.preparationView(live(), proof), recipients) ===
          stored.preparation.fingerprint
      ) {
        return live;
      }
    } catch { /* A cold successor may not yet have the original seals. */ }
    const prior = acceptedPredecessor(stored.plan.next.material);
    if (!prior) return live;
    const predecessor = deriveConcordKeys(prior, []);
    const keys = deriveConcordKeys(this.material, [], predecessor);
    const signal = proof.signal;
    const alive = () => {
      if (signal.aborted || !isPreparedSuccessor(stored, this.material)) return false;
      try {
        this.assertActive();
        return true;
      } catch {
        return false;
      }
    };
    proof.assertCurrent();
    proof.suspendControl();
    const material$ = this.options.authority.material;
    const restoring = new AbortController();
    try {
      const restore = material$
        ? coordinateSignal(
          material$,
          this.material,
          AbortSignal.any([signal, restoring.signal]),
          (_initial, next) => isPreparedSuccessor(stored, next),
        )
        : signal;
      await this.wait(this.options.authority.restoreControl(keys, predecessor, restore), signal);
    } finally {
      restoring.abort();
    }
    if (!alive()) throw preparationChanged();
    const evidence = await this.wait(
      proof.restoreControl(keys, predecessor, new Set(stored.plan.compactionWraps.map(({ id }) => id))),
      signal,
    );
    const restored = () => {
      const { keys, state } = this.view;
      return isPreparedSuccessor(stored, keys.material)
        ? {
          ...foldControl(
            evidence,
            keys.material,
            state.controlVerification,
            foldAt(this.options.now),
          ),
          members: state.members,
        }
        : state;
    };
    await this.loadControl(proof, restored(), true);
    return restored;
  }

  private async clearCompleted(pending: PendingRefoundingRecord): Promise<RefoundingResult> {
    const { actor, hooks, store } = this.options;
    const assertInstalled = () => {
      this.assertActive();
      if (!isPreparedSuccessor(pending, this.material)) throw preparationChanged();
    };
    assertInstalled();
    if (this.view.state.everyone && refoundAuthority(this.view.state, PERM.MANAGE_CHANNELS)(actor)) {
      const assertWriter = () => {
        assertInstalled();
        if (!refoundAuthority(this.view.state, PERM.MANAGE_CHANNELS)(actor)) throw preparationChanged();
      };
      const info = { type: "control" as const, convKey: pending.plan.next.control.convKey };
      const channels = new Set(pending.plan.compactionWraps.flatMap((wrap) => {
        const decoded = decodeReceivedWrap(wrap, info);
        const ledger = decoded && parseWritersEdition(decoded, pending.communityId);
        const last = ledger &&
          [...ledger.ledger].reverse().find((entry) => entry.kind === "open" || entry.kind === "writer");
        return ledger && last?.kind === "writer" ? [ledger.channelId] : [];
      }));
      for (const channel of channels) {
        assertWriter();
        await hooks.finishWriter(channel, assertWriter);
      }
    }
    assertInstalled();
    if (this.options.legacyRecipients && !this.view.state.everyone) {
      const material = preparedSuccessorMaterial(pending.plan);
      const request = resumedRequest(pending);
      for (const { channelId, keep } of request?.channelRekeys ?? []) {
        const channel = material.channels.find(({ id }) => id === channelId);
        if (channel) {
          await this.options.legacyRecipients.record(
            [channel],
            keep.filter((member) => !pending.preparation?.excluded.includes(member)),
            assertInstalled,
          );
        }
      }
    }
    await store.remove();
    return {
      rotationId: pending.rotationId,
      epoch: pending.plan.newEpoch,
      warnings: pending.warnings,
      evidence: pending.mandatoryEvidence,
      commonRelays: pending.commonRelays,
      unrekeyedMembers: pending.unrekeyedMembers ?? [],
    };
  }

  private async retainSnapshotBase(next: ConcordKeys, wraps: readonly NostrEvent[]): Promise<void> {
    const { actor, hooks } = this.options;
    if (
      !sameCoordinate(next.material, this.material) ||
      next.material.refounder !== actor
    ) return;
    const parts = new Set<number>();
    let base: SnapshotIdentity | undefined;
    for (const wrap of wraps) {
      if (wrap.kind !== GIFT_WRAP_KIND || wrap.pubkey !== next.guestbook.pk) return;
      const event = decodeReceivedWrap(wrap, {
        type: "guestbook",
        convKey: next.guestbook.convKey,
        epoch: next.material.root_epoch,
      });
      const chunk = event?.author === actor ? readMembershipSnapshotChunk(event) : undefined;
      if (!chunk || parts.has(chunk.part)) return;
      const { identity, part } = chunk;
      if (base && (base.id !== identity.id || base.ms !== identity.ms || base.parts !== identity.parts)) return;
      base ??= identity;
      parts.add(part);
    }
    if (!base || base.parts !== parts.size) return;
    const installed = this.material;
    await hooks.retainSnapshot(installed, wraps);
    this.assertActive();
    if (sameCoordinate(installed, this.material)) hooks.snapshotBasePublished?.(this.material, base);
  }

  /** Prepare, persist, and advance a single operation without changing its signed artifacts. */
  private async prepare(
    request: RefoundingRequest,
    proof: RefoundingProof,
    operation: WriteOperation,
  ): Promise<RefoundingResult> {
    const { actor, signer, rekeySigner, store, authority, ledger } = this.options;
    const publisher = this.artifacts;
    const planner = this.planner;
    await this.scope.waitHydrated(proof);
    await this.wait(this.options.legacyRecipients?.load() ?? Promise.resolve(), proof.signal);
    const initial = this.view;
    const initialMaterial = initial.keys.material;
    assertBaseRotationSupported(initialMaterial);
    if (!signer.nip44) throw new Error("this signer can't rotate keys (NIP-44 unsupported)");
    const initialState = stateIdentity(initial.state);
    const active = () => {
      operation.check();
      this.assertActive();
    };
    const stored = await this.wait(store.load(active), proof.signal);
    if (stored) operation.commit();
    await publisher.assertActor(active, proof.signal);
    const now = this.view;
    if (
      (!sameMaterial(initialMaterial, now.keys.material) || stateIdentity(now.state) !== initialState) &&
      !(stored?.preparation && isPreparedSuccessor(stored, now.keys.material))
    ) throw preparationChanged();
    // A losing parent remains immutable; only its branch-only channel secrets can be repaired on the winner.
    if (stored && isLosingRefounding(stored, now.keys.material)) return await this.losing.recover(stored, proof);
    request = (stored && resumedRequest(stored)) ?? request;
    const recipients = refoundingRecipients(actor, request);
    if (!stored) request = planner.bundleChannelRekeys(now, request, recipients);
    const exactSuccessor = stored && isPreparedSuccessor(stored, this.material);
    const immediate = stored && storedRefoundingRefusal(stored, this.preparationView(now.state, proof));
    if (!immediate) {
      await this.scope.watchControl(proof, stored ?? undefined);
      if (!exactSuccessor) await this.scope.waitHydrated(proof);
      await this.loadControl(proof, this.view.state, !!stored);
    }
    if (stored && isCompletedRefounding(stored, this.material)) {
      let same = false;
      try {
        same = pendingPreparationFingerprint(stored, this.preparationView(this.view.state, proof), recipients) ===
          stored.preparation?.fingerprint;
      } catch { /* Without a matching verified fold, skip the optional snapshot. */ }
      if (stored.stage === "snapshot-attempted" || !same || stored.blocked) return await this.clearCompleted(stored);
    }
    const currentState = stored && !immediate
      ? await this.resumeState(stored, recipients, proof)
      : () => this.view.state;
    active();
    const state = currentState();
    const refusal = immediate ?? (stored && storedRefoundingRefusal(stored, this.preparationView(state, proof)));
    if (refusal) throw planner.refusalError(refusal);
    if (exactSuccessor && !state.metadata) throw new Error("pending refounding awaits verified predecessor Control");
    const intent = planner.intent(state, request, recipients);
    const { requests } = intent;
    let prepared = stored;
    const legacyPrior = !stored?.preparation && stored && !isPreparedSuccessor(stored, this.material)
      ? this.material
      : undefined;
    const identity = (current = currentState()) =>
      prepared
        ? pendingPreparationFingerprint(prepared, this.preparationView(current, proof), recipients, legacyPrior)
        : preparationFingerprint(this.preparationView(current, proof), recipients);
    const fingerprint = stored?.preparation?.fingerprint ?? identity();
    let vac: Vac | undefined;
    let assertSignedAuthority = (_current: CommunityState) => {};
    const assertCurrent = () => {
      active();
      for (const { channelId } of requests) authority.assertPrivateWrite(channelId);
      const current = currentState();
      if (proof.signal.reason instanceof RefoundingProofRetryError) {
        // A pre-fold write is retryable; only a visible changed verified selection
        // is enough to abandon already-signed work.
        if (proof.changedSelection(current)) throw preparationChanged();
        proof.assertCurrent();
      }
      let same = false;
      try {
        same = identity(current) === fingerprint;
      } catch { /* Missing authenticated originals invalidates preparation. */ }
      if (!same || !planner.authorizes(current, intent, vac)) throw preparationChanged();
      assertSignedAuthority(current);
      proof.assertCurrent();
    };
    const revalidateControl = () => {
      active();
      return this.wait(proof.revalidateControl(), proof.signal);
    };
    const { keys } = this.view;
    const material = keys.material;
    if (stored) planner.assertStoredCoordinate(stored, keys);
    assertCurrent();
    // Only the captured, normalized protocol relay set counts, even when transport uses extra relays.
    const protocol = stored?.protocolRelays ?? publisher.protocolRelays();
    const transport = publisher.transportRelays();
    if (!prepared) {
      const channelRekeys = planner.channelRekeys(material, intent);
      const heads = proof.control(state);
      vac = await this.wait(authority.vacFor(actor), proof.signal);
      assertCurrent();
      const plan = await this.wait(
        this.scope.ownPreparation(buildRefounding(keys, signer, {
          state,
          recipients,
          self: actor,
          heads,
          channels: state.channels,
          channelRekeys,
          sever: request.sever,
          vac,
          assertCurrent,
        })),
        proof.signal,
      );
      assertCurrent();
      // Open our own blobs before publishing, so the fingerprint can distinguish the exact channel
      // successors installed independently by channel engines from competing channel rotations.
      const channelSecrets = new Map<string, string>();
      const decoded = plan.channelRekeyWraps.flatMap((wrap) => {
        const key = plan.channelRekeyKeys.find(({ pk }) => pk === wrap.pubkey);
        const event = key && decodeReceivedWrap(wrap, { type: "rekey", convKey: key.convKey });
        return event ? [event] : [];
      });
      for (const { channel } of channelRekeys) {
        const successor = await this.wait(
          this.scope.ownPreparation(readChannelRekey(
            channel,
            decoded,
            channelRotationAuthority(state),
            actor,
            rekeySigner,
            undefined,
            channelRotationVac(state),
          )),
          proof.signal,
        );
        assertCurrent();
        if (successor.kind !== "adopt") throw new Error("refounding bundled channel rekey does not retain actor");
        channelSecrets.set(channel.id, successor.next.key);
      }
      rememberPreparedChannelSecrets(plan, channelSecrets);
      prepared = planner.preparedRecord(
        material,
        plan,
        state,
        intent,
        channelRekeys.map((c) => c.channel.id),
        protocol,
        fingerprint,
      );
      await revalidateControl();
      operation.commit();
      await store.save(prepared, assertCurrent);
    }
    let pending = prepared;
    const { plan, rotationId, preparation } = pending;
    if (this.options.legacyRecipients && !state.everyone) {
      const successor = preparedSuccessorMaterial(plan);
      for (const { channelId, keep } of requests) {
        const channel = successor.channels.find(({ id }) => id === channelId);
        if (channel) {
          await this.options.legacyRecipients.record(
            [channel],
            keep.filter((member) => !intent.excluded.has(member)),
            assertCurrent,
          );
        }
      }
    }
    const signedAuthority = [...plan.rekeyWraps, ...plan.channelRekeyWraps].map((wrap) => {
      const root = wrap.pubkey === plan.rekeyKey.pk;
      const key = root ? plan.rekeyKey : plan.channelRekeyKeys.find((k) => k.pk === wrap.pubkey);
      return {
        root,
        citation: planner.rekeyCitation(wrap, key),
      };
    });
    assertSignedAuthority = (current) => {
      if (
        signedAuthority.some(({ root, citation }) =>
          root
            ? !refoundAuthority(current)(actor) || !vacVerifier(current, PERM.BAN)(actor, citation)
            : !channelRotationAuthority(current)(actor) || !channelRotationVac(current)(actor, citation)
        ) ||
        preparation?.recipients.some(({ staff, pubkey }) => staff !== isCurrentStaff(current, pubkey))
      ) throw preparationChanged();
    };
    await this.wait(proof.allowCompaction(plan.next, new Set(plan.compactionWraps.map(({ id }) => id))), proof.signal);
    assertCurrent();
    publisher.register([
      plan.rekeyKey,
      ...plan.channelRekeyKeys,
      ...plan.next.control.signing ? [plan.next.control.signing] : [],
      plan.next.guestbook,
    ]);
    if (!pending.protocolRelays) {
      pending = { ...pending, protocolRelays: protocol };
      await store.save(pending, assertCurrent);
    }
    const roots = artifacts("root-rekey", plan.rekeyWraps);
    const channels = artifacts("channel-rekey", plan.channelRekeyWraps);
    const compaction = artifacts("control-compaction", plan.compactionWraps);
    const coverage = (wraps: ArtifactWrap[]) => retainedCoverage(pending.mandatoryEvidence, wraps, protocol);
    const batch = async (wraps: ArtifactWrap[]) => {
      const attempt = await publisher.publish(
        wraps,
        transport,
        protocol,
        assertCurrent,
        proof.signal,
        revalidateControl,
      );
      pending = { ...pending, mandatoryEvidence: mergeEvidence(pending.mandatoryEvidence, attempt.evidence) };
      try {
        await revalidateControl();
        assertCurrent();
      } catch (error) {
        if (
          !this.scope.signal.aborted &&
          ((!proof.signal.aborted && error instanceof PreparationChangedError) ||
            proof.changedSelection(currentState()))
        ) {
          await store.save({ ...pending, blocked: "stale-preparation" });
          if (proof.signal.aborted) throw preparationChanged();
        }
        throw error;
      }
      await store.save(pending, assertCurrent);
    };
    if (!coverage(roots).accepted) {
      pending = { ...pending, stage: "prepared" };
      await batch([...roots, ...channels]);
      if (!coverage(roots).accepted) {
        throw new RefoundingPublicationError(
          rotationId,
          pending.mandatoryEvidence.filter((row) => row.artifact.kind === "root-rekey"),
        );
      }
    }
    if (pending.stage === "prepared") pending = await store.updateStage(pending, "root-confirmed", {}, assertCurrent);
    const mandatory = [...roots, ...channels, ...compaction];
    if (pending.stage === "root-confirmed" || !coverage(mandatory).accepted) {
      await batch([...channels, ...compaction]);
      const settled = coverage(mandatory);
      if (!settled.accepted) throw new RefoundingPublicationError(rotationId, pending.mandatoryEvidence);
      pending = await store.updateStage(pending, "mandatory-confirmed", {
        commonRelays: settled.commonRelays,
      }, assertCurrent);
    }
    if (pending.stage === "mandatory-confirmed") {
      const successor = preparedSuccessorMaterial(plan);
      const installed = () =>
        isPreparedSuccessor(pending, this.material) &&
        successor.channels.every((channel) =>
          this.material.channels.some((held) =>
            held.id === channel.id && held.key === channel.key && held.epoch === channel.epoch
          )
        );
      if (!installed()) {
        await publisher.assertActor(assertCurrent, proof.signal);
        await revalidateControl();
        const { keys, state } = this.view;
        const next = deriveConcordKeys(successor, state.channels, keys);
        if (
          !await ledger.propose({ kind: "root", next, initial: keys.material, assertCurrent }) &&
          !installed()
        ) throw new Error("refounding adoption superseded");
      }
      await this.scope.waitHydrated(proof);
      pending = await store.updateStage(pending, "adopted", {}, assertCurrent);
    }
    if (pending.stage === "adopted") {
      // Persist intent, not success: an interrupted best-effort snapshot must never be replayed.
      pending = await store.updateStage(pending, "snapshot-attempted", {}, assertCurrent);
      const snapshots = artifacts("guestbook-snapshot", plan.snapshotWraps);
      const attempt = await publisher.publish(
        snapshots,
        transport,
        protocol,
        assertCurrent,
        proof.signal,
        revalidateControl,
      );
      active();
      pending = {
        ...pending,
        warnings: attempt.accepted ? [] : [{
          kind: "guestbook-snapshot-publication",
          rotationId,
          artifactIds: snapshots.map(({ artifact }) => artifact.id),
          evidence: attempt.evidence,
          causes: attempt.evidence.flatMap((row) => row.causes),
        }],
      };
      await store.save(pending, active);
      active();
      if (attempt.accepted) {
        try {
          await this.retainSnapshotBase(plan.next, plan.snapshotWraps);
        } catch {
          // CORD-02 §5: a local coverage receipt is advisory; it cannot gate Refounding.
        }
      }
    }
    return await this.clearCompleted(pending);
  }
}
