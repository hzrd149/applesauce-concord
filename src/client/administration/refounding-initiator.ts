// Initiating a Refounding is deliberately separate from following one. This owner serializes
// the protected pending slot, while Authority verifies Control and the ledger installs material.
import type { NostrEvent } from "applesauce-core/helpers/event";
import { mergeRelaySets } from "applesauce-core/helpers/relays";
import type { PublishResponse } from "applesauce-relay";
import type { ISigner } from "applesauce-signers";
import { bytesToHex, hexToBytes } from "@noble/hashes/utils.js";
import { canonicalJson } from "../../helpers/community-list.ts";
import { foldControl } from "../../helpers/control.ts";
import type { GroupKey } from "../../helpers/crypto.ts";
import { GIFT_WRAP_KIND } from "../../helpers/gift-wrap.ts";
import {
  assertBaseRotationSupported,
  buildChannelRekey,
  buildRefounding,
  type ConcordKeys,
  deriveConcordKeys,
  readChannelRekey,
  readRekey,
} from "../../helpers/keys.ts";
import {
  channelRotationAuthority,
  channelRotationVac,
  communityChannelPermissions,
  isCurrentStaff,
  refoundAuthority,
  vacVerifier,
} from "../../helpers/permissions.ts";
import {
  base64ToBytes,
  decodeWrappedKey,
  findBlob,
  groupRotations,
  parseRekeyResult,
  rekeyLocator,
} from "../../helpers/rekey.ts";
import { parseWritersEdition } from "../../helpers/writers.ts";
import { type CommunityState, type JoinMaterial, PERM } from "../../types.ts";
import type { ConcordDiagnostic } from "../runtime/diagnostics.ts";
import { readMembershipSnapshotChunk, type SnapshotIdentity } from "../state/membership-projections.ts";
import type { CommunityRuntime } from "../runtime/community-runtime.ts";
import { acceptedPredecessor } from "../sync/capabilities.ts";
import { coordinateSignal } from "../sync/coordinate-signal.ts";
import { explicitAncestors } from "../sync/historical.ts";
import { decodeReceivedWrap } from "../sync/receive.ts";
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
  refoundingRecipients,
  type RefoundingRequest,
  rememberPreparedChannelSecrets,
  resumedRequest,
  storedRefoundingRefusal,
} from "./refounding-pending.ts";
import {
  evaluateCommonRelayCoverage,
  type PendingRefoundingRecord,
  type PendingRefoundingRefusal,
  type RefoundingArtifact,
  type RefoundingArtifactEvidence,
  type RefoundingArtifactPublication,
  RefoundingPublicationError,
  type RefoundingResult,
} from "./refounding.ts";

/** A verified view's material, projections, and matching key capabilities. */
export interface RefoundingView {
  readonly keys: ConcordKeys;
  readonly state: CommunityState;
}

/** An initiating service proposes material with a proof check, never writes it directly. */
export interface RefoundingProposal {
  readonly kind: "root" | "retain-losing-root" | "repair-channels";
  readonly initial: JoinMaterial;
  readonly next: ConcordKeys;
  readonly assertCurrent: () => void;
}

/** What Refounding reads of the community beyond the runtime's gates; `material` is optional for tests. */
export type RefoundingAuthority =
  & Pick<CommunityRuntime, "ready" | "assertActive">
  & Partial<Pick<CommunityRuntime, "material">>
  & {
    waitHydrated?(signal: AbortSignal): Promise<void>;
    current(): RefoundingView;
    /** Verify/cache just these two Control coordinates and route authenticated Dissolution first. `signal` aborts
     *  with the proof's reason, or with a coordinate-change reason once the preparation no longer matches. */
    restoreControl(current: ConcordKeys, prior: ConcordKeys, signal: AbortSignal): Promise<void>;
    vacFor(actor: string): Promise<Vac | undefined>;
    assertPrivateWrite(channelId: string): void;
  };

/** Inputs to the internal Refounding owner; network, authority and material have separate owners. */
export interface RefoundingInitiatorOptions {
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
  readonly diagnostics: { report(diagnostic: ConcordDiagnostic): void };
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

type Vac = [string, string, string];
type ArtifactWrap = { artifact: RefoundingArtifact; wrap: NostrEvent };
type QueuedAction = { run(): Promise<void>; reject(error: Error): void };

const MAX_WAITING_ACTIONS = 8;
const MAX_CONCURRENT_ARTIFACTS = 8;

class PreparationChangedError extends Error {
  constructor() {
    super("refounding preparation changed; operation blocked");
  }
}

function preparationChanged(): Error {
  return new PreparationChangedError();
}

function stateIdentity(state: CommunityState): string {
  return JSON.stringify(
    state,
    (_key, value) =>
      value instanceof Map || value instanceof Set ? [...value] : typeof value === "bigint" ? value.toString() : value,
  );
}

function sameCoordinate(left: JoinMaterial, right: JoinMaterial): boolean {
  const fields = ["community_id", "owner", "owner_salt", "community_root", "root_epoch", "control_pk"] as const;
  return fields.every((field) => left[field] === right[field]);
}

function artifacts(kind: RefoundingArtifact["kind"], wraps: NostrEvent[]): ArtifactWrap[] {
  return wraps.map((wrap) => ({ artifact: { id: wrap.id, kind }, wrap }));
}

function retainedCoverage(evidence: RefoundingArtifactEvidence[], wraps: ArtifactWrap[], relays: string[]) {
  return evaluateCommonRelayCoverage(
    wraps.map(({ artifact }) => ({
      artifact,
      responses: (evidence.find((row) => row.artifact.id === artifact.id && row.artifact.kind === artifact.kind)
        ?.acceptedRelays ?? []).map((from) => ({ from, ok: true })),
    })),
    relays,
  );
}

function mergeEvidence(previous: RefoundingArtifactEvidence[], attempt: RefoundingArtifactEvidence[]) {
  return [
    ...previous.filter((old) => !attempt.some((row) => row.artifact.id === old.artifact.id)),
    ...attempt.map((row) => {
      const old = previous.find((candidate) => candidate.artifact.id === row.artifact.id);
      if (!old) return row;
      const relays = row.relays.map((r) =>
        old.acceptedRelays.includes(r.relay) ? { ...r, status: "accepted" as const } : r
      );
      return {
        ...row,
        relays,
        acceptedRelays: relays.filter((r) => r.status === "accepted").map((r) => r.relay),
        causes: [...old.causes, ...row.causes],
      };
    }),
  ];
}

/** Owns Refounding preparation, durable staged publication, and losing-branch repair (CORD-06 §3). */
export class RefoundingInitiator {
  private readonly stop = new AbortController();
  private readonly waiting: QueuedAction[] = [];
  private running: Promise<void> | undefined;

  constructor(private readonly options: RefoundingInitiatorOptions) {}

  /** Captures the request at admission; a previously signed request always wins on retry. */
  refound(request: RefoundingRequest): Promise<RefoundingResult> {
    const captured = {
      keep: [...request.keep],
      exclude: [...request.exclude ?? []],
      channelRekeys: request.channelRekeys?.map(({ channelId, keep }) => ({ channelId, keep: [...keep] })),
    };
    return this.enqueue(async () => {
      await this.wait(this.options.authority.ready());
      this.assertActive();
      const proof = this.options.proofs.open(this.stop.signal);
      try {
        return await this.prepare(captured, proof);
      } finally {
        proof.close();
      }
    });
  }

  /** Serializes removal against preparation and publication, and only removes refused work. */
  discardPendingRefounding(): Promise<boolean> {
    return this.enqueue(async () => {
      await this.wait(this.options.authority.ready());
      this.assertActive();
      const { store, diagnostics } = this.options;
      const proof = this.options.proofs.open(this.stop.signal);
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
          diagnostics,
        });
      } finally {
        proof.close();
      }
    });
  }

  /** Used by Banlist and discard; missing predecessor evidence is not itself grounds for discarding. */
  async refusal(stored: PendingRefoundingRecord): Promise<PendingRefoundingRefusal | undefined> {
    this.assertActive();
    const proof = this.options.proofs.open(this.stop.signal);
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
    await this.watchControl(proof, stored);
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
    if (this.stop.signal.aborted) return;
    this.stop.abort();
    for (const action of this.waiting.splice(0)) action.reject(this.closedError());
  }

  /** Wait for admitted actions and started irreversible effects to settle; callers may impose a drain deadline. */
  async idle(): Promise<void> {
    while (this.running) await this.running;
  }

  private enqueue<T>(work: () => Promise<T>): Promise<T> {
    if (this.stop.signal.aborted) return Promise.reject(this.closedError());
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
    if (this.running || this.stop.signal.aborted) return;
    const action = this.waiting.shift();
    if (!action) return;
    this.running = Promise.resolve().then(async () => {
      if (this.stop.signal.aborted) action.reject(this.closedError());
      else await action.run();
    }).finally(() => {
      this.running = undefined;
      this.pump();
    });
  }

  private closedError(): Error {
    // Preserve the owning Authority's distinction between dissolution and disposal.
    try {
      this.options.authority.assertActive();
    } catch (error) {
      if (error instanceof Error) return error;
    }
    return new Error("community disposed");
  }

  private assertActive(): void {
    if (this.stop.signal.aborted) throw this.closedError();
    this.options.authority.assertActive();
  }

  // Abandon only read/preparation work. This deliberately never races an accepted save,
  // ledger proposal, publish or removal; those effects may complete after cancellation.
  private async wait<T>(value: Promise<T>, signal = this.stop.signal): Promise<T> {
    let onAbort!: () => void;
    const abort = new Promise<never>((_resolve, reject) => {
      onAbort = () => reject(this.stop.signal.aborted ? this.closedError() : signal.reason);
      signal.addEventListener("abort", onAbort, { once: true });
      if (signal.aborted) onAbort();
    });
    try {
      return await Promise.race([value, abort]);
    } finally {
      signal.removeEventListener("abort", onAbort);
    }
  }

  private get view(): RefoundingView {
    return this.options.authority.current();
  }

  private get material(): JoinMaterial {
    return this.view.keys.material;
  }

  private async assertActor(assertCurrent: () => void, signal = this.stop.signal): Promise<void> {
    assertCurrent();
    if (await this.wait(this.options.signer.getPublicKey(), signal) !== this.options.actor) {
      throw new Error("refounding signer does not match actor");
    }
    assertCurrent();
  }

  private async loadControl(proof: RefoundingProof, state: CommunityState, optional = false): Promise<void> {
    try {
      await this.wait(proof.loadControl(this.view.keys, state));
    } catch (error) {
      this.assertActive();
      if (!optional) throw error;
    }
  }

  private async watchControl(proof: RefoundingProof, stored?: PendingRefoundingRecord): Promise<void> {
    const { keys } = this.view;
    const routes = [keys, ...explicitAncestors(keys.material).map((material) => deriveConcordKeys(material, []))];
    await this.wait(
      proof.watchControl(routes, new Set(stored?.plan.compactionWraps.map(({ id }) => id))),
      proof.signal,
    );
  }

  private async waitHydrated(proof: RefoundingProof): Promise<void> {
    const wait = this.options.authority.waitHydrated;
    if (wait) await this.wait(wait(proof.signal), proof.signal);
    this.assertActive();
    proof.assertCurrent();
  }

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

  private async resumeState(stored: PendingRefoundingRecord, recipients: readonly string[], proof: RefoundingProof) {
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
    await store.remove();
    return {
      rotationId: pending.rotationId,
      epoch: pending.plan.newEpoch,
      warnings: pending.warnings,
      evidence: pending.mandatoryEvidence,
      commonRelays: pending.commonRelays,
    };
  }

  private async publish(
    wraps: ArtifactWrap[],
    transport: string[],
    protocol: string[],
    assertCurrent: () => void,
    signal = this.stop.signal,
    revalidate?: () => Promise<void>,
  ) {
    await this.assertActor(assertCurrent, signal);
    const publications: RefoundingArtifactPublication[] = [];
    let cursor = 0;
    const send = async () => {
      while (cursor < wraps.length) {
        const index = cursor++;
        const { artifact, wrap } = wraps[index];
        try {
          await revalidate?.();
          assertCurrent();
          publications[index] = {
            artifact,
            responses: await this.options.publisher.publish(transport, wrap, assertCurrent),
          };
        } catch (cause) {
          publications[index] = { artifact, responses: [], cause };
        }
      }
    };
    // Retain every ack needed for the common-majority proof without exhausting Publisher admission.
    await Promise.all(Array.from({ length: Math.min(wraps.length, MAX_CONCURRENT_ARTIFACTS) }, send));
    return evaluateCommonRelayCoverage(publications, protocol);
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
  private async prepare(request: RefoundingRequest, proof: RefoundingProof): Promise<RefoundingResult> {
    const { actor, signer, rekeySigner, store, authority, publisher, ledger } = this.options;
    await this.waitHydrated(proof);
    const initial = this.view;
    const initialMaterial = initial.keys.material;
    assertBaseRotationSupported(initialMaterial);
    if (!signer.nip44) throw new Error("this signer can't rotate keys (NIP-44 unsupported)");
    const initialState = stateIdentity(initial.state);
    const active = () => this.assertActive();
    const stored = await this.wait(store.load(active));
    await this.assertActor(active);
    const now = this.view;
    const sameMaterial = (left: JoinMaterial, right: JoinMaterial) =>
      canonicalJson({ ...left, held_roots: left.held_roots ?? [] }) ===
        canonicalJson({ ...right, held_roots: right.held_roots ?? [] });
    if (
      (!sameMaterial(initialMaterial, now.keys.material) || stateIdentity(now.state) !== initialState) &&
      !(stored?.preparation && isPreparedSuccessor(stored, now.keys.material))
    ) throw preparationChanged();
    // A losing parent remains immutable; only its branch-only channel secrets can be repaired on the winner.
    if (stored && isLosingRefounding(stored, now.keys.material)) return await this.recoverLosing(stored, proof);
    request = (stored && resumedRequest(stored)) ?? request;
    const recipients = refoundingRecipients(actor, request);
    if (!stored && now.state.everyone) {
      const requested = new Map((request.channelRekeys ?? []).map(({ channelId, keep }) => [channelId, keep]));
      const bundled = now.state.channels.flatMap((channel) => {
        if (!channel.private || !now.keys.material.channels.some(({ id }) => id === channel.channel_id)) return [];
        const entitled = recipients.filter((member) => this.canReceiveChannel(now.state, channel.channel_id, member));
        if ((requested.get(channel.channel_id) ?? []).some((member) => !entitled.includes(member))) {
          throw new Error("bundled private channel rotation includes an ineligible recipient");
        }
        if (!entitled.includes(actor)) {
          throw new Error("cannot safely rotate a held private channel without current access");
        }
        return [{ channelId: channel.channel_id, keep: entitled }];
      });
      request = { ...request, channelRekeys: bundled };
    }
    const exactSuccessor = stored && isPreparedSuccessor(stored, this.material);
    const immediate = stored && storedRefoundingRefusal(stored, this.preparationView(now.state, proof));
    if (!immediate) {
      await this.watchControl(proof, stored ?? undefined);
      if (!exactSuccessor) await this.waitHydrated(proof);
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
    if (refusal) {
      const why = refusal === "other-epoch"
        ? "pending refounding epoch does not match current material"
        : "refounding preparation changed; pending operation blocked";
      throw new Error(`${why}; remove it with discardPendingRefounding()`);
    }
    if (exactSuccessor && !state.metadata) throw new Error("pending refounding awaits verified predecessor Control");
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
      if (
        !same || !refoundAuthority(current)(actor) ||
        (vac !== undefined && !vacVerifier(current, PERM.BAN)(actor, vac)) ||
        (requests.length && !channelRotationAuthority(current)(actor)) ||
        (!!current.everyone &&
          requests.some(({ channelId, keep }) =>
            keep.some((member) => !recipients.includes(member) || !this.canReceiveChannel(current, channelId, member))
          )) ||
        [...excluded].some((target) =>
          !refoundAuthority(current, PERM.BAN, target)(actor) ||
          (requests.length && !channelRotationAuthority(current, target)(actor))
        )
      ) throw preparationChanged();
      assertSignedAuthority(current);
      proof.assertCurrent();
    };
    const revalidateControl = () => {
      active();
      return this.wait(proof.revalidateControl(), proof.signal);
    };
    const { keys } = this.view;
    const material = keys.material;
    if (stored) {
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
    assertCurrent();
    // Only the captured, normalized protocol relay set counts, even when transport uses extra relays.
    const protocol = stored?.protocolRelays ?? mergeRelaySets(publisher.protocolRelays());
    const transport = publisher.transportRelays();
    if (!prepared) {
      const channelRekeys = requests.flatMap(({ channelId, keep }) => {
        const channel = material.channels.find((c) => c.id === channelId);
        return channel
          ? [{ channel, recipients: [...new Set([actor, ...keep])].filter((pk) => !excluded.has(pk)) }]
          : [];
      });
      const heads = proof.control(state);
      vac = await this.wait(authority.vacFor(actor), proof.signal);
      assertCurrent();
      const plan = await this.wait(
        buildRefounding(keys, signer, {
          state,
          recipients,
          self: actor,
          heads,
          channels: state.channels,
          channelRekeys,
          vac,
          assertCurrent,
        }),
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
          readChannelRekey(
            channel,
            decoded,
            channelRotationAuthority(state),
            actor,
            rekeySigner,
            undefined,
            channelRotationVac(state),
          ),
          proof.signal,
        );
        assertCurrent();
        if (successor.kind !== "adopt") throw new Error("refounding bundled channel rekey does not retain actor");
        channelSecrets.set(channel.id, successor.next.key);
      }
      rememberPreparedChannelSecrets(plan, channelSecrets);
      prepared = {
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
        preparation: {
          fingerprint,
          request: JSON.stringify({
            recipients: [...recipients].sort(),
            excluded: [...excluded].sort(),
            channels: requests.map((c) => [c.channelId, [...new Set(c.keep)].sort()]).sort(),
          }),
          recipients: recipients.map((pubkey) => ({ pubkey, staff: isCurrentStaff(state, pubkey) })),
          excluded: [...excluded],
          channelIds: channelRekeys.map((c) => c.channel.id),
        },
      };
      await revalidateControl();
      await store.save(prepared, assertCurrent);
    }
    let pending = prepared;
    const { plan, rotationId, preparation } = pending;
    const signedAuthority = [...plan.rekeyWraps, ...plan.channelRekeyWraps].map((wrap) => {
      const root = wrap.pubkey === plan.rekeyKey.pk;
      const key = root ? plan.rekeyKey : plan.channelRekeyKeys.find((k) => k.pk === wrap.pubkey);
      return {
        permission: root ? PERM.BAN : PERM.MANAGE_CHANNELS,
        citation: this.rekeyCitation(wrap, key),
      };
    });
    assertSignedAuthority = (current) => {
      if (
        signedAuthority.some(({ permission, citation }) =>
          !refoundAuthority(current, permission)(actor) || !vacVerifier(current, permission)(actor, citation)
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
      const attempt = await this.publish(wraps, transport, protocol, assertCurrent, proof.signal, revalidateControl);
      pending = { ...pending, mandatoryEvidence: mergeEvidence(pending.mandatoryEvidence, attempt.evidence) };
      try {
        await revalidateControl();
        assertCurrent();
      } catch (error) {
        if (
          !this.stop.signal.aborted &&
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
      if (!isPreparedSuccessor(pending, this.material)) {
        await this.assertActor(assertCurrent, proof.signal);
        await revalidateControl();
        const { keys, state } = this.view;
        const next = deriveConcordKeys(plan.next.material, state.channels, keys);
        if (
          !await ledger.propose({ kind: "root", next, initial: keys.material, assertCurrent }) &&
          !isPreparedSuccessor(pending, this.material)
        ) throw new Error("refounding adoption superseded");
      }
      await this.waitHydrated(proof);
      pending = await store.updateStage(pending, "adopted", {}, assertCurrent);
    }
    if (pending.stage === "adopted") {
      // Persist intent, not success: an interrupted best-effort snapshot must never be replayed.
      pending = await store.updateStage(pending, "snapshot-attempted", {}, assertCurrent);
      const snapshots = artifacts("guestbook-snapshot", plan.snapshotWraps);
      const attempt = await this.publish(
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

  private canReceiveChannel(state: CommunityState, channel: string, member: string): boolean {
    return (member === this.options.actor || member === state.material.owner || state.members.has(member)) &&
      ((communityChannelPermissions(state, channel, member) ?? 0n) & PERM.VIEW_CHANNEL) !== 0n;
  }

  private rekeyCitation(wrap: NostrEvent, key: GroupKey | undefined): Vac | undefined {
    const decoded = key && decodeReceivedWrap(wrap, { type: "rekey", convKey: key.convKey });
    const parsed = decoded && parseRekeyResult(decoded);
    if (!parsed || parsed.kind !== "parsed" || parsed.value.rotator !== this.options.actor) throw preparationChanged();
    return parsed.value.vac;
  }

  /** CORD-06 §3: reissue authenticated branch-only secrets on the winning chain, not the losing base artifacts. */
  private async recoverLosing(record: PendingRefoundingRecord, proof: RefoundingProof): Promise<RefoundingResult> {
    const { actor, signer, rekeySigner, store, authority, publisher, ledger, hooks } = this.options;
    let pending = record;
    let authenticatedWinner = false;
    let fingerprint = stateIdentity(this.view.state);
    let material = canonicalJson(this.material);
    const bundled = pending.plan.channelRekeyWraps.length > 0;
    const assertCurrent = () => {
      this.assertActive();
      proof.assertCurrent();
      const { keys, state } = this.view;
      if (
        canonicalJson(keys.material) !== material || stateIdentity(state) !== fingerprint ||
        !refoundAuthority(state)(actor) ||
        (bundled && !channelRotationAuthority(state)(actor)) ||
        (pending.preparation?.excluded ?? []).some((target) =>
          !refoundAuthority(state, PERM.BAN, target)(actor) ||
          (bundled && !channelRotationAuthority(state, target)(actor))
        )
      ) throw new Error("losing refounding recovery changed; operation blocked");
    };
    const refresh = () => {
      const view = this.view;
      fingerprint = stateIdentity(view.state);
      material = canonicalJson(view.keys.material);
      assertCurrent();
    };
    const revalidateWinner = async () => {
      this.assertActive();
      await this.wait(proof.revalidateControl(), proof.signal);
      await this.wait(proof.revalidateWinner(), proof.signal);
      assertCurrent();
    };
    try {
      assertCurrent();
      await this.watchControl(proof);
      await this.waitHydrated(proof);
      assertCurrent();
      // Reopen the actual signed winning evidence at the parent's continuity point. Epoch/root alone is not proof.
      const priorMaterial = acceptedPredecessor(this.material);
      const signedPrior = acceptedPredecessor(pending.plan.next.material);
      if (
        !priorMaterial || !signedPrior || priorMaterial.root_epoch !== pending.priorEpoch ||
        !sameCoordinate(priorMaterial, signedPrior) || priorMaterial.control_root !== signedPrior.control_root
      ) throw new Error("losing refounding winner continuity unavailable");
      const { state } = this.view;
      // This is a fresh authentication of the installed winner, not an epoch walk. A retained
      // sibling (even one previously authenticated) must not stand in for its missing wire.
      const priorKeys = deriveConcordKeys({ ...priorMaterial, held_roots: [] }, state.channels);
      const events = await this.wait(proof.winner(priorKeys, record.plan.rekeyKey.pk), proof.signal);
      assertCurrent();
      const proofSigner: ISigner = {
        getPublicKey: () => rekeySigner.getPublicKey(),
        signEvent: (event) => rekeySigner.signEvent(event),
        nip44: rekeySigner.nip44 && {
          encrypt: (pk, content) => rekeySigner.nip44!.encrypt(pk, content),
          decrypt: async (pk, content) => {
            assertCurrent();
            const result = await this.wait(rekeySigner.nip44!.decrypt(pk, content), proof.signal);
            assertCurrent();
            return result;
          },
        },
      };
      const winner = await this.wait(
        readRekey(
          priorKeys,
          events,
          refoundAuthority(state),
          actor,
          proofSigner,
          state.channels,
          refoundAuthority(state, PERM.BAN, actor),
          vacVerifier(state, PERM.BAN),
          undefined,
          state,
        ),
        proof.signal,
      );
      await revalidateWinner();
      if (
        winner.kind !== "adopt" || !sameCoordinate(winner.next.material, this.material) ||
        winner.next.material.control_root !== this.material.control_root ||
        (this.material.refounder !== undefined && winner.next.material.refounder !== this.material.refounder)
      ) {
        throw new Error("losing refounding winner not authenticated");
      }
      authenticatedWinner = true;
      const losing = pending.plan.next.material;
      if (
        !this.material.held_roots?.some((h) =>
          h.epoch === losing.root_epoch && h.key === losing.community_root &&
          h.control_pk === losing.control_pk && h.control_root === losing.control_root
        )
      ) {
        const { keys, state } = this.view;
        const initial = keys.material;
        const next = deriveConcordKeys(
          {
            ...initial,
            held_roots: [...initial.held_roots ?? [], {
              epoch: losing.root_epoch,
              key: losing.community_root,
              ...(losing.control_pk !== undefined ? { control_pk: losing.control_pk } : {}),
              ...(losing.control_root !== undefined ? { control_root: losing.control_root } : {}),
              ...(losing.prev_root !== undefined ? { prev_root: losing.prev_root } : {}),
              ...(losing.refounder !== undefined ? { refounder: losing.refounder } : {}),
            }],
          },
          state.channels,
          keys,
        );
        await revalidateWinner();
        if (!await ledger.propose({ kind: "retain-losing-root", next, initial, assertCurrent })) {
          throw new Error("losing history commit superseded");
        }
        refresh();
      }
      const protocol = pending.protocolRelays ?? mergeRelaySets(publisher.protocolRelays());
      const grouped = groupRotations(pending.plan.channelRekeyWraps.map((wrap) => {
        const key = pending.plan.channelRekeyKeys.find((key) => key.pk === wrap.pubkey);
        const decoded = key && decodeReceivedWrap(wrap, { type: "rekey", convKey: key.convKey });
        const parsed = decoded && parseRekeyResult(decoded);
        if (!parsed || parsed.kind !== "parsed") throw new Error("invalid losing channel operation");
        return parsed.value;
      }));
      const allCoverage = () => {
        const children = pending.channelRepairs ?? [];
        return retainedCoverage(
          children.flatMap(({ evidence }) => evidence),
          children.flatMap(({ wraps }) => artifacts("channel-rekey", wraps)),
          protocol,
        );
      };
      const needsCommon = !allCoverage().accepted || grouped.length !== pending.channelRepairs?.length;
      for (const set of grouped) {
        assertCurrent();
        const blob = findBlob(set, rekeyLocator(actor, actor, set.scopeIdHex, set.newEpoch));
        if (!blob) throw new Error("losing channel secret unavailable");
        const text = await this.wait(signer.nip44!.decrypt(actor, blob.wrapped), proof.signal);
        assertCurrent();
        const secret = decodeWrappedKey(base64ToBytes(text), hexToBytes(set.scopeIdHex), set.newEpoch);
        const held = this.material.channels.find((channel) => channel.id === set.scopeIdHex);
        if (!held) throw new Error("losing channel predecessor unavailable");
        let repair = pending.channelRepairs?.find((child) => child.next.id === held.id);
        if (!repair && held.key === bytesToHex(secret) && held.epoch === Number(set.newEpoch)) continue;
        if (
          repair && (!sameCoordinate(repair.winner, this.material) ||
            repair.winner.control_root !== this.material.control_root)
        ) throw new Error("channel repair winner changed");
        if (!repair) {
          const preparation = pending.preparation;
          if (!preparation) throw new Error("losing channel membership unavailable");
          const request = JSON.parse(preparation.request) as { channels: Array<[string, string[]]> };
          const membership = request.channels.find(([id]) => id === held.id)?.[1];
          if (!membership) throw new Error("losing channel membership unavailable");
          const recipients = [...new Set([actor, ...membership])].filter((pk) => !preparation.excluded.includes(pk));
          const vac = await this.wait(authority.vacFor(actor), proof.signal);
          assertCurrent();
          if (!vacVerifier(this.view.state, PERM.MANAGE_CHANNELS)(actor, vac)) {
            throw new Error("losing channel recovery authority unavailable");
          }
          const plan = await this.wait(
            buildChannelRekey(this.material, held, signer, {
              self: actor,
              recipients,
              vac,
              newKey: secret,
              assertCurrent,
            }),
            proof.signal,
          );
          assertCurrent();
          repair = {
            winner: structuredClone(this.material),
            predecessor: held,
            next: plan.next,
            rekeyKey: plan.rekeyKey,
            wraps: plan.rekeyWraps,
            evidence: [],
            stage: "prepared",
          };
          pending = {
            ...pending,
            blocked: undefined,
            protocolRelays: protocol,
            channelRepairs: [...pending.channelRepairs ?? [], repair],
          };
          await revalidateWinner();
          await store.save(pending, assertCurrent);
        }
        const savedRepair = repair;
        const saveChild = async (next: typeof savedRepair) => {
          pending = {
            ...pending,
            channelRepairs: pending.channelRepairs!.map((child) => child.next.id === held.id ? next : child),
          };
          await store.save(pending, assertCurrent);
        };
        const wraps = artifacts("channel-rekey", repair.wraps);
        if (!retainedCoverage(repair.evidence, wraps, protocol).accepted || needsCommon) {
          assertCurrent();
          // Replay the signed child's original Grant; never refresh the citation by re-signing.
          const citations = repair.wraps.map((wrap) => this.rekeyCitation(wrap, savedRepair.rekeyKey));
          const assertRepair = () => {
            assertCurrent();
            if (citations.some((vac) => !vacVerifier(this.view.state, PERM.MANAGE_CHANNELS)(actor, vac))) {
              throw new Error("channel repair citation no longer current");
            }
          };
          await revalidateWinner();
          assertRepair();
          publisher.register([repair.rekeyKey]);
          const attempt = await this.publish(
            wraps,
            publisher.transportRelays(),
            protocol,
            assertRepair,
            proof.signal,
            revalidateWinner,
          );
          assertRepair();
          repair = { ...repair, evidence: mergeEvidence(repair.evidence, attempt.evidence) };
          await saveChild(repair);
          if (!retainedCoverage(repair.evidence, wraps, protocol).accepted) {
            throw new RefoundingPublicationError(pending.rotationId, repair.evidence);
          }
        }
        if (repair.stage === "prepared") await saveChild({ ...repair, stage: "confirmed" });
      }
      const common = allCoverage();
      if (pending.channelRepairs?.length && !common.accepted) {
        throw new RefoundingPublicationError(
          pending.rotationId,
          pending.channelRepairs.flatMap((child) => child.evidence),
        );
      }
      // Commit the entire repair set at one material barrier after proving a single common majority.
      const { keys, state: viewState } = this.view;
      const initial = keys.material;
      const channels = initial.channels.map((channel) => {
        const child = pending.channelRepairs?.find((child) => child.next.id === channel.id);
        if (!child || canonicalJson(channel) === canonicalJson(child.next)) return channel;
        if (canonicalJson(channel) !== canonicalJson(child.predecessor)) {
          throw new Error("channel repair predecessor changed");
        }
        return child.next;
      });
      if (canonicalJson(channels) !== canonicalJson(initial.channels)) {
        await this.assertActor(assertCurrent, proof.signal);
        const next = deriveConcordKeys({ ...initial, channels }, viewState.channels, keys);
        await revalidateWinner();
        if (!await ledger.propose({ kind: "repair-channels", next, initial, assertCurrent })) {
          throw new Error("channel repair commit superseded");
        }
        refresh();
      }
      pending = {
        ...pending,
        channelRepairs: pending.channelRepairs?.map((child) => ({ ...child, stage: "adopted" })),
      };
      await revalidateWinner();
      await store.save(pending, assertCurrent);
      assertCurrent();
      for (const child of pending.channelRepairs ?? []) {
        for (const wrap of child.wraps) hooks.ingestRepair(child.next.id, wrap);
      }
      await store.archive(pending, assertCurrent);
      await revalidateWinner();
      await store.remove();
      return {
        rotationId: pending.rotationId,
        epoch: initial.root_epoch,
        warnings: [],
        evidence: pending.channelRepairs?.flatMap((child) => child.evidence) ?? [],
        commonRelays: common.commonRelays,
      };
    } catch (error) {
      if (authenticatedWinner && !proof.signal.aborted && !(error instanceof RefoundingPublicationError)) {
        await store.save({ ...pending, blocked: "stale-preparation" });
      }
      throw error;
    }
  }
}
