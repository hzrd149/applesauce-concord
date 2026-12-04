// Shared epoch selection (CORD-04 §5, CORD-06 §§2–3): the evidence one epoch read accumulates, its exact Control
// dependency requests, the verified fold and the rekey selection that both the compatibility epoch walk
// (`epoch-walk.ts`) and the accepted-current authority read (`current-authority-read.ts`) run.

import { foldAt } from "../runtime/clock.ts";
import { bytesToHex, hexToBytes } from "@noble/hashes/utils.js";
import type { NostrEvent } from "applesauce-core/helpers/event";
import type { ISigner } from "applesauce-signers";

import type { EpochWalkInputs, PlaneIngress, SyncRead } from "./context.ts";
import {
  type ConcordKeys,
  currentBaseRekeys,
  deriveConcordKeys,
  type PlaneInfo,
  readRekey,
  type RekeyCandidateDiagnostic,
  type RekeyOutcome,
} from "../../helpers/keys.ts";
import { foldControl, isDissolution } from "../../helpers/control.ts";
import { readEditionWire } from "../../helpers/edition-wire.ts";
import { epochKeyCommitment, type GroupKey } from "../../helpers/crypto.ts";
import { parseRekeyResult, rekeyLocator, ROOT_SCOPE_HEX } from "../../helpers/rekey.ts";
import { hasMalformedMs } from "../../helpers/stream.ts";
import { refoundAuthority, vacVerifier } from "../../helpers/permissions.ts";
import { syncAuthorBatch } from "./sync-batch.ts";
import type { StreamRouteOutcome } from "./sync-stream.ts";
import {
  type CommunityState,
  type ControlPendingEvidence,
  type ControlVerification,
  type DecodedEvent,
  type HeldRootEntry,
  type JoinMaterial,
  PERM,
} from "../../types.ts";

/** How the walk continues past an epoch. */
export type EpochTransition = "known" | "adopt" | "removed" | "tip" | "cannot-follow" | "dissolved";

/** The outcome of fully syncing one epoch. */
export interface EpochResult {
  /** Authenticated selection inputs and complete pair for commit-time revalidation. */
  selectedTransition?: {
    /** Held predecessor keys, including the verified continuity coordinate. */
    keys: ConcordKeys;
    /** Signed candidate evidence, retaining seal actors and exact Grant citations. */
    events: DecodedEvent[];
    /** The selected real seal signer. */
    rotator: string;
    /** The complete selected pair, never an independently combined read/control root. */
    material: JoinMaterial;
    /** Already-held successor for down-only rereads and capability enrichment. */
    heldNext?: JoinMaterial;
  };
  /** Bounded value-free explanations for parked or rejected rotation candidates. */
  diagnostics?: RekeyCandidateDiagnostic[];
  /** Same-community verified floors for the next epoch or a recreated model. */
  controlVerification?: ControlVerification;
  /** Authenticated decoded control history, including exact historical pins. */
  controlHistory?: DecodedEvent[];
  /** The root epoch that was synced. */
  epoch: number;
  /** The derived keys for this epoch, reused as the `prior` chain link for the next one. */
  keys: ConcordKeys;
  /** How the walk continues past this epoch. */
  transition: EpochTransition;
  /** Present when `transition === "adopt"`: the material for the next epoch. */
  adoptedMaterial?: JoinMaterial;
  /** D-04 re-read (Pitfall 3): present when `transition === "known"` AND this
   *  epoch's already-fetched rekey plane folds to an "adopt" outcome — a sibling
   *  rotation the walk hadn't previously reconsidered. `syncEpochs` compares
   *  `key` against the already-built next-epoch root and cascades the rebuild
   *  only when it is STRICTLY lower (down-only, never re-fork a settled epoch). */
  reReadAdopted?: { key: Uint8Array; epoch: number; material: JoinMaterial };
  /** Number of rumors routed while syncing this epoch. */
  rumors: number;
}

/** The internal epoch walk's context: transport, cancellation, ingress and authority inputs. */
export type EpochWalkContext = SyncRead & PlaneIngress & EpochWalkInputs;

/** Control history and floors carried across the epochs of one walk. */
export interface SyncAttempt {
  /** Authenticated Control history, keyed by author and rumor id. */
  history: Map<string, DecodedEvent>;
  /** Same-community verified floors. */
  verification?: ControlVerification;
  /** Held Control planes an exact dependency may be read from. */
  held: Map<string, PlaneInfo>;
  /** Exact (request, author) dependency reads already issued. */
  requested: Set<string>;
  /** Cumulative claims, including canceled acquisitions; cancellation never refunds this budget. */
  requestCount?: number;
}

/** Bound on retained current authority evidence. */
export const MAX_CURRENT_EVIDENCE: number = 4096;
/** Bound on retained decoded Control proof bytes. */
export const MAX_CONTROL_PROOF_BYTES: number = 16 * 1024 * 1024;

/**
 * Open a walk's Control history from the caller's same-community inputs.
 * @param ctx The walk's authority inputs.
 * @param material The material the walk starts at.
 * @returns A fresh attempt.
 */
export function newAttempt(ctx: EpochWalkInputs, material: JoinMaterial): SyncAttempt {
  const sameCommunity = !ctx.controlVerification || ctx.controlVerification.communityId === material.community_id;
  return {
    history: new Map(
      (sameCommunity ? ctx.controlHistory ?? [] : []).map((event) => [event.author + ":" + event.rumor.id, event]),
    ),
    verification: sameCommunity ? ctx.controlVerification : undefined,
    held: new Map(),
    requested: new Set(),
  };
}

/**
 * Retain one Control event, preferring the copy delivered on the current plane.
 * @param attempt The walk's history.
 * @param event The authenticated Control event.
 * @param current The current Control plane address.
 */
export function retainControl(attempt: SyncAttempt, event: DecodedEvent, current?: string): void {
  const id = event.author + ":" + event.rumor.id;
  const prior = attempt.history.get(id);
  if (
    !prior || (event.wrapAuthor === current && prior.wrapAuthor !== current) ||
    ((event.wrapAuthor === current) === (prior.wrapAuthor === current) && event.wrapId < prior.wrapId)
  ) attempt.history.set(id, event);
}

/**
 * An exact dependency is a synchronization request, never a waiver of authority (CORD-04 §1/§5).
 * @param event An authenticated Control event.
 * @param pending The requested dependency.
 * @param binding The community's edition binding.
 * @returns Whether the event is exactly the requested edition.
 */
export function matchesControlEvidence(
  event: DecodedEvent,
  pending: ControlPendingEvidence,
  binding: string,
): boolean {
  return matchesControlWire(readEditionWire(event, binding), pending);
}

/**
 * @param wire A parsed edition wire.
 * @param pending The requested dependency.
 * @returns Whether the wire is exactly the requested edition.
 */
export function matchesControlWire(
  wire: ReturnType<typeof readEditionWire>,
  pending: ControlPendingEvidence,
): boolean {
  return !!wire && wire.version !== 0 && wire.eid === pending.eid.toLowerCase() &&
    (pending.version !== undefined || pending.hash !== undefined) &&
    (pending.version === undefined || pending.version === wire.version) &&
    (pending.hash === undefined || pending.hash.toLowerCase() === wire.hash);
}

/**
 * CORD-06 §§2–3: a positive owner-signed opening does not require the full
 * chunk set. Rank the lowest delivered root across exact predecessor proofs,
 * not the latest timestamp. A retained pair never substitutes for an opening.
 */
export async function readIncomingOwnerSuccessor(
  keys: ConcordKeys,
  events: readonly DecodedEvent[],
  self: string,
  signer: ISigner,
  channels: CommunityState["channels"],
): Promise<RekeyOutcome> {
  const material = keys.material;
  const heldEpoch = BigInt(material.root_epoch);
  const nextEpoch = heldEpoch + 1n;
  const owner = material.owner;
  const author = keys.nextBaseRekey.key.pk;
  const commitment = bytesToHex(epochKeyCommitment(material.root_epoch, hexToBytes(material.community_root)));
  const locator = rekeyLocator(owner, self, ROOT_SCOPE_HEX, nextEpoch);
  type Chunk = {
    event: DecodedEvent;
    parsed: Extract<ReturnType<typeof parseRekeyResult>, { kind: "parsed" }>["value"];
  };
  const generations = new Map<number, Chunk[]>();
  for (const event of events) {
    if (event.wrapAuthor !== author || hasMalformedMs(event.rumor)) continue;
    const result = parseRekeyResult(event);
    if (result.kind !== "parsed") continue;
    const parsed = result.value;
    if (
      parsed.scopeIdHex !== ROOT_SCOPE_HEX || parsed.newEpoch !== nextEpoch ||
      parsed.prevEpoch !== heldEpoch || parsed.prevCommit !== commitment
    ) continue;
    // CORD-04 §5: a parked delegated citation does not invalidate a
    // separately proven owner opening. Keep the wire for adjacent reevaluation.
    if (parsed.rotator !== owner) continue;
    if (event.rumor.tags.some((tag) => tag[0] === "vac")) continue;
    const generation = generations.get(parsed.ms) ?? [];
    generation.push({ event, parsed });
    generations.set(parsed.ms, generation);
  }
  const exact: ConcordKeys = {
    ...keys,
    material: { ...material, held_roots: material.held_roots?.filter((entry) => BigInt(entry.epoch) !== nextEpoch) },
  };
  const delivered: Extract<RekeyOutcome, { kind: "adopt" }>[] = [];
  for (const [, generation] of [...generations.entries()].sort(([a], [b]) => b - a)) {
    const ciphers = new Set<string>();
    for (const { parsed } of generation) {
      // CORD-06 §2: different signed chunks at one index still contribute
      // blobs; contradictory ciphertexts at our own locator cannot be ranked.
      for (const blob of parsed.blobs) if (blob.locator === locator) ciphers.add(blob.wrapped);
    }
    if (ciphers.size > 1) return { kind: "none" };
    if (ciphers.size !== 1) continue;
    const outcome = await readRekey(
      exact,
      generation.map(({ event }) => event),
      (actor) => actor === owner,
      self,
      signer,
      channels,
    );
    if (outcome.kind === "adopt") delivered.push(outcome);
    else if (outcome.diagnostics?.some((diagnostic) => diagnostic.reason === "decrypt-failed")) {
      // A positive delivery whose key we cannot yet rank may be the winner.
      return { kind: "none" };
    }
  }
  delivered.sort((a, b) => {
    const left = a.next.material.community_root;
    const right = b.next.material.community_root;
    return left < right ? -1 : left === right ? 0 : 1;
  });
  const first = delivered[0];
  if (!first) return { kind: "none" };
  const lowest = delivered.filter((outcome) =>
    outcome.next.material.community_root === first.next.material.community_root
  );
  if (lowest.some((outcome) => outcome.next.material.control_pk !== first.next.material.control_pk)) {
    return { kind: "none" };
  }
  const winner = lowest.find((outcome) => outcome.next.material.control_root !== undefined) ?? first;
  // CORD-06 §3: these authenticated chunks share the owner's exact continuity
  // point; timestamp grouping must not hide a late sever mark.
  const sever = [...generations.values()].some((chunks) => chunks.some(({ parsed }) => parsed.sever));
  if (sever) {
    winner.next = deriveConcordKeys(
      {
        ...winner.next.material,
        last_sever_epoch: Math.max(winner.next.material.last_sever_epoch ?? 0, winner.epoch),
      },
      channels,
      winner.next,
    );
  }
  // CORD-06 §3: validated losing successors are readable archives, not
  // accepted lineage, and never carry their own predecessor retirement cut.
  const losing = new Map<string, HeldRootEntry>();
  for (const { next: { material: pair } } of delivered) {
    if (pair.community_root === winner.next.material.community_root) continue;
    const id = JSON.stringify([pair.community_root, pair.control_pk]);
    if (losing.get(id)?.control_root !== undefined) continue;
    losing.set(id, {
      epoch: pair.root_epoch,
      key: pair.community_root,
      prev_root: material.community_root,
      refounder: owner,
      candidate_id: `${owner}:${ROOT_SCOPE_HEX}:${nextEpoch}:${commitment}`,
      ...(sever ? { sever: true } : {}),
      ...(pair.control_pk !== undefined ? { control_pk: pair.control_pk } : {}),
      ...(pair.control_root !== undefined ? { control_root: pair.control_root } : {}),
    });
  }
  if (!losing.size) return winner;
  return {
    ...winner,
    next: deriveConcordKeys(
      {
        ...winner.next.material,
        held_roots: [...(winner.next.material.held_roots ?? []), ...losing.values()],
      },
      channels,
      winner.next,
    ),
  };
}

/**
 * CORD-06 §2–3: only an owner-signed positive successor can leave a partially reconciled startup read.
 * @returns The adopting epoch result, or undefined when no current owner opening is selectable.
 */
export async function incomingOwnerSuccessor(
  ctx: EpochWalkContext,
  keys: ConcordKeys,
  events: DecodedEvent[],
  control: ReadonlyMap<string, DecodedEvent>,
  verification: ControlVerification | undefined,
  evidenceCurrent: () => boolean,
): Promise<EpochResult | undefined> {
  const material = keys.material;
  const commitment = bytesToHex(epochKeyCommitment(material.root_epoch, hexToBytes(material.community_root)));
  const candidates = currentBaseRekeys(material, events).filter((event) => {
    const parsed = parseRekeyResult(event);
    return parsed.kind === "parsed" && parsed.value.prevEpoch === BigInt(material.root_epoch) &&
      parsed.value.prevCommit === commitment;
  });
  if (!ctx.signer.nip44 || !candidates.length) return;
  const state = foldControl([...control.values()], material, verification, foldAt(ctx.now));
  const outcome = await readIncomingOwnerSuccessor(keys, candidates, ctx.self, ctx.signer, state.channels);
  if (ctx.signal.aborted || !evidenceCurrent() || outcome.kind !== "adopt") return;
  return {
    epoch: material.root_epoch,
    keys,
    transition: "adopt",
    adoptedMaterial: outcome.next.material,
    selectedTransition: { keys, events: candidates, rotator: outcome.rotator, material: outcome.next.material },
    rumors: 0,
  };
}

/** One epoch read's evidence: its keys, the decoded core planes and the routed rumor count. */
export interface EpochEvidence {
  /** The walk's Control history, floors and dependency reads. */
  readonly attempt: SyncAttempt;
  /** This epoch's keys; re-derived once Control reveals its channels. */
  keys: ConcordKeys;
  /** Rumors routed while reading this epoch. */
  rumors: number;
  readonly control: DecodedEvent[];
  readonly guestbook: DecodedEvent[];
  readonly dissolved: DecodedEvent[];
  readonly rekey: DecodedEvent[];
  /** Route one event into the caller's stores and count it. */
  emit(info: PlaneInfo, event: DecodedEvent, wrap?: NostrEvent): Promise<StreamRouteOutcome | undefined>;
}

/**
 * Derive an epoch with no channels yet and register its core planes. Registration only makes the keys resolvable —
 * it no longer triggers an AUTH itself; the handler fires only when a relay actually refuses the request (D-01).
 * @param ctx The walk context.
 * @param material The epoch's material.
 * @param prior The previous epoch's keys.
 * @param attempt The walk's history.
 * @param closed When aborted, routing becomes a no-op: the read's evidence is no longer used.
 * @returns The epoch's empty evidence.
 */
export function openEpoch(
  ctx: EpochWalkContext,
  material: JoinMaterial,
  prior: ConcordKeys | undefined,
  attempt: SyncAttempt,
  closed?: AbortSignal,
): EpochEvidence {
  const keys = deriveConcordKeys(material, [], prior);
  ctx.signers.register([
    ...(keys.control.signing ? [keys.control.signing] : []),
    keys.guestbook,
    keys.dissolved,
    keys.nextBaseRekey.key,
  ]);
  attempt.held.set(keys.control.pk, keys.planes.get(keys.control.pk)!);
  const evidence: EpochEvidence = {
    attempt,
    keys,
    rumors: 0,
    control: [],
    guestbook: [],
    dissolved: [],
    rekey: [],
    emit: async (info, d, wrap) => {
      if (closed?.aborted) return;
      let outcome: StreamRouteOutcome | undefined;
      await ctx.route(info, d, (reported) => outcome = reported, wrap);
      evidence.rumors++;
      return outcome;
    },
  };
  return evidence;
}

/**
 * Fetch the core planes as one settled batch and route them. CORD-02 §9: death wins the whole fetched batch, before
 * any epoch work is routed.
 * @returns Whether a verified dissolution ended the epoch.
 */
export async function readCoreBatch(
  ctx: EpochWalkContext,
  evidence: EpochEvidence,
  epochMaterial: JoinMaterial,
  coreAuthors: string[],
): Promise<boolean> {
  const { keys, attempt, control, guestbook, dissolved, rekey } = evidence;
  const coreBatch = await syncAuthorBatch(ctx, coreAuthors, keys.planes, epochMaterial.root_epoch);
  const coreFetched = coreBatch.events;
  // CORD-02 §9: death wins the whole fetched batch, before any epoch work is routed.
  for (const event of coreFetched) {
    const info = keys.planes.get(event.pubkey);
    if (info?.type !== "dissolved") continue;
    const decoded = coreBatch.decode(event, info);
    if (!decoded || !isDissolution(decoded.rumor, epochMaterial)) continue;
    await evidence.emit(info, decoded, event);
    return true;
  }

  let coreDecoded = 0;
  let coreDropped = coreBatch.dropped;
  // Wraps that never reached the decode boundary at all (no plane matches the
  // author). Counted so the aggregate always sums: fetched = decoded + dropped
  // + skipped — otherwise `fetched=10 decoded=0 dropped=0` reads as "all fine".
  let coreSkipped = coreBatch.skipped;
  for (const ev of coreFetched) {
    if (ctx.signal.aborted) break;
    const info = keys.planes.get(ev.pubkey);
    if (!info) {
      coreSkipped++;
      continue;
    }
    const d = coreBatch.decode(ev, info);
    if (!d) {
      coreDropped++;
      ctx.decodeLogger("dropped wrap=%s plane=%s epoch=%d", ev.id.slice(0, 8), info.type, epochMaterial.root_epoch);
      continue;
    }
    coreDecoded++;
    if (info.type === "control") {
      control.push(d);
      retainControl(attempt, d, keys.control.pk);
    } else if (info.type === "guestbook") guestbook.push(d);
    else if (info.type === "dissolved") dissolved.push(d);
    else if (info.type === "rekey") rekey.push(d);
    else continue;
    await evidence.emit(info, d, ev);
  }
  // D-05 litmus: this MUST fire even when coreFetched.length === 0 — a zero-event
  // sync must read `fetched=0`, distinct from an arrived-but-undecryptable sync.
  ctx.logger(
    "core planes epoch=%d fetched=%d decoded=%d dropped=%d skipped=%d",
    epochMaterial.root_epoch,
    coreFetched.length + coreBatch.dropped + coreBatch.skipped,
    coreDecoded,
    coreDropped,
    coreSkipped,
  );
  return false;
}

/**
 * CORD-04 §1/§5: exact pins and tracked chain gaps are synchronization requests, never authority. Snapshot this
 * finite batch; newly exposed dependencies can retry at a later epoch/sync, without an unbounded loop.
 * @param state0 The epoch's first Control fold.
 * @returns The well-formed exact dependency requests.
 */
export function controlDependencyRequests(state0: CommunityState): ControlPendingEvidence[] {
  return state0.controlVerification!.pending.filter((p) =>
    (p.reason === "chain-gap" || p.reason === "missing-pin" || p.reason === "pin-mismatch") &&
    (p.version !== undefined || p.hash !== undefined)
  );
}

/**
 * A held author's plane read does not depend on which request asked for it: mark every (request, author) pair as
 * before, but read each needed author once, together, instead of once per request.
 * @returns The held authors that still need a dependency read.
 */
export function claimDependencyAuthors(
  epochMaterial: JoinMaterial,
  requests: readonly ControlPendingEvidence[],
  attempt: SyncAttempt,
): Set<string> {
  const needed = new Set<string>();
  for (const author of attempt.held.keys()) {
    if (claimControlRequests(epochMaterial, requests, author, attempt).length) needed.add(author);
  }
  return needed;
}

/** Share bounded exact request/author claims between current and historical acquisitions in one attempt. */
export function claimControlRequests(
  epochMaterial: JoinMaterial,
  requests: readonly ControlPendingEvidence[],
  author: string,
  attempt: SyncAttempt,
): ControlPendingEvidence[] {
  const claimed: ControlPendingEvidence[] = [];
  for (const pending of requests) {
    const requestKey = controlRequestKey(epochMaterial, pending, author);
    if (attempt.requested.has(requestKey)) continue;
    const count = attempt.requestCount ?? attempt.requested.size;
    if (count >= MAX_CURRENT_EVIDENCE) {
      throw new Error("Control dependency request budget exceeded; no absence decision");
    }
    attempt.requestCount = count + 1;
    attempt.requested.add(requestKey);
    claimed.push(pending);
  }
  return claimed;
}

/** Exact claim identity; cancellation can release an acquisition without releasing its cumulative budget. */
export function controlRequestKey(
  material: JoinMaterial,
  pending: ControlPendingEvidence,
  author: string,
): string {
  return JSON.stringify([material.community_id, pending.eid, pending.version, pending.hash, author]);
}

/**
 * Read the needed held Control planes as one settled batch. Outer wraps contain no eid/ev/hash tags. Author filters
 * are hints; verify every returned signature and bind it to this exact held plane.
 */
export async function readDependencyBatch(
  ctx: EpochWalkContext,
  evidence: EpochEvidence,
  needed: ReadonlySet<string>,
): Promise<void> {
  const { attempt, control } = evidence;
  const batch = await syncAuthorBatch(
    ctx,
    [...needed],
    attempt.held,
    undefined,
  );
  for (const event of batch.events) {
    if (ctx.signal.aborted) break;
    const info = needed.has(event.pubkey) ? attempt.held.get(event.pubkey) : undefined;
    if (!info) continue;
    const decoded = batch.decode(event, info);
    if (!decoded) continue;
    const id = decoded.author + ":" + decoded.rumor.id;
    if (attempt.history.has(id)) continue;
    retainControl(attempt, decoded, evidence.keys.control.pk);
    control.push(decoded);
    await evidence.emit(info, decoded, event);
  }
}

/**
 * Refold Control with every acquired dependency, re-derive the epoch's keys with its channels, and register the
 * PUBLIC channel planes. Public channels derive from the community_root, so they rotate with the base and belong to
 * this walk; PRIVATE channels are independently keyed and sync on their own lifecycle (ConcordPrivateChannel).
 * @returns The verified fold and the public channel keys.
 */
export function refoldEpoch(
  ctx: EpochWalkContext,
  evidence: EpochEvidence,
  epochMaterial: JoinMaterial,
  prior: ConcordKeys | undefined,
): { state0: CommunityState; publicKeys: GroupKey[] } {
  const { attempt } = evidence;
  const state0 = foldControl([...attempt.history.values()], epochMaterial, attempt.verification, foldAt(ctx.now));
  attempt.verification = state0.controlVerification;
  const keys = evidence.keys = deriveConcordKeys(epochMaterial, state0.channels, prior);
  const publicIds = new Set(state0.channels.filter((c) => !c.private && !c.deleted).map((c) => c.channel_id));
  const publicKeys = [...keys.channels.entries()].filter(([id]) => publicIds.has(id)).map(([, k]) => k);
  ctx.signers.register(publicKeys);
  return { state0, publicKeys };
}

/** How {@link selectTransition} reads this epoch's rekey plane. */
export interface TransitionSelection {
  /** A known next epoch exists: classify `"known"` and only re-read for a strictly-lower sibling. */
  chainHasNext: boolean;
  /** The already-held successor, for down-only rereads and capability enrichment. */
  heldNext?: JoinMaterial;
  /** False skips the rekey read (a cancelled authority read stays at `"tip"`). */
  read: boolean;
}

/**
 * Select how the walk continues past this epoch from its verified folded state, and build the epoch result.
 * @returns The epoch's result, carrying the walk's Control history and floors.
 */
export async function selectTransition(
  ctx: EpochWalkContext,
  evidence: EpochEvidence,
  epochMaterial: JoinMaterial,
  prior: ConcordKeys | undefined,
  state: CommunityState,
  { chainHasNext, heldNext, read }: TransitionSelection,
): Promise<EpochResult> {
  const { attempt, rekey } = evidence;
  let keys = evidence.keys;
  // A rotator may only remove US if they also strictly outrank us (CORD-04/
  // CORD-06 §3 "in both"); no admin instance exists in the sync walk, so build
  // the shared predicate from this same verified current snapshot.
  // Built unconditionally (not just for the tip) since the "known" branch's
  // re-read below needs it too.
  const canRemoveSelf = refoundAuthority(state, PERM.BAN, ctx.self);

  // D-08/D-12: a non-owner rotation must cite the Grant it acts under; the
  // receiver verifies it against this SAME folded state, independent of the
  // `refoundAuthority` roster-bit check below (readRekey's `isAuthorized` arg).
  const verifyVac = vacVerifier(state, PERM.BAN);

  let transition: EpochTransition = "tip";
  // CORD-06 §2: author filters are hints; archived epochs returned alongside
  // the requested plane must not dispatch an unsupported split base transition.
  const candidateRekeys = "control_pk" in epochMaterial || "control_root" in epochMaterial
    ? currentBaseRekeys(epochMaterial, rekey)
    : rekey;
  let adoptedMaterial: JoinMaterial | undefined;
  let reReadAdopted: EpochResult["reReadAdopted"];
  let diagnostics: RekeyCandidateDiagnostic[] | undefined;
  let selectedTransition: EpochResult["selectedTransition"];
  if (chainHasNext) {
    transition = "known";
    // D-04 re-read spine (Pitfall 3): this epoch's rekey plane was already
    // fully fetched above (step 2) — fold it via readRekey instead of
    // discarding it, so a strictly-lower authorized sibling that arrives late
    // is still discoverable on a later full walk. This does NOT change the
    // "known" classification for the normal case; `syncEpochs` decides
    // whether the winner beats the already-built next epoch and cascades.
    const outcome = await readRekey(
      keys,
      candidateRekeys,
      refoundAuthority(state),
      ctx.self,
      ctx.signer,
      state.channels,
      canRemoveSelf,
      verifyVac,
      heldNext,
      state,
    );
    diagnostics = outcome.diagnostics;
    if (outcome.kind === "none" && outcome.retainedMaterial) {
      keys = deriveConcordKeys(outcome.retainedMaterial, state.channels, prior);
    }
    if (outcome.kind === "adopt") {
      selectedTransition = {
        keys,
        events: currentBaseRekeys(epochMaterial, candidateRekeys),
        rotator: outcome.rotator,
        material: outcome.next.material,
        heldNext,
      };
      reReadAdopted = {
        key: hexToBytes(outcome.next.material.community_root),
        epoch: outcome.epoch,
        material: outcome.next.material,
      };
    }
  } else if (!ctx.signer.nip44) {
    transition = "cannot-follow";
  } else if (read) {
    const outcome = await readRekey(
      keys,
      candidateRekeys,
      refoundAuthority(state),
      ctx.self,
      ctx.signer,
      state.channels,
      canRemoveSelf,
      verifyVac,
      undefined,
      state,
    );
    diagnostics = outcome.diagnostics;
    if (outcome.kind === "none" && outcome.retainedMaterial) {
      keys = deriveConcordKeys(outcome.retainedMaterial, state.channels, prior);
    }
    if (outcome.kind === "adopt") {
      selectedTransition = {
        keys,
        events: currentBaseRekeys(epochMaterial, candidateRekeys),
        rotator: outcome.rotator,
        material: outcome.next.material,
      };
      transition = "adopt";
      adoptedMaterial = outcome.next.material;
    } else if (outcome.kind === "removed") {
      transition = "removed";
    }
  }

  return {
    epoch: epochMaterial.root_epoch,
    keys,
    transition,
    adoptedMaterial,
    reReadAdopted,
    ...(selectedTransition ? { selectedTransition } : {}),
    ...(diagnostics ? { diagnostics } : {}),
    rumors: evidence.rumors,
    controlVerification: attempt.verification,
    controlHistory: [...attempt.history.values()],
  };
}
