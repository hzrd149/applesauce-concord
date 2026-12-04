// The accepted-current authority read (CORD-04 §5, CORD-06 §§2–3): read authority at exactly the accepted material,
// stream paginated REQ and follow verified owner proof independently of slow relays. Selection is shared with the
// compatibility walk in `epoch-selection.ts`.

import { foldAt } from "../runtime/clock.ts";
import { bytesToHex, hexToBytes } from "@noble/hashes/utils.js";
import type { NostrEvent } from "applesauce-core/helpers/event";
import { BehaviorSubject, filter, firstValueFrom, type Observable, scan, Subject, take, tap } from "rxjs";

import type { SyncRead } from "./context.ts";
import {
  type ConcordKeys,
  controlPkFor,
  currentBaseRekeys,
  deriveConcordKeys,
  type PlaneInfo,
} from "../../helpers/keys.ts";
import { foldControl } from "../../helpers/control.ts";
import { resolveEditionPin } from "../../helpers/editions.ts";
import { readEditionWire } from "../../helpers/edition-wire.ts";
import { editionBinding, epochKeyCommitment, grantLocator } from "../../helpers/crypto.ts";
import { parseRekeyResult } from "../../helpers/rekey.ts";
import { canonicalJson } from "../../helpers/community-list.ts";
import {
  type IngressSignal,
  proofWireSize,
  startOnSubscribe,
  streamAuthorBatch,
  streamAuthorIngress,
  type StreamBatch,
  type StreamRouteOutcome,
  type StreamSyncContext,
} from "./sync-stream.ts";
import { observeRotationSigner } from "./rotation-observation.ts";
import { type ControlRecoveryScope, observePendingControl } from "./control-recovery.ts";
import { StartupTrace } from "./startup-trace.ts";
import type { ControlPendingEvidence, DecodedEvent, JoinMaterial } from "../../types.ts";
import {
  claimControlRequests,
  claimDependencyAuthors,
  controlDependencyRequests,
  controlRequestKey,
  type EpochEvidence,
  type EpochResult,
  type EpochWalkContext,
  incomingOwnerSuccessor,
  matchesControlEvidence,
  matchesControlWire,
  MAX_CONTROL_PROOF_BYTES,
  MAX_CURRENT_EVIDENCE,
  newAttempt,
  openEpoch,
  readCoreBatch,
  readDependencyBatch,
  refoldEpoch,
  retainControl,
  selectTransition,
  type SyncAttempt,
} from "./epoch-selection.ts";

/** Lifecycle hooks for an accepted epoch's authority read, separate from data completion. */
export interface AuthorityEpochOptions {
  /** First authority transport subscription installed after local replay; never a completion barrier. */
  onTransportStart?: () => void;
  /** Engine-owned incoming transport, which can outlive the epoch it started on. */
  incoming?: IncomingAuthority;
  /** Resolve this finite set of exact control dependencies using authenticated,
   * canonical held planes, even when optional history is disabled. The caller
   * verifies wrap/seal bytes and branch provenance; this helper admits only
   * requested edition coordinates, versions and hashes, then refolds authority.
   * Never return an indiscriminate archived plane or losing-fork heads.
   */
  resolveControlEvidence?: (
    pending: readonly ControlPendingEvidence[],
    recovery?: ControlRecoveryScope,
  ) => Promise<DecodedEvent[]>;
  /** Already computed verified dependencies for this accepted coordinate, including empty snapshots. */
  pendingControl$?: Observable<readonly ControlPendingEvidence[]>;
  /** Schedule independently owned data work from the initial current control fold,
   * before dependency reads. Called again only if resolving dependencies changes
   * channel descriptors; callers must schedule idempotently.
   * This synchronous notification must not wait for data completion; the caller owns
   * each scheduled job's errors, cancellation and drain.
   */
  onReady?: (keys: ConcordKeys) => void;
}

/** Engine-owned incoming transport, which can outlive the epoch it started on. */
export interface IncomingAuthority {
  onTransportStart?: () => void;
  track: (work: Promise<unknown>, retire: () => void) => void;
  route: StreamSyncContext["route"];
  usable: () => void;
  advancing?: () => void;
  /** Aborts when this read's accepted coordinate is lost: the walk stops using its evidence. */
  signal?: AbortSignal;
  liveRekeys?: Observable<DecodedEvent>;
}

interface IncomingCoreOptions {
  onTransportStart?: () => void;
  track: IncomingAuthority["track"];
  route: StreamSyncContext["route"];
}

/** One guarded incoming loader run: its ordered ingress signals and transport controls. */
export interface IncomingRun {
  /** The run's {@link IngressSignal}s, synchronous with the admissions they report; completes on settlement. */
  events$: Observable<IngressSignal>;
  /** Settles once transport and every admitted write drained. */
  settled: Promise<void>;
  /** Stop transport. */
  retire: () => void;
}

/**
 * One guarded loader run. A verified rollover can hand off a still-observed
 * predecessor to the community; transport and admitted writes remain tracked.
 * The first `events$` subscription starts the run; `settled` stays pending until then.
 */
export function incomingCore(
  ctx: SyncRead,
  keys: ConcordKeys,
  authors: string[],
  { track, route, onTransportStart }: IncomingCoreOptions,
): IncomingRun {
  const controller = new AbortController();
  const retire = () => controller.abort();
  const signal = AbortSignal.any([ctx.signal, controller.signal]);
  const run = async (events: Subject<IngressSignal>) => {
    const ingress = streamAuthorIngress(
      { ...ctx, signal, route, onTransportStart },
      authors,
      keys.planes,
      {
        requireAcknowledgment: true,
        proof: { select: () => true, maxScannedPerRelay: MAX_CURRENT_EVIDENCE, replay: true },
      },
      "incoming",
    );
    const forward = ingress.events$.subscribe((event) => events.next(event));
    let batch: StreamBatch;
    try {
      batch = await ingress.settled;
    } finally {
      forward.unsubscribe();
    }
    if (
      !batch.cancelled && !ctx.signal.aborted &&
      !Object.values(batch.relays).some((relay) => relay.state === "complete")
    ) throw new Error("Incoming authority synchronization incomplete: no relay completed");
  };
  const { events$, settled } = startOnSubscribe<void, IngressSignal>(async (events) => {
    try {
      await run(events);
    } catch (err) {
      if (!signal.aborted) throw err;
    }
  });
  track(settled, retire);
  return { events$, settled, retire };
}

/** Bounded historical Control dependency read; exact owner proofs may end it before relay completion. */
export async function streamControlDependencies(
  ctx: SyncRead,
  material: JoinMaterial,
  authors: readonly string[],
  planes: ReadonlyMap<string, PlaneInfo>,
  requests: readonly ControlPendingEvidence[],
  onEvidence: (info: PlaneInfo, event: DecodedEvent, wire: NostrEvent) => Promise<boolean>,
): Promise<StreamBatch> {
  const binding = editionBinding(hexToBytes(material.community_id));
  const remaining = new Set(requests);
  const controller = new AbortController();
  let satisfied = false;
  let proofBytes = 0;
  const retire = () => controller.abort();
  const signal = AbortSignal.any([ctx.signal, controller.signal]);
  const run = () =>
    streamAuthorBatch(
      {
        ...ctx,
        signal,
        route: async (info, event, report, wire) => {
          if (!wire || (controller.signal.aborted && !satisfied) || ctx.signal.aborted) return;
          // Each decoded proof contains the signed seal and the parsed rumor.
          // Charge both using a UTF-8 upper bound before sharing them with the fold.
          proofBytes += 3 * (JSON.stringify(event.rumor).length + JSON.stringify(event.seal ?? null).length);
          if (proofBytes > MAX_CONTROL_PROOF_BYTES) {
            throw new Error("Control dependency proof byte budget exceeded; no absence decision");
          }
          if (!await onEvidence(info, event, wire)) {
            report?.("rejected");
            return;
          }
          report?.("retained");
          // A legacy hash omits the signer, and a delegated edition still needs
          // authority resolved by the fold. Do not stop discovery on those alone.
          if (event.author !== material.owner) return;
          const edition = readEditionWire(event, binding);
          for (const pending of remaining) {
            if (pending.hash !== undefined && matchesControlWire(edition, pending)) {
              remaining.delete(pending);
            }
          }
          if (!remaining.size) {
            satisfied = true;
            retire();
          }
        },
      },
      [...authors],
      planes,
      {
        proof: {
          select: (event) => {
            const edition = readEditionWire(event, binding);
            for (const pending of requests) {
              if (matchesControlWire(edition, pending)) return true;
            }
            return false;
          },
          maxScannedPerRelay: MAX_CURRENT_EVIDENCE,
        },
      },
    );
  return await run();
}

/**
 * Read authority at exactly the accepted material supplied by the caller, without
 * reconstructing an enrollment from historical capabilities. CORD-04 §5/CORD-06
 * §3: rotation authority uses verified control support, not observed chat presence.
 * Incoming engine runs can select a positive owner-signed successor before
 * relay completion; delegated decisions keep the settled-evidence path.
 * Guestbook and chat are independent data reads and are never fetched here.
 * Pass the returned control history and verification in the next call's context.
 * This function selects a successor but never commits or installs its material.
 */
export async function syncAuthorityEpoch(
  ctx: EpochWalkContext,
  material: JoinMaterial,
  prior?: ConcordKeys,
  options: AuthorityEpochOptions = {},
): Promise<EpochResult> {
  const trace = new StartupTrace(ctx.logger, { scope: "authority" });
  trace.mark("authority", "started");
  if (options.incoming && (ctx.controlHistory?.length ?? 0) > MAX_CURRENT_EVIDENCE) {
    throw new Error("Current Control evidence budget exceeded");
  }
  const attempt = newAttempt(ctx, material);
  // The walk's own cancellation, plus an incoming read's lost coordinate.
  const incomingSignal = options.incoming?.signal;
  const walkSignal = incomingSignal ? AbortSignal.any([ctx.signal, incomingSignal]) : ctx.signal;
  const binding = editionBinding(hexToBytes(material.community_id));
  let recoveredBytes = 0;
  let recoveryFailure: { cause: unknown } | undefined;
  const guard = <T>(run: () => T): T => {
    try {
      return run();
    } catch (cause) {
      recoveryFailure ??= { cause };
      throw cause;
    }
  };
  const retain = (event: DecodedEvent): void => {
    if (walkSignal.aborted) return;
    const id = event.author + ":" + event.rumor.id;
    if (attempt.history.has(id)) return;
    recoveredBytes += 3 * (JSON.stringify(event.rumor).length + JSON.stringify(event.seal ?? null).length);
    if (attempt.history.size >= MAX_CURRENT_EVIDENCE || recoveredBytes > MAX_CONTROL_PROOF_BYTES) {
      throw new Error("Current Control recovery evidence budget exceeded; no absence decision");
    }
    retainControl(attempt, event, controlPkFor(material));
  };
  const recover = async (pending: readonly ControlPendingEvidence[], signal: AbortSignal): Promise<void> => {
    const unresolved = pending.filter((request) =>
      ![...attempt.history.values()].some((event) => matchesControlEvidence(event, request, binding))
    );
    if (!unresolved.length || signal.aborted) return;
    trace.mark("dependency-recovery", "started", { count: unresolved.length });
    for (const reason of ["chain-gap", "missing-pin", "pin-mismatch"] as const) {
      const count = unresolved.filter((pending) => pending.reason === reason).length;
      if (count) trace.mark("dependency-recovery", "pending", { count, reason });
    }
    const claims = new Set<string>();
    const scope: ControlRecoveryScope = {
      signal,
      claim: (author, requests) =>
        guard(() => {
          const claimed = claimControlRequests(material, requests, author, attempt);
          for (const request of claimed) claims.add(controlRequestKey(material, request, author));
          return claimed;
        }),
      release: (author, requests) => {
        for (const request of requests) {
          if ([...attempt.history.values()].some((event) => matchesControlEvidence(event, request, binding))) continue;
          const key = controlRequestKey(material, request, author);
          if (claims.delete(key)) attempt.requested.delete(key);
        }
      },
      retain: (event) =>
        guard(() => {
          if (unresolved.some((request) => matchesControlEvidence(event, request, binding))) retain(event);
        }),
    };
    try {
      const events = await options.resolveControlEvidence?.(unresolved, scope) ?? [];
      for (const event of events) scope.retain(event);
      // A loader or historical-source catch must not turn a retention/claim failure into absence.
      if (recoveryFailure) throw recoveryFailure.cause;
    } finally {
      // A canceled acquisition made no completeness claim. Permit the latest snapshot/final pass to retry it,
      // without reclaiming any cumulative request budget.
      if (signal.aborted) { for (const key of claims) attempt.requested.delete(key); }
      trace.mark("dependency-recovery", signal.aborted ? "cancelled" : "finished");
    }
  };
  const recovery = options.pendingControl$ && options.resolveControlEvidence
    ? observePendingControl(options.pendingControl$, recover, walkSignal)
    : undefined;
  // Attach the recovery lifetime to the existing incoming transport owner, not another detached transport slot.
  let releaseRecovery!: () => void;
  const recoveryClosed = new Promise<void>((resolve) => releaseRecovery = resolve);
  const incoming = options.incoming;
  const ownedOptions = incoming && recovery
    ? {
      ...options,
      incoming: {
        ...incoming,
        track: (work: Promise<unknown>, retire: () => void) =>
          incoming.track(Promise.all([work, recoveryClosed]), () => {
            retire();
            void recovery.stop().catch(() => {});
          }),
      },
    }
    : options;
  try {
    const result = await readAuthorityAttempt(
      ctx,
      material,
      prior,
      ownedOptions,
      attempt,
      walkSignal,
      async () => await recovery?.stop(),
      (pending) => recover(pending, walkSignal),
      trace,
    );
    if (recoveryFailure) throw recoveryFailure.cause;
    return result;
  } catch (error) {
    trace.mark("authority", walkSignal.aborted ? "cancelled" : "error");
    throw error;
  } finally {
    try {
      await recovery?.stop();
    } finally {
      releaseRecovery();
      trace.mark("authority", walkSignal.aborted ? "cancelled" : "finished");
    }
  }
}

async function readAuthorityAttempt(
  ctx: EpochWalkContext,
  material: JoinMaterial,
  prior: ConcordKeys | undefined,
  options: AuthorityEpochOptions,
  attempt: SyncAttempt,
  walkSignal: AbortSignal,
  stopIncremental: () => Promise<void>,
  recover: (pending: readonly ControlPendingEvidence[]) => Promise<void>,
  trace: StartupTrace,
): Promise<EpochResult> {
  // 1. Derive with no channels yet; register the core planes.
  const evidence = openEpoch(ctx, material, prior, attempt, options.incoming?.signal);
  const keys = evidence.keys;

  // 2. Preserve the control / dissolved / next-rekey barrier. Accepted-current
  // authority never waits on the guestbook.
  const coreAuthors = [keys.control.pk, keys.dissolved.pk, keys.nextBaseRekey.key.pk];
  if (options.incoming) {
    const early = await readIncomingCore(ctx, evidence, material, coreAuthors, {
      ...options.incoming,
      onTransportStart: options.onTransportStart,
    }, walkSignal);
    if (early) return early;
  } else if (await readCoreBatch(ctx, evidence, material, coreAuthors)) {
    return { epoch: material.root_epoch, keys, transition: "dissolved", rumors: evidence.rumors };
  }
  // The final dependency pass shares claims and retention with recovery, never runs alongside it.
  await stopIncremental();

  // 3. Fold control → channels and schedule the data work they reveal before any dependency read.
  const state1 = foldControl([...attempt.history.values()], material, attempt.verification, foldAt(ctx.now));
  const initialDescriptors = canonicalJson(state1.channels);
  if (!ctx.signal.aborted) {
    evidence.keys = deriveConcordKeys(material, state1.channels, prior);
    ctx.signers.register(
      [...evidence.keys.channels.entries()]
        .filter(([id]) =>
          state1.channels.some((channel) => channel.channel_id === id && !channel.private && !channel.deleted)
        )
        .map(([, key]) => key),
    );
    options.onReady?.(evidence.keys);
  }
  const requests = authorityDependencyRequests(material, state1, evidence);
  trace.mark("dependencies", "started", { count: requests.length });
  for (const reason of ["chain-gap", "missing-pin", "pin-mismatch"] as const) {
    const count = requests.filter((pending) => pending.reason === reason).length;
    if (count) trace.mark("dependencies", "pending", { count, reason });
  }
  const needed = claimDependencyAuthors(material, requests, attempt);
  let dependencyCoverage: StreamBatch | undefined;
  if (needed.size && !walkSignal.aborted) {
    dependencyCoverage = await streamDependencyEvidence(ctx, evidence, material, requests, needed, options, walkSignal);
  } else if (needed.size && !ctx.signal.aborted) {
    await readDependencyBatch(ctx, evidence, needed);
  }
  if (options.resolveControlEvidence && !walkSignal.aborted) {
    const before = new Set(attempt.history.keys());
    await recover(requests);
    const info = evidence.keys.planes.get(evidence.keys.control.pk)!;
    for (const [id, event] of attempt.history) {
      if (walkSignal.aborted) break;
      if (before.has(id)) continue;
      evidence.control.push(event);
      await evidence.emit(info, event);
    }
  }
  if (
    dependencyCoverage && !dependencyCoverage.cancelled && !dependencyCoverage.complete &&
    !walkSignal.aborted
  ) {
    const binding = editionBinding(hexToBytes(material.community_id));
    if (
      requests.some((pending) =>
        pending.hash === undefined ||
        ![...attempt.history.values()].some((event) =>
          event.author === material.owner && matchesControlEvidence(event, pending, binding)
        )
      )
    ) {
      throw new Error("Control dependency synchronization incomplete; no absence decision", {
        cause: dependencyCoverage.relays,
      });
    }
  }
  const { state0 } = refoldEpoch(ctx, evidence, material, prior);
  trace.mark("dependencies", "finished", { count: state0.controlVerification?.pending.length ?? 0 });
  if (!ctx.signal.aborted && canonicalJson(state0.channels) !== initialDescriptors) options.onReady?.(evidence.keys);

  // 4. CORD-04 §5/CORD-06 §3: authority depends on verified roster support,
  // not chat-derived presence.
  return await selectTransition(ctx, evidence, material, prior, state0, {
    chainHasNext: false,
    read: !walkSignal.aborted,
  });
}

/**
 * CORD-04 §5/CORD-06 §2: a rotation's exact Grant can be absent from a compacted current plane even when no control
 * edition cites it. Acquire only bound, well-formed dependencies; the refold still decides authority.
 */
function authorityDependencyRequests(
  material: JoinMaterial,
  state1: ReturnType<typeof foldControl>,
  evidence: EpochEvidence,
): ControlPendingEvidence[] {
  const requests = controlDependencyRequests(state1);
  const commitment = bytesToHex(epochKeyCommitment(material.root_epoch, hexToBytes(material.community_root)));
  for (const event of currentBaseRekeys(material, evidence.rekey)) {
    const parsed = parseRekeyResult(event);
    if (parsed.kind !== "parsed") continue;
    const candidate = parsed.value;
    if (
      candidate.rotator === material.owner || !candidate.vac ||
      candidate.prevEpoch !== BigInt(material.root_epoch) || candidate.prevCommit !== commitment ||
      candidate.vac[0].toLowerCase() !== grantLocator(hexToBytes(material.community_id), candidate.rotator)
    ) continue;
    const pin = resolveEditionPin(evidence.attempt.history.values(), candidate.vac);
    if (pin.kind !== "missing" && pin.kind !== "mismatch") continue;
    requests.push({
      eid: pin.eid,
      version: pin.version,
      hash: candidate.vac[2].toLowerCase(),
      actor: candidate.rotator,
      reason: pin.kind === "missing" ? "missing-pin" : "pin-mismatch",
    });
  }
  return [...new Map(requests.map((pending) => [
    canonicalJson([pending.eid, pending.version, pending.hash, pending.actor, pending.reason]),
    pending,
  ])).values()].slice(0, 64);
}

/** Stream exactly the unresolved dependencies from the needed held planes; owner proofs may end the read early. */
async function streamDependencyEvidence(
  ctx: EpochWalkContext,
  evidence: EpochEvidence,
  material: JoinMaterial,
  requests: readonly ControlPendingEvidence[],
  needed: ReadonlySet<string>,
  options: AuthorityEpochOptions,
  walkSignal: AbortSignal,
): Promise<StreamBatch | undefined> {
  const { attempt } = evidence;
  const binding = editionBinding(hexToBytes(material.community_id));
  const unresolved = requests.filter((pending) =>
    ![...attempt.history.values()].some((event) => matchesControlEvidence(event, pending, binding))
  );
  if (!unresolved.length) return;
  return await streamControlDependencies(
    { ...ctx, signal: walkSignal },
    material,
    [...needed],
    attempt.held,
    unresolved,
    async (info, event, wrap) => {
      const id = event.author + ":" + event.rumor.id;
      const known = attempt.history.has(id);
      if (!known && attempt.history.size >= MAX_CURRENT_EVIDENCE) {
        throw new Error("Current Control evidence budget exceeded; no absence decision");
      }
      const outcome = await evidence.emit(info, event, wrap);
      if (walkSignal.aborted || (outcome !== "retained" && (options.incoming || outcome !== undefined))) {
        return false;
      }
      if (!known) {
        retainControl(attempt, event, evidence.keys.control.pk);
        evidence.control.push(event);
      }
      return true;
    },
  );
}

/** What an incoming authority read has observed so far; every relevant change advances `revision`. */
export interface IncomingReadState {
  /** Advances on every change that can alter the early-successor decision. */
  revision: number;
  /** The transport settled. */
  settled: boolean;
  /** A verified dissolution was admitted (CORD-02 §9). */
  tombstone: boolean;
  /** Admitted rekeys whose routes have not finished yet. */
  pendingRekeys: number;
  /** Exact bounded local replay drained before transport started. */
  replayDrained: boolean;
  /** Retained evidence exceeded its budget: no absence decision is possible. */
  overflow: boolean;
}

/** An input to {@link foldIncomingRead}: the run's ingress signals plus the read's own route and evidence changes. */
export type IncomingReadEvent =
  | IngressSignal
  | { type: "rekey-routed" }
  | { type: "rekey-evidence" }
  | { type: "overflow" }
  | { type: "settled" };

const INITIAL_INCOMING_READ: IncomingReadState = {
  revision: 0,
  settled: false,
  tombstone: false,
  pendingRekeys: 0,
  replayDrained: false,
  overflow: false,
};

/**
 * Fold one incoming read event into its state.
 * @param state The read's state so far.
 * @param event The next event.
 * @returns The next state; the same state when the event cannot change a decision.
 */
export function foldIncomingRead(state: IncomingReadState, event: IncomingReadEvent): IncomingReadState {
  const next = (patch: Partial<IncomingReadState>) => ({ ...state, ...patch, revision: state.revision + 1 });
  switch (event.type) {
    case "admitted":
      if (event.info.type === "dissolved") return next({ tombstone: true });
      if (event.info.type === "rekey") return next({ pendingRekeys: state.pendingRekeys + 1 });
      return state;
    case "clean-relay":
      return event.pendingPeers ? next({}) : state;
    case "replay-drained":
      return next({ replayDrained: true });
    case "progress":
      return state;
    case "rekey-routed":
      return next({ pendingRekeys: state.pendingRekeys - 1 });
    case "rekey-evidence":
      return next({});
    case "overflow":
      return next({ overflow: true });
    case "settled":
      return next({ settled: true });
  }
}

/**
 * Stream the core planes through the engine-owned incoming transport, reevaluating a positive owner successor as each
 * verified rekey settles. A clean relay hands the transport off without waiting for slow peers.
 * @returns An early adopting or dissolved result, or undefined once the transport settled without one.
 */
async function readIncomingCore(
  ctx: EpochWalkContext,
  evidence: EpochEvidence,
  epochMaterial: JoinMaterial,
  coreAuthors: string[],
  incoming: IncomingAuthority,
  walkSignal: AbortSignal,
): Promise<EpochResult | undefined> {
  const { keys, attempt, rekey } = evidence;
  // Every input is folded synchronously, in arrival order, into one state.
  const inputs = new Subject<IncomingReadEvent>();
  const state$ = new BehaviorSubject(INITIAL_INCOMING_READ);
  let accepting = true;
  let chargedBytes = 0;
  let liveRekeyBytes = 0;
  const charged = new Set<string>();
  const seenRekeys = new Set<string>();
  const rememberRekey = (event: DecodedEvent) => {
    if (seenRekeys.has(event.wrapId)) return false;
    // Live authenticated deliveries can arrive independently of the finite
    // proof stream. Bound their retained decoded footprint too.
    liveRekeyBytes += event.seal ? 3 * (proofWireSize(event.seal) ?? Infinity) : 3 * event.rumor.content.length;
    if (seenRekeys.size >= MAX_CURRENT_EVIDENCE || liveRekeyBytes > MAX_CONTROL_PROOF_BYTES) {
      inputs.next({ type: "overflow" });
      return false;
    }
    seenRekeys.add(event.wrapId);
    rekey.push(event);
    return true;
  };
  // A handler or fold failure fails this read deterministically: rxjs would only report it asynchronously and leave
  // the loop waiting for a revision that never comes. Recording it and advancing the revision wakes the loop.
  let failure: { cause: unknown } | undefined;
  const fail = (cause: unknown) => {
    failure ??= { cause };
    if (!state$.closed && !state$.isStopped) state$.next({ ...state$.value, revision: state$.value.revision + 1 });
  };
  const folded = inputs.pipe(
    tap((event) => {
      if (event.type !== "clean-relay" || !event.pendingPeers) return;
      // A clean source has completed this acquisition's foreground work.
      // The owning community still bounds, observes and drains its tail.
      try {
        incoming.usable();
      } catch (cause) {
        failure ??= { cause };
      }
    }),
    scan(foldIncomingRead, INITIAL_INCOMING_READ),
  ).subscribe({ next: (state) => state$.next(state), error: fail });
  const live = incoming.liveRekeys?.subscribe((event) => {
    if (accepting && event.wrapAuthor === keys.nextBaseRekey.key.pk && rememberRekey(event)) {
      inputs.next({ type: "rekey-evidence" });
    }
  });
  const run = incomingCore(ctx, keys, coreAuthors, {
    onTransportStart: incoming.onTransportStart,
    track: incoming.track,
    route: async (info, event, report, wrap) => {
      let outcome: StreamRouteOutcome | undefined;
      try {
        await incoming.route(info, event, (reported) => {
          outcome = reported;
          report?.(reported);
        }, wrap);
        if (!accepting || outcome !== "retained") return;
        evidence.rumors++;
        if (wrap && !charged.has(wrap.id)) {
          chargedBytes += proofWireSize(wrap) ?? Infinity;
          if (charged.size >= MAX_CURRENT_EVIDENCE || chargedBytes > MAX_CONTROL_PROOF_BYTES) {
            inputs.next({ type: "overflow" });
            return;
          }
          charged.add(wrap.id);
        }
        if (info.type === "control") {
          const id = event.author + ":" + event.rumor.id;
          if (attempt.history.size >= MAX_CURRENT_EVIDENCE && !attempt.history.has(id)) {
            inputs.next({ type: "overflow" });
          } else retainControl(attempt, event, keys.control.pk);
        } else if (info.type === "rekey") rememberRekey(event);
      } finally {
        if (accepting && info.type === "rekey") inputs.next({ type: "rekey-routed" });
      }
    },
  });
  const signals = run.events$.subscribe((event) => inputs.next(event));
  const terminal = run.settled.finally(() => inputs.next({ type: "settled" }));
  void terminal.catch(() => {});
  try {
    let checked = -1;
    while (!state$.value.settled && !state$.value.tombstone && !walkSignal.aborted) {
      const { revision: routed } = await firstValueFrom(state$.pipe(filter((state) => state.revision > checked)));
      const latest = state$.value;
      if (failure) {
        run.retire();
        break;
      }
      if (latest.settled || latest.tombstone || walkSignal.aborted) break;
      checked = routed;
      if (latest.overflow) {
        run.retire();
        break;
      }
      if (latest.replayDrained && latest.pendingRekeys === 0 && routed === latest.revision) {
        const scope = new AbortController();
        const changed = state$.pipe(filter((state) => state.revision > routed), take(1)).subscribe(() => scope.abort());
        const early = await incomingOwnerSuccessor(
          { ...ctx, signer: observeRotationSigner(ctx.signer, AbortSignal.any([ctx.signal, scope.signal])) },
          keys,
          rekey,
          attempt.history,
          attempt.verification,
          () => {
            const state = state$.value;
            return !state.tombstone && !state.overflow && !incoming.signal?.aborted && state.pendingRekeys === 0 &&
              routed === state.revision;
          },
        ).finally(() => changed.unsubscribe());
        if (early && !failure) {
          incoming.advancing?.();
          return { ...early, rumors: evidence.rumors };
        }
      }
    }
    await terminal;
    if (failure) throw failure.cause;
    const { overflow, tombstone } = state$.value;
    if (overflow && !tombstone && !walkSignal.aborted) {
      throw new Error("Current authority evidence budget exceeded; no absence decision");
    }
    if (tombstone || walkSignal.aborted) {
      return { epoch: epochMaterial.root_epoch, keys, transition: "dissolved", rumors: evidence.rumors };
    }
    return undefined;
  } finally {
    // The engine keeps the transport alive, but this attempt's evidence snapshot is closed.
    accepting = false;
    live?.unsubscribe();
    signals.unsubscribe();
    folded.unsubscribe();
    inputs.complete();
    state$.complete();
  }
}
