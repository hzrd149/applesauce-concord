// Epoch synchronization (CORD-06): the compatibility walk fetches every plane;
// accepted-current authority streams paginated REQ and follows verified owner proof independently.

import type { Debugger, EventStore } from "applesauce-core";
import type { SyncAuthHandler } from "applesauce-loaders/loaders";
import { bytesToHex, hexToBytes } from "@noble/hashes/utils.js";
import type { RelayPool } from "applesauce-relay";
import type { ISigner } from "applesauce-signers";
import type { NostrEvent } from "applesauce-core/helpers/event";
import { BehaviorSubject, filter, firstValueFrom, type Observable } from "rxjs";

import type { StreamSigners } from "../runtime/auth.ts";
import {
  type ConcordKeys,
  currentBaseRekeys,
  deriveConcordKeys,
  type PlaneInfo,
  readRekey,
  type RekeyCandidateDiagnostic,
  type RekeyOutcome,
} from "../../helpers/keys.ts";
import { CONTROL_KIND, foldControl, isDissolution } from "../../helpers/control.ts";
import { computeEditionHash, resolveEditionPin } from "../../helpers/editions.ts";
import { epochKeyCommitment, grantLocator } from "../../helpers/crypto.ts";
import { groupRotations, parseRekeyResult, rekeyLocator, ROOT_SCOPE_HEX } from "../../helpers/rekey.ts";
import { canonicalJson } from "../../helpers/community-list.ts";
import { hasMalformedMs } from "../../helpers/stream.ts";
import { decodeReceivedWrap } from "./receive.ts";
import { syncAuthorBatch } from "./sync-batch.ts";
import { streamAuthorBatch } from "./sync-stream.ts";
import type { SyncScheduler } from "./scheduler.ts";
import { foldMembers, snapshotAuthorities } from "../../helpers/guestbook.ts";
import { refoundAuthority, resolveStanding, vacVerifier } from "../../helpers/permissions.ts";
import { shouldAdoptRotation } from "../administration/rotation.ts";
import {
  type CommunityState,
  type ControlPendingEvidence,
  type ControlVerification,
  type DecodedEvent,
  type HeldRootEntry,
  type JoinMaterial,
  PERM,
  type Role,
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

/** The outcome of walking every epoch to the tip. */
export interface EpochWalkResult {
  /** Selected transitions that contributed to the tip, in continuity order. */
  selectedTransitions?: NonNullable<EpochResult["selectedTransition"]>[];
  /** Final same-community verified floors for the caller's next fold. */
  controlVerification?: ControlVerification;
  /** Accumulated authenticated control history across the visited epochs. */
  controlHistory?: DecodedEvent[];
  /** Every epoch visited, oldest first — the audit trail of how the tip was reached. */
  epochs: EpochResult[];
  /** The keys for the latest epoch we still belong to — open the live subscription
   *  here. Undefined when we were removed. */
  tipKeys?: ConcordKeys;
  /** True when a Refounding excluded us (CORD-06). */
  removed: boolean;
  /** A verified terminal tombstone stopped the walk. */
  dissolved?: boolean;
}

/** Everything the sync walk needs, injected by the {@link ConcordCommunity}. */
export interface SyncContext {
  /** Same-community verified continuity restored after cache truncation. */
  controlVerification?: ControlVerification;
  /** Already authenticated control history belonging to this community. */
  controlHistory?: DecodedEvent[];
  /** Relay pool every plane fetch and live subscription runs on. */
  pool: RelayPool;
  /** This scope's own pubkey→signer holder (D-02/D-06) — never shared across
   *  engines, so two scopes on the same relay never cross-authenticate. */
  signers: StreamSigners;
  /** Wrap-level store: dedups kind-1059 wraps and doubles as the NIP-77 local store. */
  eventStore: EventStore;
  /** The user's signer. NIP-44 support decides whether the walk can follow a rotation at
   *  all — without it the walk stops at `"cannot-follow"` rather than failing. */
  signer: ISigner;
  /** The logged-in user's hex pubkey. */
  self: string;
  /** The relays to walk, already merged with any transport-only extras by the caller. */
  relays: string[];
  /** Route one decoded plane event into its plane's RumorStore (the community applies
   *  the CORD-03 channel binding). */
  route: (info: PlaneInfo, decoded: DecodedEvent) => void | Promise<void>;
  /** The scope's own reactive auth handler — invoked by the relay when it
   *  refuses THIS operation, never called by the walk itself (D-01). Threaded
   *  into every loader request beside `waitForAuth` so the relay can answer its
   *  own challenge against exactly this scope's held keys.
   *
   *  Typed `SyncAuthHandler`, not `RelayAuthHandler`: the loader's own auth
   *  context carries `relay`/`url`/`challenge`/`requirement`/the still-needed
   *  pubkey list/`reason` and NOT `request`, so a handler assigned here must
   *  not read `request`. That is the whole point of the narrower type — it
   *  makes the constraint visible to an external consumer of the public
   *  `SyncContext` / `syncAuthors` API
   *  rather than leaving it as an in-package convention. */
  onAuthRequired: SyncAuthHandler;
  /** Cooperative cancellation: return false to abort the walk between epochs. */
  alive?: () => boolean;
  /** Registers immediate transport cancellation and returns listener cleanup.
   * Manual contexts without this callback retain cooperative `alive` polling. */
  onCancel?: (cancel: () => void) => () => void;
  /** The sync-scoped debug logger (always a real value — constructed internally by
   *  each instance's own `syncContext()`, never `undefined`; see Pitfall 2). */
  logger: Debugger;
  /** The `:sync:decode` child logger for per-dropped-wrap detail (D-07), derived
   *  ONCE by `syncContext()` alongside `logger` — never re-`.extend()`d inside a
   *  decode loop, since `Debugger.extend()` allocates and re-runs namespace
   *  enable-matching on every call. */
  decodeLogger: Debugger;
}

/**
 * Fully sync every gift wrap at `authors` across the context relays and RESOLVE
 * only when done (the atomic barrier). Uses `createSyncLoader`, which probes each
 * relay for NIP-77 and reconciles via negentropy when supported, otherwise pages
 * backward through REQ blocks. Authentication waits only for requested authors
 * whose signing keys this scope actually holds; read-only control addresses
 * remain in the filter. When a relay refuses the request it
 * invokes `ctx.onAuthRequired` with the relay-reported still-needed pubkeys
 * narrowed to this operation's own `waitForAuth`, and the shared retry operator
 * resends once the keys land. Verified local history is included even when
 * negentropy transfers no events. Rejects when every relay fails or is skipped.
 * @param ctx The canonical store, relay transport and instance-held signers.
 * @param authors Exact stream addresses to fetch and authenticate on receive.
 * @param planes Optional held read descriptors. When supplied, every requested
 * address must resolve and its signed seal/rumor must satisfy that plane's binding
 * before insertion. Calls without descriptors still verify wrap kind, current
 * signature bytes and exact requested author before retention.
 */
export async function syncAuthors(
  ctx: SyncContext,
  authors: string[],
  planes?: ReadonlyMap<string, PlaneInfo>,
): Promise<NostrEvent[]> {
  return (await syncAuthorBatch(ctx, authors, planes)).events;
}

/** Internal finite authority fetch; selection and routing belong to the caller, outside the budget. */
export async function syncAuthorityAuthors(
  ctx: SyncContext,
  scheduler: SyncScheduler,
  authors: string[],
  planes: ReadonlyMap<string, PlaneInfo>,
): Promise<NostrEvent[]> {
  return (await syncAuthorBatch(ctx, authors, planes, undefined, scheduler)).events;
}

interface SyncAttempt {
  history: Map<string, DecodedEvent>;
  verification?: ControlVerification;
  held: Map<string, PlaneInfo>;
  requested: Set<string>;
}

function newAttempt(ctx: SyncContext, material: JoinMaterial): SyncAttempt {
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

function retainControl(attempt: SyncAttempt, event: DecodedEvent): void {
  const id = event.author + ":" + event.rumor.id;
  const prior = attempt.history.get(id);
  if (!prior || event.wrapId < prior.wrapId) attempt.history.set(id, event);
}

/**
 * Fully sync ONE epoch and decide how the walk continues. Drains every decoded
 * wrap into the caller's stores (via `ctx.route`) and awaits each plane's full
 * sync before reading the rekey plane.
 */
export async function syncEpoch(
  ctx: SyncContext,
  epochMaterial: JoinMaterial,
  prior: ConcordKeys | undefined,
  chainHasNext: boolean,
): Promise<EpochResult> {
  return syncEpochWithAttempt(ctx, epochMaterial, prior, chainHasNext, newAttempt(ctx, epochMaterial));
}

/** Scheduling hooks for an accepted epoch's authority read, separate from data completion. */
export interface AuthorityEpochOptions {
  /** Engine-owned incoming transport, which can outlive the epoch it started on. */
  incoming?: {
    track: (work: Promise<unknown>, retire: () => void) => void;
    route: (info: PlaneInfo, event: DecodedEvent) => void | Promise<void>;
    usable: () => void;
    advancing?: (handoff: () => void) => void;
    alive?: () => boolean;
    onCoordinateLost?: SyncContext["onCancel"];
    liveRekeys?: Observable<DecodedEvent>;
  };
  /** Budget only individual relay acquisitions, not routing, dependency resolution or successor selection. */
  transportScheduler?: SyncScheduler;
  /** Resolve this finite set of exact control dependencies using authenticated,
   * canonical held planes, even when optional history is disabled. The caller
   * verifies wrap/seal bytes and branch provenance; this helper admits only
   * requested edition coordinates, versions and hashes, then refolds authority.
   * Never return an indiscriminate archived plane or losing-fork heads. The resolver
   * runs outside the budget; use {@link syncAuthorityAuthors} for each relay read.
   */
  resolveControlEvidence?: (pending: readonly ControlPendingEvidence[]) => Promise<DecodedEvent[]>;
  /** Schedule independently owned data work from the initial current control fold,
   * before dependency reads. Called again only if resolving dependencies changes
   * channel descriptors; callers must schedule idempotently.
   * This synchronous notification must not wait for data completion; the caller owns
   * each scheduled job's errors, cancellation and drain.
   */
  onReady?: (keys: ConcordKeys) => void;
}

/**
 * CORD-06 §§2–3: independently prove each complete, owner-signed generation
 * on the exact predecessor, then choose the lowest delivered root, not the
 * latest timestamp. A retained pair can never substitute for this delivery.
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
    if (parsed.rotator !== owner) {
      // A bound delegated contender must go through the ordinary authority path.
      if (parsed.vac) return { kind: "none" };
      continue;
    }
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
    const idsByIndex = new Map<number, string>();
    const ciphers = new Set<string>();
    const sets = groupRotations(generation.map(({ parsed }) => parsed));
    if (sets.length !== 1 || !sets[0].complete) continue;
    const consistent = generation.every(({ event, parsed }) => {
      const existing = idsByIndex.get(parsed.chunkIndex);
      if (existing && existing !== event.rumor.id) return false;
      idsByIndex.set(parsed.chunkIndex, event.rumor.id);
      for (const blob of parsed.blobs) if (blob.locator === locator) ciphers.add(blob.wrapped);
      return true;
    });
    if (!consistent || ciphers.size > 1) return { kind: "none" };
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

/** CORD-06 §2–3: only an owner-signed positive successor can leave a partially reconciled startup read. */
async function incomingOwnerSuccessor(
  ctx: SyncContext,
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
  const state = foldControl([...control.values()], material, verification);
  const outcome = await readIncomingOwnerSuccessor(keys, candidates, ctx.self, ctx.signer, state.channels);
  if (ctx.alive?.() === false || !evidenceCurrent() || outcome.kind !== "adopt") return;
  return {
    epoch: material.root_epoch,
    keys,
    transition: "adopt",
    adoptedMaterial: outcome.next.material,
    selectedTransition: { keys, events: candidates, rotator: outcome.rotator, material: outcome.next.material },
    rumors: 0,
  };
}

interface IncomingCoreOptions {
  scheduler?: SyncScheduler;
  track: NonNullable<AuthorityEpochOptions["incoming"]>["track"];
  route: (info: PlaneInfo, event: DecodedEvent) => Promise<void>;
  onCleanRelay: (pendingPeers: boolean) => void;
  onAdmitted?: (info: PlaneInfo, event: DecodedEvent) => void;
}

/**
 * One guarded loader run. A verified rollover can hand off a still-observed
 * predecessor to the community; transport and admitted writes remain tracked.
 */
export function incomingCore(
  ctx: SyncContext,
  keys: ConcordKeys,
  authors: string[],
  { scheduler, track, route, onCleanRelay, onAdmitted }: IncomingCoreOptions,
): { settled: Promise<void>; handoff: () => void } {
  const controller = new AbortController();
  const retire = () => controller.abort();
  const cleanup = ctx.onCancel?.(retire);
  let handoff!: () => void;
  const detached = new Promise<void>((resolve) => handoff = resolve);
  const run = async () => {
    const signal = controller.signal;
    const batch = await streamAuthorBatch(
      {
        ...ctx,
        alive: () => !signal.aborted && ctx.alive?.() !== false,
        onCancel: (cancel) => {
          signal.addEventListener("abort", cancel, { once: true });
          if (signal.aborted) cancel();
          return () => signal.removeEventListener("abort", cancel);
        },
        route,
      },
      authors,
      keys.planes,
      { maxPending: 512 },
      { onCleanRelay, onAdmitted },
    );
    if (
      !batch.cancelled && ctx.alive?.() !== false &&
      !Object.values(batch.relays).some((relay) => relay.state === "complete")
    ) throw new Error("Incoming authority synchronization incomplete: no relay completed");
  };
  const settled = (async () => {
    if (!scheduler) return await run();
    let work: Promise<void> | undefined;
    try {
      const scheduled = await scheduler.schedule("authority", (signal) => {
        signal.addEventListener("abort", retire, { once: true });
        work = run();
        return Promise.race([work, detached]).finally(() => signal.removeEventListener("abort", retire));
      }, controller.signal);
      await scheduled.result;
      await work;
    } catch (err) {
      if (!controller.signal.aborted) throw err;
    }
  })().finally(cleanup);
  track(settled, retire);
  return { settled, handoff };
}

/** An exact dependency is a synchronization request, never a waiver of authority (CORD-04 §1/§5). */
function matchesControlEvidence(event: DecodedEvent, pending: ControlPendingEvidence): boolean {
  try {
    const rumor = event.rumor;
    if (
      rumor.kind !== CONTROL_KIND || typeof rumor.content !== "string" || !Array.isArray(rumor.tags) ||
      !rumor.tags.every((tag) => Array.isArray(tag) && tag.every((value) => typeof value === "string"))
    ) return false;
    if (["vsk", "eid", "ev", "ep"].some((name) => rumor.tags.find((value) => value[0] === name)?.length === 1)) {
      return false;
    }
    const tag = (name: string): string | undefined => rumor.tags.find((value) => value[0] === name)?.[1];
    const eid = tag("eid");
    const versionText = tag("ev") ?? "1";
    const vsk = tag("vsk");
    if (
      eid?.toLowerCase() !== pending.eid.toLowerCase() || !/^[1-9][0-9]*$/.test(versionText) ||
      vsk === undefined || !/^(0|[1-9][0-9]*)$/.test(vsk) || !Number.isSafeInteger(Number(vsk)) ||
      (pending.version === undefined && pending.hash === undefined)
    ) return false;
    const version = Number(versionText);
    if (!Number.isSafeInteger(version) || (pending.version !== undefined && version !== pending.version)) return false;
    const hash = pending.hash ?? computeEditionHash({
      vsk: Number(vsk),
      eid: pending.eid,
      version,
      prevHash: tag("ep"),
      content: rumor.content,
    });
    return resolveEditionPin([event], [pending.eid, versionText, hash]).kind === "matched";
  } catch {
    return false;
  }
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
  ctx: SyncContext,
  material: JoinMaterial,
  prior?: ConcordKeys,
  options: AuthorityEpochOptions = {},
): Promise<EpochResult> {
  return syncEpochWithAttempt(ctx, material, prior, false, newAttempt(ctx, material), undefined, options);
}

async function syncEpochWithAttempt(
  ctx: SyncContext,
  epochMaterial: JoinMaterial,
  prior: ConcordKeys | undefined,
  chainHasNext: boolean,
  attempt: SyncAttempt,
  heldNext?: JoinMaterial,
  authority?: AuthorityEpochOptions,
): Promise<EpochResult> {
  let rumors = 0;
  const emit = async (info: PlaneInfo, d: DecodedEvent) => {
    if (authority?.incoming?.alive?.() === false) return;
    await ctx.route(info, d);
    rumors++;
  };

  // 1. Derive with no channels yet; register the core planes. Registration only
  //    makes the keys resolvable — it no longer triggers an AUTH itself; the
  //    handler fires only when a relay actually refuses the request (D-01).
  let keys = deriveConcordKeys(epochMaterial, [], prior);
  ctx.signers.register([
    ...(keys.control.signing ? [keys.control.signing] : []),
    keys.guestbook,
    keys.dissolved,
    keys.nextBaseRekey.key,
  ]);
  attempt.held.set(keys.control.pk, keys.planes.get(keys.control.pk)!);

  // 2. Preserve the control / dissolved / next-rekey barrier. The compatibility
  // walk also includes guestbook; accepted-current authority never waits on it.
  const coreAuthors = [
    keys.control.pk,
    ...(!authority ? [keys.guestbook.pk] : []),
    keys.dissolved.pk,
    keys.nextBaseRekey.key.pk,
  ];
  const control: DecodedEvent[] = [];
  const guestbook: DecodedEvent[] = [];
  const dissolved: DecodedEvent[] = [];
  const rekey: DecodedEvent[] = [];
  if (authority?.incoming) {
    const incoming = authority.incoming;
    let accepting = true;
    let tombstone = false;
    let settled = false;
    let revision = 0;
    let pendingRekeys = 0;
    const changes = new BehaviorSubject(0);
    const seenRekeys = new Set<string>();
    const rememberRekey = (event: DecodedEvent) => {
      if (seenRekeys.has(event.rumor.id)) return false;
      seenRekeys.add(event.rumor.id);
      rekey.push(event);
      return true;
    };
    const live = incoming.liveRekeys?.subscribe((event) => {
      if (accepting && event.wrapAuthor === keys.nextBaseRekey.key.pk && rememberRekey(event)) {
        changes.next(++revision);
      }
    });
    const run = incomingCore(ctx, keys, coreAuthors, {
      scheduler: authority.transportScheduler,
      track: incoming.track,
      route: async (info, event) => {
        if (accepting) {
          if (info.type === "control") retainControl(attempt, event);
          else if (info.type === "rekey") rememberRekey(event);
        }
        await incoming.route(info, event);
        if (!accepting) return;
        rumors++;
        if (info.type === "rekey") {
          pendingRekeys--;
          changes.next(++revision);
        }
      },
      onCleanRelay: (pendingPeers) => {
        if (!accepting || !pendingPeers) return;
        // A clean source has completed this acquisition's foreground work.
        // The owning community still bounds, observes and drains its tail.
        run.handoff();
        incoming.usable();
        changes.next(++revision);
      },
      onAdmitted: (info) => {
        if (!accepting) return;
        if (info.type === "dissolved") tombstone = true;
        if (info.type === "rekey") {
          pendingRekeys++;
          revision++;
        }
      },
    });
    const terminal = run.settled.finally(() => {
      settled = true;
      changes.next(++revision);
    });
    void terminal.catch(() => {});
    try {
      let checked = -1;
      while (!settled && !tombstone && ctx.alive?.() !== false && incoming.alive?.() !== false) {
        const routed = await firstValueFrom(changes.pipe(filter((value) => value > checked)));
        if (settled || tombstone || ctx.alive?.() === false || incoming.alive?.() === false) break;
        checked = routed;
        if (pendingRekeys === 0 && routed === revision) {
          const early = await incomingOwnerSuccessor(
            ctx,
            keys,
            rekey,
            attempt.history,
            attempt.verification,
            () => !tombstone && incoming.alive?.() !== false && pendingRekeys === 0 && routed === revision,
          );
          if (early) {
            incoming.advancing?.(run.handoff);
            return { ...early, rumors };
          }
        }
      }
      await terminal;
      if (tombstone || ctx.alive?.() === false || incoming.alive?.() === false) {
        return { epoch: epochMaterial.root_epoch, keys, transition: "dissolved", rumors };
      }
    } finally {
      // The engine keeps the transport alive, but this attempt's evidence snapshot is closed.
      accepting = false;
      live?.unsubscribe();
      changes.complete();
    }
  } else {
    const coreBatch = await syncAuthorBatch(
      ctx,
      coreAuthors,
      keys.planes,
      epochMaterial.root_epoch,
      authority?.transportScheduler,
    );
    const coreFetched = coreBatch.events;
    // CORD-02 §9: death wins the whole fetched batch, before any epoch work is routed.
    for (const event of coreFetched) {
      const info = keys.planes.get(event.pubkey);
      if (info?.type !== "dissolved") continue;
      const decoded = decodeReceivedWrap(event, info);
      if (!decoded || !isDissolution(decoded.rumor, epochMaterial)) continue;
      await emit(info, decoded);
      return { epoch: epochMaterial.root_epoch, keys, transition: "dissolved", rumors };
    }

    let coreDecoded = 0;
    let coreDropped = coreBatch.dropped;
    // Wraps that never reached the decode boundary at all (no plane matches the
    // author). Counted so the aggregate always sums: fetched = decoded + dropped
    // + skipped — otherwise `fetched=10 decoded=0 dropped=0` reads as "all fine".
    let coreSkipped = coreBatch.skipped;
    for (const ev of coreFetched) {
      if (ctx.alive?.() === false) break;
      const info = keys.planes.get(ev.pubkey);
      if (!info) {
        coreSkipped++;
        continue;
      }
      const d = decodeReceivedWrap(ev, info);
      if (!d) {
        coreDropped++;
        ctx.decodeLogger("dropped wrap=%s plane=%s epoch=%d", ev.id.slice(0, 8), info.type, epochMaterial.root_epoch);
        continue;
      }
      coreDecoded++;
      if (info.type === "control") {
        control.push(d);
        retainControl(attempt, d);
      } else if (info.type === "guestbook") guestbook.push(d);
      else if (info.type === "dissolved") dissolved.push(d);
      else if (info.type === "rekey") rekey.push(d);
      else continue;
      await emit(info, d);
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
  }

  // 3. Fold control → channels, re-derive to reveal the channel addresses, then
  //    full-sync only the PUBLIC channel planes. Public channels derive from the
  //    community_root, so they rotate with the base and belong to this walk;
  //    PRIVATE channels are independently keyed and sync on their own lifecycle
  //    (ConcordPrivateChannel), lifted out of the community walk entirely.
  let state0 = foldControl([...attempt.history.values()], epochMaterial, attempt.verification);
  const initialDescriptors = authority ? canonicalJson(state0.channels) : undefined;
  if (authority && ctx.alive?.() !== false) {
    keys = deriveConcordKeys(epochMaterial, state0.channels, prior);
    ctx.signers.register(
      [...keys.channels.entries()]
        .filter(([id]) =>
          state0.channels.some((channel) => channel.channel_id === id && !channel.private && !channel.deleted)
        )
        .map(([, key]) => key),
    );
    authority.onReady?.(keys);
  }
  // CORD-04 §1/§5: exact pins and tracked chain gaps are synchronization
  // requests, never authority. Snapshot this finite batch; newly exposed
  // dependencies can retry at a later epoch/sync, without an unbounded loop.
  let requests = state0.controlVerification!.pending.filter((p) =>
    (p.reason === "chain-gap" || p.reason === "missing-pin" || p.reason === "pin-mismatch") &&
    (p.version !== undefined || p.hash !== undefined)
  );
  if (authority) {
    // CORD-04 §5/CORD-06 §2: a rotation's exact Grant can be absent from a
    // compacted current plane even when no control edition cites it. Acquire
    // only bound, well-formed dependencies; the refold still decides authority.
    const commitment = bytesToHex(
      epochKeyCommitment(epochMaterial.root_epoch, hexToBytes(epochMaterial.community_root)),
    );
    for (const event of currentBaseRekeys(epochMaterial, rekey)) {
      const parsed = parseRekeyResult(event);
      if (parsed.kind !== "parsed") continue;
      const candidate = parsed.value;
      if (
        candidate.rotator === epochMaterial.owner || !candidate.vac ||
        candidate.prevEpoch !== BigInt(epochMaterial.root_epoch) || candidate.prevCommit !== commitment ||
        candidate.vac[0].toLowerCase() !== grantLocator(hexToBytes(epochMaterial.community_id), candidate.rotator)
      ) continue;
      const pin = resolveEditionPin(attempt.history.values(), candidate.vac);
      if (pin.kind !== "missing" && pin.kind !== "mismatch") continue;
      requests.push({
        eid: pin.eid,
        version: pin.version,
        hash: candidate.vac[2].toLowerCase(),
        actor: candidate.rotator,
        reason: pin.kind === "missing" ? "missing-pin" : "pin-mismatch",
      });
    }
    requests = [...new Map(requests.map((pending) => [
      canonicalJson([pending.eid, pending.version, pending.hash, pending.actor, pending.reason]),
      pending,
    ])).values()].slice(0, 64);
  }
  for (const pending of requests) {
    if (authority?.incoming?.alive?.() === false) break;
    for (const [author, info] of attempt.held) {
      if (ctx.alive?.() === false || authority?.incoming?.alive?.() === false) break;
      const requestKey = JSON.stringify([
        epochMaterial.community_id,
        pending.eid,
        pending.version,
        pending.hash,
        author,
      ]);
      if (attempt.requested.has(requestKey)) continue;
      attempt.requested.add(requestKey);
      // Outer wraps contain no eid/ev/hash tags. Author filters are hints;
      // verify every returned signature and bind it to this exact held plane.
      const fetched = (await syncAuthorBatch(
        authority?.incoming?.alive
          ? {
            ...ctx,
            alive: () => ctx.alive?.() !== false && authority.incoming?.alive?.() !== false,
            onCancel: authority.incoming.onCoordinateLost,
          }
          : ctx,
        [author],
        attempt.held,
        undefined,
        authority?.transportScheduler,
      )).events;
      for (const event of fetched) {
        if (ctx.alive?.() === false) break;
        if (event.pubkey !== author) continue;
        const decoded = decodeReceivedWrap(event, info);
        if (!decoded) continue;
        const id = decoded.author + ":" + decoded.rumor.id;
        if (attempt.history.has(id)) continue;
        retainControl(attempt, decoded);
        control.push(decoded);
        await emit(info, decoded);
      }
    }
  }
  if (authority?.resolveControlEvidence && ctx.alive?.() !== false && authority.incoming?.alive?.() !== false) {
    const unresolved = requests.filter((pending) =>
      ![...attempt.history.values()].some((event) => matchesControlEvidence(event, pending))
    );
    if (unresolved.length) {
      const evidence = await authority.resolveControlEvidence(unresolved);
      const info = keys.planes.get(keys.control.pk)!;
      for (const event of evidence) {
        if (ctx.alive?.() === false) break;
        if (!unresolved.some((pending) => matchesControlEvidence(event, pending))) continue;
        const id = event.author + ":" + event.rumor.id;
        if (attempt.history.has(id)) continue;
        retainControl(attempt, event);
        control.push(event);
        await emit(info, event);
      }
    }
  }
  state0 = foldControl([...attempt.history.values()], epochMaterial, attempt.verification);
  attempt.verification = state0.controlVerification;
  keys = deriveConcordKeys(epochMaterial, state0.channels, prior);
  const publicIds = new Set(state0.channels.filter((c) => !c.private && !c.deleted).map((c) => c.channel_id));
  const publicKeys = [...keys.channels.entries()].filter(([id]) => publicIds.has(id)).map(([, k]) => k);
  ctx.signers.register(publicKeys);
  const channelDecoded: DecodedEvent[] = [];
  if (authority) {
    if (ctx.alive?.() !== false && canonicalJson(state0.channels) !== initialDescriptors) authority.onReady?.(keys);
  } else {
    const channelBatch = await syncAuthorBatch(
      ctx,
      publicKeys.map((k) => k.pk),
      keys.planes,
      epochMaterial.root_epoch,
    );
    const channelFetched = channelBatch.events;
    let channelDecodedCount = 0;
    let channelDropped = channelBatch.dropped;
    let channelSkipped = channelBatch.skipped; // never reached the decode boundary (see coreSkipped)
    for (const ev of channelFetched) {
      if (ctx.alive?.() === false) break;
      const info = keys.planes.get(ev.pubkey);
      if (!info || info.type !== "channel") {
        channelSkipped++;
        continue;
      }
      const d = decodeReceivedWrap(ev, info);
      if (!d) {
        channelDropped++;
        // The channel plane carries its OWN epoch (RESEARCH Pitfall 3) — report it
        // rather than the root epoch, so this line correlates with the same wrap
        // dropped by the live subscription (`community.ts`'s `onWrap`).
        ctx.decodeLogger(
          "dropped wrap=%s plane=%s epoch=%d",
          ev.id.slice(0, 8),
          info.type,
          info.epoch ?? epochMaterial.root_epoch,
        );
        continue;
      }
      channelDecodedCount++;
      channelDecoded.push(d);
      await emit(info, d);
    }
    // D-05 litmus: always-on, even for zero fetched public-channel wraps.
    ctx.logger(
      "public channels epoch=%d fetched=%d decoded=%d dropped=%d skipped=%d",
      epochMaterial.root_epoch,
      channelFetched.length + channelBatch.dropped + channelBatch.skipped,
      channelDecodedCount,
      channelDropped,
      channelSkipped,
    );
  }

  // 4. CORD-04 §5/CORD-06 §3: authority depends on verified roster support,
  // not chat-derived presence. Preserve the compatibility walk's membership fold.
  let state: CommunityState = state0;
  if (!authority) {
    const observed = new Map<string, number>();
    for (const d of [...control, ...guestbook, ...channelDecoded, ...dissolved]) {
      if (d.ms > (observed.get(d.author) ?? 0)) observed.set(d.author, d.ms);
    }
    const rolesMap = new Map<string, Role>(state0.roles.map((r) => [r.role_id, r]));
    const members = foldMembers(
      guestbook,
      observed,
      state0.banlist,
      (m) => resolveStanding(m, epochMaterial.owner, rolesMap, state0.grants),
      Date.now(),
      snapshotAuthorities(epochMaterial),
      vacVerifier(state0, PERM.KICK),
      state0.bannedAt,
    );
    state = { ...state0, members };
  }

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
  } else if (!authority || ctx.alive?.() !== false && authority.incoming?.alive?.() !== false) {
    const outcome = await readRekey(
      keys,
      candidateRekeys,
      refoundAuthority(state),
      ctx.self,
      ctx.signer,
      state.channels,
      canRemoveSelf,
      verifyVac,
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
    rumors,
    controlVerification: attempt.verification,
    controlHistory: [...attempt.history.values()],
  };
}

/**
 * Walk every epoch from the seed forward — fully syncing each (auth → all planes →
 * fold → rekey) before advancing — until we reach the tip, are removed, or can no
 * longer follow. Returns the tip keys so the caller can open the live subscription
 * there (and nowhere else).
 */
export async function syncEpochs(ctx: SyncContext, material: JoinMaterial): Promise<EpochWalkResult> {
  const epochs: EpochResult[] = [];
  let prior: ConcordKeys | undefined;
  let chain = buildChain(material);
  let tipKeys: ConcordKeys | undefined;
  let removed = false;
  const selectedTransitions: NonNullable<EpochResult["selectedTransition"]>[] = [];
  const attempt = newAttempt(ctx, material);

  for (let i = 0; i < chain.length; i++) {
    if (ctx.alive && !ctx.alive()) break;
    const result = await syncEpochWithAttempt(ctx, chain[i], prior, i + 1 < chain.length, attempt, chain[i + 1]);
    if (ctx.alive?.() === false) break;
    if (result.transition === "dissolved") {
      epochs.push(result);
      return { epochs, removed: false, dissolved: true, controlHistory: [...attempt.history.values()] };
    }
    prior = result.keys;
    epochs.push(result);

    if (result.transition === "adopt" && result.adoptedMaterial) {
      if (result.selectedTransition) selectedTransitions.push(result.selectedTransition);
      chain = [...chain, result.adoptedMaterial];
      continue;
    }
    if (result.transition === "known") {
      chain = chain.map((entry, index) =>
        index <= i ? entry : ({
          ...entry,
          held_roots: mergeRootHistory(entry.held_roots ?? [], result.keys.material.held_roots ?? [])
            .filter((root) => !isCurrentRootRecord(root, entry)),
        })
      );
      // D-04 cascade (Open Question 2): a strictly-lower re-read winner for this
      // known epoch beats what `chain[i+1]` already recorded — discard
      // chain[i+1..] (it was built on the abandoned branch) and rebuild the
      // continuation from the corrected root; the forward walk regenerates
      // everything past it from there. An equal-or-higher re-read keeps the
      // existing chain untouched (down-only — never re-fork a settled epoch).
      const next = chain[i + 1];
      if (
        result.reReadAdopted &&
        next &&
        // CORD-06 §3: root ordering selects siblings at the SAME epoch.
        // Saved legacy history may skip epochs; its N+1 is not a sibling of
        // the separately held N+2 tip and must never discard that continuation.
        result.reReadAdopted.epoch === next.root_epoch &&
        shouldAdoptRotation(hexToBytes(next.community_root), result.reReadAdopted.key)
      ) {
        if (result.selectedTransition) selectedTransitions.push(result.selectedTransition);
        chain = [...chain.slice(0, i + 1), result.reReadAdopted.material];
      } else if (result.reReadAdopted && next && result.reReadAdopted.epoch === next.root_epoch) {
        if (
          result.selectedTransition && result.reReadAdopted.material.community_root === next.community_root &&
          result.reReadAdopted.material.control_pk === next.control_pk && next.control_root === undefined &&
          result.reReadAdopted.material.control_root !== undefined
        ) selectedTransitions.push(result.selectedTransition);
        // Preserve newly discovered losing pairs even when down-only selection
        // keeps the already settled root. Never copy the losing control pair.
        chain = chain.map((entry, index) =>
          index <= i ? entry : ({
            ...entry,
            ...(index === i + 1 && result.reReadAdopted!.material.community_root === entry.community_root &&
                result.reReadAdopted!.material.control_pk === entry.control_pk && entry.control_root === undefined &&
                result.reReadAdopted!.material.control_root !== undefined
              ? { control_root: result.reReadAdopted!.material.control_root }
              : {}),
            held_roots: mergeRootHistory(entry.held_roots ?? [], result.reReadAdopted!.material.held_roots ?? [])
              .filter((root) => !isCurrentRootRecord(root, entry)),
          })
        );
      }
      continue;
    }
    // tip / cannot-follow: we still belong here → open live at these keys.
    // removed: a Refounding excluded us → no live subscription.
    if (result.transition === "removed") removed = true;
    else tipKeys = result.keys;
    break;
  }

  if (tipKeys && ctx.alive?.() !== false) {
    // CORD-06 §3: retained fork messages are reads only. Do not fold losing
    // control/Guestbook heads into authority or follow their rekey addresses.
    const visited = new Set(epochs.flatMap((epoch) => [...epoch.keys.channels.values()].map((key) => key.pk)));
    const historical = [...tipKeys.planes].filter(([pk, info]) => info.type === "channel" && !visited.has(pk));
    const batch = await syncAuthorBatch(ctx, historical.map(([pk]) => pk), tipKeys.planes, tipKeys.material.root_epoch);
    for (const event of batch.events) {
      if (ctx.alive?.() === false) break;
      const info = tipKeys.planes.get(event.pubkey)!;
      const decoded = decodeReceivedWrap(event, info);
      if (decoded) await ctx.route(info, decoded);
    }
  }

  return {
    epochs,
    tipKeys,
    removed,
    controlVerification: attempt.verification,
    controlHistory: [...attempt.history.values()],
    selectedTransitions,
  };
}

function rootEntry(material: JoinMaterial): HeldRootEntry {
  return {
    epoch: material.root_epoch,
    key: material.community_root,
    ...(material.refounder !== undefined ? { refounder: material.refounder } : {}),
    ...(material.prev_root !== undefined ? { prev_root: material.prev_root } : {}),
    ...(material.control_pk !== undefined ? { control_pk: material.control_pk } : {}),
    ...(material.control_root !== undefined ? { control_root: material.control_root } : {}),
  };
}

function mergeRootHistory(left: HeldRootEntry[], right: HeldRootEntry[]): HeldRootEntry[] {
  const entries = new Map<string, HeldRootEntry>();
  for (const entry of [...left, ...right]) {
    const id = JSON.stringify([
      entry.epoch,
      entry.key,
      entry.control_pk,
      entry.prev_root,
      entry.refounder,
      entry.candidate_id,
    ]);
    const old = entries.get(id);
    entries.set(id, old?.control_root ? old : entry);
  }
  return [...entries.values()];
}

function isCurrentRootRecord(root: HeldRootEntry, material: JoinMaterial): boolean {
  return root.candidate_id === undefined && root.epoch === material.root_epoch &&
    root.key === material.community_root &&
    root.control_pk === material.control_pk &&
    (root.control_root === undefined || root.control_root === material.control_root);
}

/**
 * The ordered chain of held roots an invite/material grants — epoch 0..current.
 * Each element is a per-epoch {@link JoinMaterial} carrying only the roots at or
 * before that epoch, so `deriveConcordKeys` addresses the right generation.
 */
export function buildChain(material: JoinMaterial): JoinMaterial[] {
  const tip = rootEntry(material);
  const roots = mergeRootHistory([tip], material.held_roots ?? []).sort((a, b) => a.epoch - b.epoch);
  const established = roots.filter((root) => root.candidate_id === undefined && root.epoch <= material.root_epoch);
  const uniq: HeldRootEntry[] = [];
  for (
    const epoch of [...new Set(established.map((root) => root.epoch))]
  ) {
    const previous = uniq.at(-1);
    const continuous = roots.filter((root) =>
      root.epoch === epoch && root.candidate_id === undefined &&
      (root.prev_root === undefined ||
        // CORD-06 §3: a fresh joiner already holds its authenticated tip and
        // fetches compaction there without possessing the predecessor secret.
        // This singleton read anchor never bypasses archived pair conflicts or
        // missing continuity between two held coordinates.
        (established.length === 1 && root === tip && previous === undefined) ||
        (previous?.epoch === epoch - 1 && root.prev_root === previous.key))
    );
    if (!continuous.length) break;
    // CORD-06 §3 orders read roots only. Unproven older saved history follows
    // its compatibility path; new branches must match the predecessor.
    const candidates = continuous.some((root) => root.prev_root !== undefined)
      ? continuous.filter((root) => root.prev_root !== undefined).sort((a, b) =>
        a.key < b.key ? -1 : a.key > b.key ? 1 : 0
      )
      : continuous;
    const selected = candidates[0];
    const lowest = candidates.filter((root) => root.key === selected.key);
    if (new Set(lowest.map((root) => root.control_pk)).size > 1) {
      // Accepted D-13: preserve a held pair; without an anchor, park the
      // lowest class rather than bypassing it for a higher read root.
      const held = continuous.find((root) => root === tip) ??
        continuous.find((root) => root.candidate_id === undefined);
      if (!held) break;
      uniq.push(held);
      continue;
    }
    const matching = candidates.filter((root) => root.key === selected.key && root.control_pk === selected.control_pk);
    uniq.push(
      matching.find((root) => root === tip) ?? matching.find((root) => root.control_root !== undefined) ?? selected,
    );
  }
  // Strip the tip's own `refounder` out of the spread base below — every
  // synthesized epoch attributes its OWN refounder instead (ROTATE-12/L01), so
  // the tip's must never leak onto a historical entry via `...base`.
  const { refounder: _tipRefounder, control_pk: _tipPk, control_root: _tipRoot, prev_root: _prev, ...base } = material;
  return uniq.map((r) => ({
    ...base,
    community_root: r.key,
    root_epoch: r.epoch,
    ...(r.prev_root !== undefined ? { prev_root: r.prev_root } : {}),
    ...("control_pk" in r ? { control_pk: r.control_pk } : {}),
    ...("control_root" in r ? { control_root: r.control_root } : {}),
    // ROTATE-12/L01: attribute EACH synthesized epoch's refounder from its OWN
    // held_roots entry — genesis (epoch 0) and pre-field entries fall back to
    // undefined (key omitted, not set to `undefined`, to keep the object shape
    // stable when there is none) — instead of stamping the TIP's refounder onto
    // every historical epoch (a forged-roster vector the moment any per-epoch
    // fold surfaces at foldMembers' snapshot-authorization gate).
    ...(r.refounder !== undefined ? { refounder: r.refounder } : {}),
    held_roots: roots.filter((o) => o !== r).sort((a, b) => b.epoch - a.epoch),
  }));
}

/** The logical plane a decoded wrap belongs to — the RumorStore key. Channels
 *  key by their stable id (shared across epochs); control/dissolved/rekey key by
 *  kind (not epoch-partitioned in this phase). The Guestbook rides the epoch
 *  (CORD-02 §5), so its key includes `info.epoch` — a Refounding's new epoch
 *  starts a fresh store, and `foldMembers` reads only the current epoch's Joins/
 *  Leaves/Kicks/Snapshots + observed authors, so a removed member's prior-epoch
 *  activity can't resurrect them. Old-epoch guestbook stores stay addressable for
 *  reading history until the retention trim (`adoptRefounding`, D-03) disposes
 *  them once their epoch leaves `held_roots`. */
export function planeStoreKey(info: PlaneInfo): string {
  if (info.type === "channel") return `channel:${info.channelId}`;
  if (info.type === "guestbook") return `guestbook@${info.epoch}`;
  return info.type;
}
