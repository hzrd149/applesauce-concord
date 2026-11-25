// The compatibility epoch walk (CORD-06): fully sync every plane of each held epoch, then follow its rekey plane to
// the tip. The accepted-current authority read lives in `current-authority-read.ts`; both share `epoch-selection.ts`.

import { foldAt } from "../runtime/clock.ts";
import { hexToBytes } from "@noble/hashes/utils.js";

import type { ConcordKeys } from "../../helpers/keys.ts";
import type { GroupKey } from "../../helpers/crypto.ts";
import { foldControl } from "../../helpers/control.ts";
import { foldMembers, snapshotAuthorities } from "../../helpers/guestbook.ts";
import { resolveStanding, vacVerifier } from "../../helpers/permissions.ts";
import { shouldAdoptRotation } from "../../helpers/rekey.ts";
import {
  type CommunityState,
  type ControlVerification,
  type DecodedEvent,
  type HeldRootEntry,
  type JoinMaterial,
  PERM,
  type Role,
} from "../../types.ts";
import { syncAuthorBatch } from "./sync-batch.ts";
import { openSyncContext, type SyncContext } from "./sync.ts";
import {
  claimDependencyAuthors,
  controlDependencyRequests,
  type EpochEvidence,
  type EpochResult,
  type EpochWalkContext,
  newAttempt,
  openEpoch,
  readCoreBatch,
  readDependencyBatch,
  refoldEpoch,
  selectTransition,
  type SyncAttempt,
} from "./epoch-selection.ts";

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
  const opened = openSyncContext(ctx);
  try {
    const walk = opened.ctx;
    return await walkEpoch(walk, epochMaterial, prior, chainHasNext, newAttempt(walk, epochMaterial));
  } finally {
    opened.dispose();
  }
}

async function walkEpoch(
  ctx: EpochWalkContext,
  epochMaterial: JoinMaterial,
  prior: ConcordKeys | undefined,
  chainHasNext: boolean,
  attempt: SyncAttempt,
  heldNext?: JoinMaterial,
): Promise<EpochResult> {
  // 1. Derive with no channels yet; register the core planes.
  const evidence = openEpoch(ctx, epochMaterial, prior, attempt);
  const { keys } = evidence;

  // 2. Preserve the control / dissolved / next-rekey barrier. The compatibility
  // walk also includes guestbook.
  const coreAuthors = [keys.control.pk, keys.guestbook.pk, keys.dissolved.pk, keys.nextBaseRekey.key.pk];
  if (await readCoreBatch(ctx, evidence, epochMaterial, coreAuthors)) {
    return { epoch: epochMaterial.root_epoch, keys, transition: "dissolved", rumors: evidence.rumors };
  }

  // 3. Fold control → channels, acquire exact dependencies, re-derive to reveal the
  //    channel addresses, then full-sync only the PUBLIC channel planes.
  const requests = controlDependencyRequests(
    foldControl([...attempt.history.values()], epochMaterial, attempt.verification, foldAt(ctx.now)),
  );
  const needed = claimDependencyAuthors(epochMaterial, requests, attempt);
  if (needed.size && !ctx.signal.aborted) await readDependencyBatch(ctx, evidence, needed);
  const { state0, publicKeys } = refoldEpoch(ctx, evidence, epochMaterial, prior);
  const channelDecoded = await readPublicChannels(ctx, evidence, epochMaterial, publicKeys);

  // 4. Preserve the compatibility walk's membership fold.
  const observed = new Map<string, number>();
  for (const d of [...evidence.control, ...evidence.guestbook, ...channelDecoded, ...evidence.dissolved]) {
    if (d.ms > (observed.get(d.author) ?? 0)) observed.set(d.author, d.ms);
  }
  const rolesMap = new Map<string, Role>(state0.roles.map((r) => [r.role_id, r]));
  const members = foldMembers(
    evidence.guestbook,
    observed,
    state0.banlist,
    (m) => resolveStanding(m, epochMaterial.owner, rolesMap, state0.grants),
    Date.now(),
    snapshotAuthorities(epochMaterial),
    vacVerifier(state0, PERM.KICK),
    state0.bannedAt,
  );
  const state: CommunityState = { ...state0, members };

  return await selectTransition(ctx, evidence, epochMaterial, prior, state, { chainHasNext, heldNext, read: true });
}

async function readPublicChannels(
  ctx: EpochWalkContext,
  evidence: EpochEvidence,
  epochMaterial: JoinMaterial,
  publicKeys: GroupKey[],
): Promise<DecodedEvent[]> {
  const keys = evidence.keys;
  const channelDecoded: DecodedEvent[] = [];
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
    if (ctx.signal.aborted) break;
    const info = keys.planes.get(ev.pubkey);
    if (!info || info.type !== "channel") {
      channelSkipped++;
      continue;
    }
    const d = channelBatch.decode(ev, info);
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
    await evidence.emit(info, d, ev);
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
  return channelDecoded;
}

/**
 * Walk every epoch from the seed forward — fully syncing each (auth → all planes →
 * fold → rekey) before advancing — until we reach the tip, are removed, or can no
 * longer follow. Returns the tip keys so the caller can open the live subscription
 * there (and nowhere else).
 */
export async function syncEpochs(context: SyncContext, material: JoinMaterial): Promise<EpochWalkResult> {
  const opened = openSyncContext(context);
  try {
    return await walkEpochs(opened.ctx, material, opened.poll);
  } finally {
    opened.dispose();
  }
}

async function walkEpochs(
  ctx: EpochWalkContext,
  material: JoinMaterial,
  poll: () => boolean,
): Promise<EpochWalkResult> {
  const epochs: EpochResult[] = [];
  let prior: ConcordKeys | undefined;
  let chain = buildChain(material);
  let tipKeys: ConcordKeys | undefined;
  let removed = false;
  const selectedTransitions: NonNullable<EpochResult["selectedTransition"]>[] = [];
  const attempt = newAttempt(ctx, material);

  for (let i = 0; i < chain.length; i++) {
    if (poll()) break;
    const result = await walkEpoch(ctx, chain[i], prior, i + 1 < chain.length, attempt, chain[i + 1]);
    if (poll()) break;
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

  if (tipKeys && !poll()) {
    // CORD-06 §3: retained fork messages are reads only. Do not fold losing
    // control/Guestbook heads into authority or follow their rekey addresses.
    const visited = new Set(epochs.flatMap((epoch) => [...epoch.keys.channels.values()].map((key) => key.pk)));
    const historical = [...tipKeys.planes].filter(([pk, info]) => info.type === "channel" && !visited.has(pk));
    const batch = await syncAuthorBatch(ctx, historical.map(([pk]) => pk), tipKeys.planes, tipKeys.material.root_epoch);
    for (const event of batch.events) {
      if (poll()) break;
      const info = tipKeys.planes.get(event.pubkey)!;
      const decoded = batch.decode(event, info);
      if (decoded) await ctx.route(info, decoded, undefined, event);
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
