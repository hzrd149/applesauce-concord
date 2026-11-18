import { sha256 } from "@noble/hashes/sha2.js";
import { bytesToHex } from "@noble/hashes/utils.js";
import { foldControl } from "../../helpers/control.ts";
import { controlKeyFor } from "../../helpers/crypto.ts";
import type { ConcordKeys, PlaneInfo } from "../../helpers/keys.ts";
import type {
  ChannelMetadata,
  ControlVerification,
  DecodedEvent,
  JoinMaterial,
  VerifiedControlHead,
} from "../../types.ts";
import { StreamSigners } from "../runtime/auth.ts";
import { decodeReceivedWrap } from "./receive.ts";
import type { SyncScheduler } from "./scheduler.ts";
import { syncAuthors, type SyncContext } from "./sync.ts";

type HeldRoot = NonNullable<JoinMaterial["held_roots"]>[number];
const branchScopes = new WeakMap<JoinMaterial, string | undefined>();

/** A partition name can identify the complete read/sign pair without exposing its secret. */
export function controlPairScope(material: JoinMaterial): string {
  return bytesToHex(sha256(new TextEncoder().encode(JSON.stringify([
    "concord/control-partition/v1",
    material.community_id,
    material.root_epoch,
    material.community_root,
    controlKeyFor(material).pk,
  ]))));
}

/** Archive coordinates are read capabilities, not evidence that the epochs are connected. */
export function archiveCoordinate(root: HeldRoot): string {
  return JSON.stringify([root.epoch, root.key, root.control_pk]);
}

/** Build the exact archive plane, with no inherited tip keys, lineage or private channel capabilities. */
export function archiveMaterial(material: JoinMaterial, held: HeldRoot): JoinMaterial {
  const { control_pk: _pk, control_root: _root, refounder: _refounder, prev_root: _prev, ...base } = material;
  return {
    ...base,
    community_root: held.key,
    root_epoch: held.epoch,
    channels: [],
    held_roots: [],
    ...(held.control_pk !== undefined ? { control_pk: held.control_pk } : {}),
    ...(held.control_root !== undefined ? { control_root: held.control_root } : {}),
    ...(held.prev_root !== undefined ? { prev_root: held.prev_root } : {}),
    ...(held.refounder !== undefined ? { refounder: held.refounder } : {}),
  };
}

/** Preserve the displaced accepted pair as a read archive, not a tentative candidate. */
export function archiveDisplacedTip(winner: JoinMaterial, displaced: JoinMaterial): JoinMaterial {
  const {
    root_epoch: epoch,
    community_root: key,
    prev_root,
    refounder,
    control_pk,
    control_root,
  } = displaced;
  return {
    ...winner,
    held_roots: [...winner.held_roots ?? [], { epoch, key, prev_root, refounder, control_pk, control_root }],
  };
}

/** CORD-06 §2/§3: follow only unambiguous, explicitly linked accepted parents. */
export function explicitAncestors(material: JoinMaterial): JoinMaterial[] {
  return acceptedLineage(material).ancestors;
}

function acceptedLineage(material: JoinMaterial): {
  ancestors: JoinMaterial[];
  ambiguousAt?: number;
} {
  const ancestors: JoinMaterial[] = [];
  let child = material;
  const held = (material.held_roots ?? []).filter((root) => root.candidate_id === undefined);
  while (child.prev_root !== undefined) {
    const parents = held.filter((root) => root.epoch === child.root_epoch - 1 && root.key === child.prev_root);
    if (!parents.length) break;
    const control = new Set(parents.map((root) => {
      try {
        return controlKeyFor(archiveMaterial(material, root)).pk;
      } catch {
        return undefined;
      }
    }));
    if (control.size !== 1 || control.has(undefined)) return { ancestors, ambiguousAt: child.root_epoch - 1 };
    const parent = parents.find((root) => root.control_root !== undefined) ?? parents[0];
    child = archiveMaterial(material, parent);
    const prior = new Set(parents.flatMap((root) => root.prev_root === undefined ? [] : [root.prev_root]));
    if (prior.size > 1) {
      const { prev_root: _ambiguous, ...trustedPair } = child;
      ancestors.push(trustedPair);
      return { ancestors, ambiguousAt: child.root_epoch - 1 };
    }
    if (prior.size === 1) child = { ...child, prev_root: [...prior][0] };
    ancestors.push(child);
  }
  return { ancestors };
}

/** Exact citations cannot come from a root contradicted by an accepted explicit predecessor. */
export function controlDependencyRoots(material: JoinMaterial): HeldRoot[] {
  const { ancestors, ambiguousAt } = acceptedLineage(material);
  const known = [material, ...ancestors];
  const scoped = !!controlBranchScope(material);
  return (material.held_roots ?? []).filter((root) =>
    root.candidate_id === undefined &&
    (ambiguousAt === undefined || root.epoch > ambiguousAt) &&
    !known.some((child) =>
      child.root_epoch === root.epoch + 1 && child.prev_root !== undefined && child.prev_root !== root.key
    ) &&
    (!scoped || ancestors.some((ancestor) => {
      if (ancestor.root_epoch !== root.epoch || ancestor.community_root !== root.key) return false;
      try {
        return controlKeyFor(ancestor).pk === controlKeyFor(archiveMaterial(material, root)).pk;
      } catch {
        return false;
      }
    }))
  ).sort((left, right) => right.epoch - left.epoch);
}

/**
 * Persist branch isolation using the accepted archive and its opaque full-pair identity.
 * Forward descendants use the same scope so canonical Control floors remain continuous.
 */
export function controlBranchScope(material: JoinMaterial): string | undefined {
  if (branchScopes.has(material)) return branchScopes.get(material);
  const held = (material.held_roots ?? []).filter((root) => root.candidate_id === undefined);
  const crossesConflict = (coordinate: JoinMaterial) => {
    const scope = controlKeyFor(coordinate).pk;
    const conflict = held.some((root) => {
      if (root.epoch !== coordinate.root_epoch) return false;
      if (root.key !== coordinate.community_root) return true;
      try {
        return controlKeyFor(archiveMaterial(material, root)).pk !== scope;
      } catch {
        return false;
      }
    });
    return conflict ? controlPairScope(coordinate) : undefined;
  };
  for (const coordinate of [material, ...explicitAncestors(material)]) {
    const scope = crossesConflict(coordinate);
    if (scope !== undefined) {
      branchScopes.set(material, scope);
      return scope;
    }
  }
  // A prev_root alone cannot distinguish same-root Control pairs. Never
  // fall back to the old non-provenanced partition in the presence of ambiguity.
  for (const root of held) {
    try {
      if (crossesConflict(archiveMaterial(material, root)) !== undefined) {
        const scope = controlPairScope(material);
        branchScopes.set(material, scope);
        return scope;
      }
    } catch { /* An invalid archived control pair does not identify a branch. */ }
  }
  branchScopes.set(material, undefined);
  return undefined;
}

/** All tracked obligations, including a Grant cited historically or a durable removal floor. */
export function controlFloors(verification: ControlVerification): VerifiedControlHead[] {
  return [
    ...verification.heads.values(),
    ...verification.removals.values(),
    ...[...verification.grantHistory.values()].flat(),
    ...(verification.activation ? [verification.activation.witness] : []),
    ...(verification.compactionSupport ?? []),
  ];
}

/** Reuse only already verified floors with positive provenance on the surviving chain. */
export function continuingControlVerification(
  previous: ControlVerification | undefined,
  supportedRumors: ReadonlySet<string>,
): { verification?: ControlVerification; unresolved: VerifiedControlHead[] } {
  if (!previous) return { unresolved: [] };
  const supported = (head: VerifiedControlHead) => supportedRumors.has(head.edition.rumor.id);
  // A head under the losing wrapper might have been a shared ancestor head
  // rewrapped there during compaction. Absence of proof is never losing-only proof.
  const unresolved = controlFloors(previous).filter((head) => !supported(head));
  return {
    unresolved,
    verification: {
      ...previous,
      heads: new Map([...previous.heads].filter(([, head]) => supported(head))),
      removals: new Map([...previous.removals].filter(([, head]) => supported(head))),
      grantHistory: new Map([...previous.grantHistory].map(([id, heads]) => [id, heads.filter(supported)])),
      activation: previous.activation && supported(previous.activation.witness) ? previous.activation : undefined,
      compactionSupport: previous.compactionSupport?.filter(supported),
      writerLedgers: undefined, // rebuild address windows only from evidence on the surviving branch
      pending: [],
      suspended: new Set(),
    },
  };
}

/** Merge already-qualified obligations without letting an older bootstrap lower a floor. */
export function mergeControlVerification(
  observed: ControlVerification | undefined,
  tracked: ControlVerification | undefined,
): ControlVerification | undefined {
  if (!observed || !tracked) return tracked ?? observed;
  const merge = (left: Map<string, VerifiedControlHead>, right: Map<string, VerifiedControlHead>) => {
    const combined = new Map(left);
    for (const [id, head] of right) {
      if (BigInt(head.version) >= BigInt(combined.get(id)?.version ?? 0)) combined.set(id, head);
    }
    return combined;
  };
  const grantHistory = new Map(observed.grantHistory);
  for (const [eid, trackedHeads] of tracked.grantHistory) {
    const heads = new Map((grantHistory.get(eid) ?? []).map((head) => [head.edition.rumor.id, head]));
    for (const head of trackedHeads) heads.set(head.edition.rumor.id, head);
    grantHistory.set(eid, [...heads.values()]);
  }
  return {
    ...observed,
    heads: merge(observed.heads, tracked.heads),
    removals: merge(observed.removals, tracked.removals),
    grantHistory,
    activation: tracked.activation ?? observed.activation,
    compactionSupport: [...new Map(
      [...(observed.compactionSupport ?? []), ...(tracked.compactionSupport ?? [])].map((head) => [head.hash, head]),
    ).values()],
  };
}

/** CORD-03 §3: a verified historical definition may reveal a public plane absent from today's Control. */
export function archiveChannels(material: JoinMaterial, evidence: DecodedEvent[]): ChannelMetadata[] {
  // Never supply today's verification floors or feed these heads back into the live fold.
  return foldControl(evidence, material).channels.filter((channel) => !channel.private);
}

/** The held public descriptor gets the currently accepted retirement bound, never a bound from staged metadata. */
export function archiveChannelPlane(keys: ConcordKeys, author: string, retiredAt?: number): PlaneInfo | undefined {
  const plane = keys.planes.get(author);
  if (plane?.type !== "channel") return;
  return Number.isSafeInteger(retiredAt) ? { ...plane, retiredAt } : plane;
}

/** Read a finite set of exact planes in the shared history lane; keep decoded evidence separate from live stores. */
export async function readHistoricalPlanes(
  context: SyncContext,
  scheduler: SyncScheduler,
  keys: ConcordKeys,
  authors: string[],
  signal: AbortSignal,
): Promise<DecodedEvent[]> {
  const signers = new StreamSigners();
  signers.register([
    ...(keys.control.signing ? [keys.control.signing] : []),
    keys.nextBaseRekey.key,
    keys.dissolved,
  ]);
  const { result } = await scheduler.schedule("history", (transportSignal) =>
    syncAuthors(
      {
        ...context,
        signers,
        onAuthRequired: signers.onAuthRequired,
        alive: () => !transportSignal.aborted && context.alive?.() !== false,
        onCancel: (cancel) => {
          transportSignal.addEventListener("abort", cancel, { once: true });
          return () => transportSignal.removeEventListener("abort", cancel);
        },
      },
      authors,
      keys.planes,
    ), signal);
  const wraps = await result;
  signal.throwIfAborted();
  return wraps.flatMap((wrap) => {
    const info = keys.planes.get(wrap.pubkey);
    const decoded = info && decodeReceivedWrap(wrap, info);
    return decoded ? [decoded] : [];
  });
}
