// CORD-06 §3: a stored, unfinished Refounding resumes its own signed request, and `refound()` refuses it once it can no
// longer be finished. These checks are shared by `refound()`, `discardPendingRefounding()` and
// `banMembers({ refound: true })`, so all three agree on which stored records `refound()` refuses. Internal: not
// exported from any barrel.

import { isCurrentStaff } from "../../helpers/permissions.ts";
import { type RefoundingPlan, rollForwardChannel } from "../../helpers/keys.ts";
import { resolveEditionPin } from "../../helpers/editions.ts";
import type { CommunityState, DecodedEvent, JoinMaterial } from "../../types.ts";
import type { Debugger } from "applesauce-core";
import { logger } from "../../logger.ts";
import type { PendingRefoundingRecord, PendingRefoundingRefusal } from "./refounding.ts";
import type { PendingRefoundingStore } from "./pending-refounding-store.ts";

/** A Refounding request: who keeps the new root, who is excluded, and which private channels are rotated for whom. */
export interface RefoundingRequest {
  /** Retire links minted before the successor epoch (CORD-06 §3). */
  sever?: boolean;
  /** Members who receive the new root. */
  keep: string[];
  /** Members who are excluded from it. */
  exclude?: string[];
  /** Private channels rotated alongside, each delivered to its own keep set. */
  channelRekeys?: Array<{ channelId: string; keep: string[] }>;
}

/** What a Refounding preparation is bound to, read from the community at call time. */
export interface PreparationView {
  /** The community's current material. */
  material: JoinMaterial;
  /** The rotating account. */
  actor: string;
  /** The community's current folded state. */
  state: CommunityState;
  /** The serialized original seals of every Control head; throws when one is unavailable. */
  originals(): string[];
  /** Authenticated raw Control evidence from the held tip and its exact predecessor, for missing-data checks. */
  evidence?(): DecodedEvent[];
}

/** The request a stored Refounding resumes instead of the caller's, or undefined when it does not record one. */
export function resumedRequest(stored: PendingRefoundingRecord): RefoundingRequest | undefined {
  if (!stored.preparation) return undefined;
  // CORD-06 §3: retries resume signed work, never caller replacement options.
  const saved = JSON.parse(stored.preparation.request) as {
    recipients: string[];
    excluded: string[];
    channels: Array<[string, string[]]>;
    sever?: boolean;
  };
  // The fingerprint lists recipients in the original call order, which `preparation.recipients` keeps and the sorted
  // request does not. Fall back to the request when the two do not name the same members.
  const ordered = stored.preparation.recipients.map((recipient) => recipient.pubkey);
  const same = JSON.stringify([...ordered].sort()) === JSON.stringify([...saved.recipients].sort());
  return {
    keep: same ? ordered : saved.recipients,
    exclude: saved.excluded,
    channelRekeys: saved.channels.map(([channelId, keep]) => ({ channelId, keep })),
    sever: saved.sever === true,
  };
}

/** The recipients of the new root for `request`: the actor first, then every kept member once, minus the excluded. */
export function refoundingRecipients(actor: string, request: RefoundingRequest): string[] {
  const excluded = new Set(request.exclude ?? []);
  return [...new Set([actor, ...request.keep])].filter((pubkey) => !excluded.has(pubkey));
}

/**
 * The preparation fingerprint `refound()` stores with a record and compares on resume: the material, actor, roles,
 * grants, bans, channels, verified heads and original seals, and each recipient's staff standing.
 */
export function preparationFingerprint(view: PreparationView, recipients: readonly string[]): string {
  const { state } = view;
  const verification = state.controlVerification;
  return JSON.stringify({
    material: view.material,
    actor: view.actor,
    roles: [...state.roles].sort((a, b) => a.role_id.localeCompare(b.role_id)),
    grants: [...state.grants].sort(),
    bans: [...state.banlist].sort(),
    channels: state.channels,
    heads: verification
      ? [...verification.heads].map((
        [eid, h],
      ) => [eid, h.vsk, h.version, h.hash, h.edition.author, h.edition.rumor.id]).sort()
      : [],
    suspended: verification ? [...verification.suspended].sort() : [],
    support: verification
      ? [...verification.grantHistory].map((
        [eid, history],
      ) => [eid, history.map((h) => [h.version, h.hash]).sort()]).sort()
      : [],
    recipients: recipients.map((pubkey) => [pubkey, isCurrentStaff(state, pubkey)]),
    originals: view.originals(),
  });
}

/** Whether `stored` lost an equal-epoch race to a lower root, so `refound()` recovers it instead (CORD-06 §3). */
export function isLosingRefounding(stored: PendingRefoundingRecord, material: JoinMaterial): boolean {
  return material.root_epoch === stored.plan.newEpoch &&
    material.community_root < stored.plan.next.material.community_root;
}

/** Whether the exact prepared successor, including its signing capability and origin, is installed (CORD-06 §3). */
export function isPreparedSuccessor(stored: PendingRefoundingRecord, material: JoinMaterial): boolean {
  const next = stored.plan.next.material;
  const fields = [
    "community_id",
    "owner",
    "owner_salt",
    "community_root",
    "root_epoch",
    "control_pk",
    "control_root",
  ] as const;
  return fields.every((field) => material[field] === next[field]) &&
    (material.prev_root === undefined || material.prev_root === next.prev_root) &&
    (material.refounder === undefined || material.refounder === next.refounder);
}

/** A stage whose mandatory coverage and adoption were already checked and persisted. */
export function isCompletedRefounding(stored: PendingRefoundingRecord, material: JoinMaterial): boolean {
  return (stored.stage === "mandatory-confirmed" || stored.stage === "adopted" ||
    stored.stage === "snapshot-attempted") &&
    isPreparedSuccessor(stored, material);
}

const preparedChannelSecrets = new WeakMap<RefoundingPlan, ReadonlyMap<string, string>>();

/** Associate verified signed bundle keys with a plan without storing another copy of their plaintext. */
export function rememberPreparedChannelSecrets(plan: RefoundingPlan, secrets: ReadonlyMap<string, string>): void {
  preparedChannelSecrets.set(plan, secrets);
}

/** Install only channel successors reopened from this plan's authenticated blobs after mandatory publication. */
export function preparedSuccessorMaterial(plan: RefoundingPlan): JoinMaterial {
  const secrets = preparedChannelSecrets.get(plan);
  if (plan.channelRekeyWraps.length && !secrets) throw new Error("missing authenticated bundled channel successors");
  return {
    ...plan.next.material,
    channels: plan.next.material.channels.map((channel) => {
      const key = secrets?.get(channel.id);
      return key ? rollForwardChannel(channel, key, channel.epoch + 1) : channel;
    }),
  };
}

/**
 * Only the exact prepared successor can use the prior material coordinate for fingerprinting. Its verified Control
 * fold and original seals are still compared against the preparation: compaction carries the same signed heads.
 */
export function pendingPreparationFingerprint(
  stored: PendingRefoundingRecord,
  view: PreparationView,
  recipients: readonly string[],
  legacyPrior?: JoinMaterial,
): string {
  const prior = stored.preparation
    ? (JSON.parse(stored.preparation.fingerprint) as { material: JoinMaterial }).material
    : legacyPrior;
  if (!prior) return preparationFingerprint(view, recipients);
  const successor = isPreparedSuccessor(stored, view.material);
  let material = view.material;
  if (successor) {
    // Only replace rotation-owned fields. A relay or other local membership edit is not our adoption.
    const {
      community_root: _root,
      root_epoch: _epoch,
      control_pk: _pk,
      control_root: _control,
      prev_root: _prev,
      refounder: _refounder,
      held_roots: _history,
      last_sever_epoch: _sever,
      ...local
    } = material;
    material = { ...prior, ...local };
  }
  const secrets = preparedChannelSecrets.get(stored.plan);
  if (secrets?.size && (successor || view.material.root_epoch === stored.priorEpoch)) {
    material = {
      ...material,
      channels: material.channels.map((channel) => {
        const before = prior.channels.find(({ id }) => id === channel.id);
        return before && channel.name === before.name && channel.epoch === before.epoch + 1 &&
            channel.key === secrets.get(channel.id) &&
            channel.held?.some(({ key, epoch }) => key === before.key && epoch === before.epoch)
          ? before
          : channel;
      }),
    };
  }
  return preparationFingerprint({ ...view, material }, recipients);
}

/**
 * Why `refound()` refuses to finish `stored` at `material` (CORD-06 §3), or undefined when it would resume or recover
 * it. An undefined fingerprint means it cannot be computed now, which is not a refusal of the record.
 */
export function pendingRefoundingRefusal(
  stored: PendingRefoundingRecord,
  material: JoinMaterial,
  fingerprint: () => string | undefined,
): PendingRefoundingRefusal | undefined {
  if (isLosingRefounding(stored, material)) return undefined;
  if (isCompletedRefounding(stored, material)) return undefined;
  if (stored.blocked) return "blocked";
  const atNext = isPreparedSuccessor(stored, material);
  if (stored.priorEpoch !== material.root_epoch && !atNext) return "other-epoch";
  if (stored.preparation) {
    const current = fingerprint();
    if (current !== undefined && stored.preparation.fingerprint !== current) return "preparation-changed";
  }
  return undefined;
}

/** Why `refound()` refuses the stored record against the community `view`, computing the fingerprint of its request. */
export function storedRefoundingRefusal(
  stored: PendingRefoundingRecord,
  view: PreparationView,
): PendingRefoundingRefusal | undefined {
  return pendingRefoundingRefusal(stored, view.material, () => {
    const request = resumedRequest(stored);
    if (!request) return undefined;
    try {
      if (stored.preparation && isPreparedSuccessor(stored, view.material)) {
        const baseline = JSON.parse(stored.preparation.fingerprint) as {
          originals: string[];
          support: Array<[string, Array<[number, string]>]>;
        };
        const verification = view.state.controlVerification;
        // A cold successor may have neither compaction nor predecessor Grant history yet. Missing evidence
        // alone is not grounds to discard the only copy of an authenticated signed operation.
        const originals = new Set(view.originals());
        const missing = baseline.originals.filter((seal) => !originals.has(seal));
        const missingSupport = baseline.support.flatMap(([eid, history]) =>
          history.filter(([version, hash]) =>
            !verification?.grantHistory.get(eid)?.some((h) => h.version === version && h.hash === hash)
          ).map(([version, hash]) => [eid, String(version), hash] as const)
        );
        if (missing.length || missingSupport.length) {
          const events = view.evidence?.() ?? [];
          const held = new Set(events.map(({ seal }) => JSON.stringify(seal)));
          if (
            missing.some((seal) => !held.has(seal)) ||
            missingSupport.some((pin) => resolveEditionPin(events, [...pin]).kind !== "matched")
          ) return undefined;
        }
      }
      return pendingPreparationFingerprint(stored, view, refoundingRecipients(view.actor, request));
    } catch {
      // A Control head whose original seal is not held yet is a sync gap, not a refusal of the record.
      return undefined;
    }
  });
}

/** What {@link discardRefusedRefounding} reads from its community. */
export interface DiscardRefoundingHost {
  /** The community's stored-Refounding slot. */
  store: Pick<PendingRefoundingStore, "load" | "remove">;
  /** Why the record cannot be resumed, including any required Control acquisition after a cold restore. */
  refusal(stored: PendingRefoundingRecord): Promise<PendingRefoundingRefusal | undefined>;
  /** Optional developer logger for a discarded record. */
  log?: Debugger;
}

/**
 * Remove the stored Refounding when `refound()` refuses to finish it. Resolves whether a record was removed;
 * a record `refound()` can still finish is kept.
 */
export async function discardRefusedRefounding(host: DiscardRefoundingHost): Promise<boolean> {
  const stored = await host.store.load();
  if (!stored) return false;
  const reason = await host.refusal(stored);
  if (!reason) return false;
  await host.store.remove();
  (host.log ?? logger)("discarded refused Refounding rotation=%s reason=%s", stored.rotationId, reason);
  return true;
}
