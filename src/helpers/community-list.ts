// CORD-02 §8 Community List (kind 13302): merge entries and tombstones across
// devices. Only an explicit, newer re-join can restore a removed membership.

import {
  getHiddenContent,
  getOrComputeCachedValue,
  type HiddenContentSigner,
  isHiddenContentUnlocked,
  type KnownEvent,
  type NostrEvent,
  notifyEventUpdate,
  setHiddenContentCache,
  unlockHiddenContent,
} from "applesauce-core/helpers";
import type { EncryptedContentCache } from "applesauce-core/helpers/encrypted-content-cache";
import { decryptListContent } from "./list-decryption.ts";

import type {
  ChannelKey,
  CommunityListCommunity,
  CommunityTombstone,
  HeldKeyEntry,
  HeldRootEntry,
  JoinMaterial,
} from "../types.ts";
import { canonicalWire, mergeOpaque } from "./community-list-canonical.ts";
import { decodeLegacyCommunityList, snapshotRevision } from "./community-list-wire.ts";
import { controlKeyFor } from "./crypto.ts";
import {
  applyChannelEpochFloors,
  channelEpochFloors,
  inviteRetirementEpoch,
  lastSeverEpoch,
} from "./local-material.ts";

/** Concord community list kind (CORD-02 §8). */
export const COMMUNITY_LIST_KIND = 13302;

/** The newest `added_at` for a community across (possibly un-merged) communities, or undefined if absent. */
function newestAdd(communities: CommunityListCommunity[], communityId: string): number | undefined {
  let added: number | undefined;
  for (const e of communities ?? []) {
    if (e?.community_id !== communityId) continue;
    const at = typeof e.added_at === "number" ? e.added_at : 0;
    added = added === undefined ? at : Math.max(added, at);
  }
  return added;
}

/** The newest removal; a tombstone lacking a valid `removed_at` is treated as terminal (+∞). */
function newestRemoval(tombstones: CommunityTombstone[], communityId: string): number | undefined {
  let removed: number | undefined;
  for (const t of tombstones ?? []) {
    if (t?.community_id !== communityId) continue;
    const at = typeof t.removed_at === "number" ? t.removed_at : Infinity;
    removed = removed === undefined ? at : Math.max(removed, at);
  }
  return removed;
}

/**
 * Whether a membership is live: it has a community, and either no tombstone or
 * its newest add postdates the newest removal (CORD-02 §8). A re-join
 * resurrects; a pure leave stays dead.
 */
export function isCommunityLive(
  communities: CommunityListCommunity[],
  tombstones: CommunityTombstone[],
  communityId: string,
): boolean {
  const added = newestAdd(communities, communityId);
  if (added === undefined) return false;
  const removed = newestRemoval(tombstones, communityId);
  return removed === undefined || added > removed;
}

/** The live memberships, derived (deduped by community_id, newest-add snapshot). */
export function liveCommunities(
  communities: CommunityListCommunity[],
  tombstones: CommunityTombstone[],
): CommunityListCommunity[] {
  const live = new Map<string, CommunityListCommunity>();
  for (const e of communities ?? []) {
    if (!e?.community_id || !isCommunityLive(communities, tombstones, e.community_id)) continue;
    const prev = live.get(e.community_id);
    if (!prev || (e.added_at ?? 0) >= (prev.added_at ?? 0)) live.set(e.community_id, e);
  }
  return [...live.values()];
}

/**
 * "The List caps at 50 memberships... the cap is a protocol constant, not
 * client taste" (CORD-02 §8). Counts LIVE memberships only, exactly as
 * {@link liveCommunities} derives them — a tombstoned entry does not consume
 * this budget, because the spec's own word is "memberships", not "entries".
 * This is a transcribed spec literal, not a derived constant (unlike
 * {@link LIST_MAX_BYTES}'s survivors below), so the derived-constants-carry-
 * a-rationale convention elsewhere in this file does not apply here (D-21).
 * Legacy format count bound; the shared plaintext ceiling also applies to writes.
 */
export const COMMUNITY_LIST_MAX_MEMBERSHIPS = 50;

/** Legacy list plaintext ceiling, enforced on writes (CORD-02 Appendix B). */
export const LIST_MAX_BYTES = 65_535;

/** JSON with recursively-sorted keys — a total order for equal-epoch tiebreaks. */
export function canonicalJson(value: unknown): string {
  return canonicalWire(value);
}

/** Local recovery, account policy and invite-only fields never vote in snapshot ordering. */
const LOCAL_SNAPSHOT_FIELDS = [
  "held_roots",
  "private_history",
  "last_sever_epoch",
  "prev_root",
  "refounder",
  "icon",
  "expires_at",
  "creator_npub",
  "label",
];
/** The 32-byte fields of a snapshot that CORD-02 §8 names, compared as lowercase hex. */
const NAMED_KEY_FIELDS = ["community_id", "owner", "owner_salt", "community_root", "control_pk", "control_root"];

/**
 * A snapshot's canonical bytes for the CORD-02 §8 tie-break: sorted-key JSON over the snapshot as decoded, with its
 * `community_id` present, every named 32-byte value as 64 lowercase hex, Channels (held and known-but-unheld) in raw id
 * order, a zero revision omitted, and unknown fields as carried. Local recovery caches never vote.
 */
export function canonicalSnapshotBytes(material: JoinMaterial): string {
  const out: Record<string, unknown> = { ...material };
  for (const field of LOCAL_SNAPSHOT_FIELDS) delete out[field];
  for (const field of NAMED_KEY_FIELDS) {
    if (typeof out[field] === "string") out[field] = (out[field] as string).toLowerCase();
  }
  if (snapshotRevision(material) === 0) delete out.rev;
  else out.rev = snapshotRevision(material);
  const held = Array.isArray(material.channels) ? material.channels : [];
  const heldIds = new Set(held.map((channel) => String(channel?.id).toLowerCase()));
  const unheld = (material.unheld_channels ?? []).filter((channel) => !heldIds.has(String(channel?.id).toLowerCase()));
  delete out.unheld_channels;
  out.channels = [
    ...held.map((channel) => {
      const { held: _held, priors: _priors, ...rest } = (channel ?? {}) as ChannelKey & { priors?: unknown };
      return { ...rest, id: String(rest.id).toLowerCase(), key: String(rest.key).toLowerCase() };
    }),
    ...unheld.map((channel) => {
      const { key: _key, held: _held, priors: _priors, ...rest } = channel;
      return { ...rest, id: String(rest.id).toLowerCase() };
    }),
  ].sort((a, b) => (a.id < b.id ? -1 : a.id > b.id ? 1 : 0));
  return canonicalWire(out);
}

function compareSnapshot(a: JoinMaterial, b: JoinMaterial): number {
  const x = new TextEncoder().encode(canonicalSnapshotBytes(a));
  const y = new TextEncoder().encode(canonicalSnapshotBytes(b));
  for (let i = 0; i < Math.min(x.length, y.length); i++) {
    if (x[i] !== y[i]) return x[i] - y[i];
  }
  return x.length - y.length;
}

/** Within one epoch: the higher revision wins, then the lowest canonical bytes (CORD-02 §8). */
function sameEpochWinner(a: JoinMaterial, b: JoinMaterial): JoinMaterial {
  const ra = snapshotRevision(a), rb = snapshotRevision(b);
  if (ra !== rb) return ra > rb ? a : b;
  return compareSnapshot(a, b) <= 0 ? a : b;
}

/** Higher root_epoch wins; within one epoch the higher revision, then the lowest canonical bytes. */
function freshest(a: JoinMaterial, b: JoinMaterial): JoinMaterial {
  if (a.root_epoch !== b.root_epoch) return a.root_epoch > b.root_epoch ? a : b;
  const selected = sameEpochWinner(a, b);
  return preserveHeldControl(selected, selected === a ? b : a);
}
/** Lower root_epoch wins (the backfill anchor); within one epoch the same order as {@link freshest}. */
function earliest(a: JoinMaterial, b: JoinMaterial): JoinMaterial {
  if (a.root_epoch !== b.root_epoch) return a.root_epoch < b.root_epoch ? a : b;
  const selected = sameEpochWinner(a, b);
  return preserveHeldControl(selected, selected === a ? b : a);
}

/** Snapshot content compared for a revision: its canonical bytes with the revision itself left out. */
function snapshotContent(material: JoinMaterial): string {
  const { rev: _rev, ...rest } = material;
  return canonicalSnapshotBytes(rest);
}

/**
 * Stamp the revision a writer owes when it replaces `read` with `next` (CORD-02 §8). At the same epoch, `next` carries
 * forward what `read` holds that it lacks — the `control_root` for the same `control_pk`, Channels known but unheld,
 * and unknown fields — and takes `rev` one past `read`'s when its content changed, or keeps `read`'s when it did not.
 * At a newer epoch it takes `rev` one past the copy it replaced. An older `next` is returned unchanged.
 */
export function reviseSnapshot(read: JoinMaterial | undefined, next: JoinMaterial): JoinMaterial {
  // An older candidate is not a policy installation; preserve the caller's unchanged-snapshot contract.
  if (!read || read.community_id !== next.community_id || next.root_epoch < read.root_epoch) return next;
  if (
    read && read.community_id === next.community_id && read.owner === next.owner && read.owner_salt === next.owner_salt
  ) {
    const sever = Math.max(inviteRetirementEpoch(read), inviteRetirementEpoch(next));
    if (sever > lastSeverEpoch(next)) next = { ...next, last_sever_epoch: sever };
  }
  const readRev = snapshotRevision(read);
  const { rev: _rev, ...base } = next;
  if (next.root_epoch > read.root_epoch) return { ...base, rev: readRev + 1 };
  const carried: Record<string, unknown> = {};
  for (const [field, value] of Object.entries(read)) {
    if (field === "rev" || LOCAL_SNAPSHOT_FIELDS.includes(field) || Object.hasOwn(base, field)) continue;
    if (field === "control_root" && read.control_pk !== next.control_pk) continue;
    carried[field] = value;
  }
  const merged = { ...carried, ...base } as JoinMaterial;
  if (snapshotContent(merged) === snapshotContent(read)) {
    return readRev === 0 ? merged : { ...merged, rev: readRev };
  }
  return { ...merged, rev: readRev + 1 };
}

/** CORD-02 §5/§8: retain a held staff root only for the exact same split coordinate. */
function preserveHeldControl(selected: JoinMaterial, held: JoinMaterial): JoinMaterial {
  if (
    !Object.hasOwn(selected, "control_pk") || !Object.hasOwn(held, "control_pk") ||
    selected.community_id !== held.community_id || selected.owner !== held.owner ||
    selected.owner_salt !== held.owner_salt || selected.community_root !== held.community_root ||
    selected.root_epoch !== held.root_epoch || selected.control_pk !== held.control_pk
  ) return selected;
  for (const candidate of [selected, held]) {
    if (!Object.hasOwn(candidate, "control_root")) continue;
    try {
      if (controlKeyFor(candidate).signing) {
        return selected.control_root === candidate.control_root
          ? selected
          : { ...selected, control_root: candidate.control_root };
      }
    } catch {
      // A malformed capability cannot interrupt other memberships or contribute a secret.
    }
  }
  return selected;
}

function mergeCommunity(
  x: CommunityListCommunity,
  y: CommunityListCommunity,
  preserveCurrent = false,
): CommunityListCommunity {
  let current = freshest(x.current, y.current);
  let conflictingHeldPair = false;
  const sameIdentity = x.current.community_id === y.current.community_id && x.current.owner === y.current.owner &&
    x.current.owner_salt === y.current.owner_salt;
  // CORD-06 §3 / CORD-02 §8: a durable owning-device coordinate is an
  // established selection, never a new candidate chosen by document bytes.
  if (
    preserveCurrent && sameIdentity && x.current.root_epoch === y.current.root_epoch &&
    (x.current.community_root === y.current.community_root ||
      (x.current.prev_root !== undefined && x.current.prev_root === y.current.prev_root))
  ) {
    current = x.current.community_root === y.current.community_root && x.current.control_pk === y.current.control_pk
      ? preserveHeldControl(current, x.current)
      : x.current;
    const conflict = [x.current, y.current].some((source) =>
      (source.community_root === x.current.community_root && source.control_pk !== x.current.control_pk) ||
      source.held_roots?.some((entry) =>
        entry.epoch === x.current.root_epoch && entry.key === x.current.community_root &&
        entry.control_pk !== x.current.control_pk
      )
    );
    if (conflict) {
      conflictingHeldPair = true;
      const { control_root: _root, ...read } = current;
      current = { ...read, ...(x.current.control_root !== undefined ? { control_root: x.current.control_root } : {}) };
    }
  }
  const seed = earliest(x.seed, y.seed);
  const retainHistory = (selected: JoinMaterial, anchor = false): JoinMaterial => {
    const records = new Map<string, HeldRootEntry>();
    const acceptedCutoffs = new Map<string, number>();
    const cutoffSource = (entry: HeldRootEntry) =>
      canonicalJson([
        entry.epoch,
        entry.key,
        entry.control_pk,
        entry.control_root,
        entry.prev_root,
        entry.candidate_id,
        entry.vac,
        entry.refounder,
      ]);
    if (preserveCurrent) {
      for (const entry of (anchor ? x.seed : x.current).held_roots ?? []) {
        if (entry == null || entry.retired_at === undefined || !Number.isSafeInteger(entry.retired_at)) continue;
        const id = cutoffSource(entry);
        if (!acceptedCutoffs.has(id)) acceptedCutoffs.set(id, entry.retired_at);
      }
    }
    for (const source of [x.current, x.seed, y.current, y.seed]) {
      if (
        source.community_id !== selected.community_id || source.owner !== selected.owner ||
        source.owner_salt !== selected.owner_salt
      ) continue;
      const entries = [...(source.held_roots ?? [])];
      if (
        !anchor && source.prev_root !== undefined && (source.root_epoch !== selected.root_epoch ||
          source.community_root !== selected.community_root || source.control_pk !== selected.control_pk)
      ) {
        entries.push({
          epoch: source.root_epoch,
          key: source.community_root,
          prev_root: source.prev_root,
          ...(source.refounder !== undefined ? { refounder: source.refounder } : {}),
          ...(source.control_pk !== undefined ? { control_pk: source.control_pk } : {}),
          ...(source.control_root !== undefined ? { control_root: source.control_root } : {}),
        });
      }
      for (const entry of entries) {
        if (anchor && entry.epoch >= selected.root_epoch) continue;
        try {
          const { control_pk: _pk, control_root: _root, ...base } = selected;
          controlKeyFor({
            ...base,
            community_root: entry.key,
            root_epoch: entry.epoch,
            ...(entry.control_pk !== undefined ? { control_pk: entry.control_pk } : {}),
            ...(entry.control_root !== undefined ? { control_root: entry.control_root } : {}),
          });
          // CORD-06 §3: keep provisional evidence distinct from established
          // history; its identifier/provenance must never become a held anchor.
          const id = cutoffSource(entry);
          const old = records.get(id);
          const best = !old || canonicalJson(entry) < canonicalJson(old) ? entry : old;
          // A cutoff belongs to the exact historical source, not just the read
          // root. Prefer an established local cutoff to a stale copy; otherwise
          // use a known value from the selected record rather than taking a min.
          const { retired_at: _retiredAt, ...rest } = best;
          const cutoff = acceptedCutoffs.get(id) ??
            [best, best === old ? entry : old].find((record) => Number.isSafeInteger(record?.retired_at))?.retired_at;
          records.set(id, {
            ...rest,
            ...(old?.sever === true || entry.sever === true ? { sever: true } : {}),
            ...(cutoff !== undefined ? { retired_at: cutoff } : {}),
          });
        } catch { /* Malformed saved capability cannot abort this total merge. */ }
      }
    }
    if (!records.size && !Object.hasOwn(selected, "held_roots")) return selected;
    const history = [...records.values()].sort((a, b) =>
      b.epoch - a.epoch || canonicalJson(a).localeCompare(canonicalJson(b))
    );
    // A seed without history remains the original backfill anchor.
    return { ...selected, held_roots: history };
  };
  const cuts = mergeChannelCuts(x.channel_cuts, y.channel_cuts);
  let mergedCurrent = retainHistory(conflictingHeldPair ? current : preserveHeldControl(current, seed));
  if (sameIdentity) {
    const sever = Math.max(inviteRetirementEpoch(x.current), inviteRetirementEpoch(y.current));
    if (sever || x.current.last_sever_epoch !== undefined || y.current.last_sever_epoch !== undefined) {
      mergedCurrent = { ...mergedCurrent, last_sever_epoch: sever };
    }
  }
  if (x.current.root_epoch === y.current.root_epoch && x.current.community_id === y.current.community_id) {
    mergedCurrent = {
      ...mergedCurrent,
      channels: unionChannelKeys(x.current.channels, y.current.channels, preserveCurrent),
    };
  }
  // Local historical private capabilities survive a remote snapshot refresh, but a previous membership's
  // capabilities never cross a rejoin. The owning copy is authoritative, including an explicit absence.
  const heldPrivateHistory = x.added_at !== y.added_at
    ? (x.added_at > y.added_at ? x.current : y.current).private_history
    : preserveCurrent && sameIdentity
    ? x.current.private_history
    : current.private_history;
  const { private_history: _privateHistory, ...read } = mergedCurrent;
  const retained = Array.isArray(heldPrivateHistory) && heldPrivateHistory.length && sameIdentity
    ? heldPrivateHistory
    : undefined;
  const floors = channelEpochFloors(cuts, retained);
  mergedCurrent = applyChannelEpochFloors(retained ? { ...read, private_history: retained } : read, floors);
  const { private_history: _seedHistory, ...seedWithoutPrivateHistory } = seed;
  const merged: CommunityListCommunity = {
    ...mergeOpaque(x, y),
    community_id: x.community_id,
    current: mergedCurrent,
    seed: applyChannelEpochFloors(retainHistory(preserveHeldControl(seedWithoutPrivateHistory, current), true), floors),
    added_at: Math.max(x.added_at, y.added_at),
  };
  if (cuts) merged.channel_cuts = cuts;
  else delete merged.channel_cuts;
  // Armada's exclusion marker: the higher epoch wins, and it lapses once `current` reaches it.
  const excluded = [x.excluded_at_epoch, y.excluded_at_epoch].filter((e): e is number => Number.isSafeInteger(e));
  const excludedAt = excluded.length ? Math.max(...excluded) : undefined;
  if (excludedAt !== undefined && excludedAt > mergedCurrent.root_epoch) merged.excluded_at_epoch = excludedAt;
  else delete merged.excluded_at_epoch;
  return merged;
}

/** A per-channel removal floor written by Armada (`channel_cuts`): channel keys below the epoch are dropped. */
interface ChannelCut {
  id: string;
  epoch: number;
}

/** Merge per-channel cut floors, the higher epoch winning, so a removal never rolls back. */
function mergeChannelCuts(a: unknown, b: unknown): ChannelCut[] | undefined {
  const byId = new Map<string, number>();
  for (const cut of [...(Array.isArray(a) ? a : []), ...(Array.isArray(b) ? b : [])]) {
    if (!cut || typeof cut.id !== "string" || !Number.isSafeInteger(cut.epoch)) continue;
    const id = cut.id.toLowerCase();
    const prev = byId.get(id);
    if (prev === undefined || cut.epoch > prev) byId.set(id, cut.epoch);
  }
  if (!byId.size) return undefined;
  return [...byId].map(([id, epoch]) => ({ id, epoch })).sort((p, q) => (p.id < q.id ? -1 : p.id > q.id ? 1 : 0));
}

/**
 * Union two copies' Private Channel keys by id so a partial copy never displaces a held key: the higher channel epoch
 * wins, ties go to the lower canonical bytes without local history, and the losing key is kept as a prior so its
 * history stays readable.
 */
function unionChannelKeys(
  a: ChannelKey[] | undefined,
  b: ChannelKey[] | undefined,
  preserveCurrent: boolean,
): ChannelKey[] {
  const byId = new Map<string, ChannelKey>();
  const localById = new Map(
    (Array.isArray(a) ? a : []).filter((channel) => typeof channel?.id === "string").map(
      (channel) => [channel.id.toLowerCase(), channel],
    ),
  );
  for (const raw of [...(Array.isArray(a) ? a : []), ...(Array.isArray(b) ? b : [])]) {
    if (!raw || typeof raw.id !== "string") continue;
    const channel = { ...raw, id: raw.id.toLowerCase() };
    const prev = byId.get(channel.id);
    if (!prev) {
      byId.set(channel.id, channel);
      continue;
    }
    const { held: _channelHeld, ...channelTip } = channel;
    const { held: _prevHeld, ...prevTip } = prev;
    const candidateBytes = canonicalJson(channelTip);
    const previousBytes = canonicalJson(prevTip);
    const channelWins = channel.epoch !== prev.epoch
      ? channel.epoch > prev.epoch
      : candidateBytes === previousBytes
      ? canonicalJson(channel) < canonicalJson(prev)
      : candidateBytes < previousBytes;
    const [winner, loser] = channelWins ? [channel, prev] : [prev, channel];
    const sameTip = winner.key === loser.key && winner.epoch === loser.epoch;
    if (sameTip && !winner.held?.length && !loser.held?.length) {
      byId.set(channel.id, winner);
      continue;
    }
    const local = preserveCurrent ? localById.get(channel.id) : undefined;
    const accepted = local?.key === winner.key && local.epoch === winner.epoch ? local.held ?? [] : [];
    const held = new Map<string, HeldKeyEntry>();
    for (
      const prior of [
        ...accepted,
        ...(winner.held ?? []),
        { epoch: loser.epoch, key: loser.key },
        ...(loser.held ?? []),
      ]
    ) {
      if (!prior || typeof prior.key !== "string" || (prior.epoch === winner.epoch && prior.key === winner.key)) {
        continue;
      }
      const id = `${prior.epoch}:${prior.key}`;
      const existing = held.get(id);
      if (!existing || (!Number.isSafeInteger(existing.retired_at) && Number.isSafeInteger(prior.retired_at))) {
        held.set(id, prior);
      }
    }
    byId.set(channel.id, {
      ...winner,
      held: [...held.values()].sort((p, q) => q.epoch - p.epoch || (p.key < q.key ? -1 : p.key > q.key ? 1 : 0)),
    });
  }
  return [...byId.values()].sort((p, q) => (p.id < q.id ? -1 : p.id > q.id ? 1 : 0));
}

/**
 * Deterministically merge two arrays of communities — commutative, idempotent,
 * nothing deleted. The community_id is the merge key: `current` keeps the
 * freshest snapshot, `seed` the earliest, and `added_at` the newest add
 * (CORD-02 §8). With `preserveCurrent`, the first array's established same-epoch
 * coordinate is retained at matching read roots or known predecessor continuity;
 * this directional owning-device mode never chooses protocol candidates.
 */
export function mergeCommunities(
  a: CommunityListCommunity[],
  b: CommunityListCommunity[],
  preserveCurrent: boolean = false,
): CommunityListCommunity[] {
  const communities = new Map<string, CommunityListCommunity>();
  for (const e of [...(a ?? []), ...(b ?? [])]) {
    if (!e || typeof e.community_id !== "string") continue;
    const prev = communities.get(e.community_id);
    communities.set(
      e.community_id,
      prev ? mergeCommunity(prev, e, preserveCurrent) : e.current && e.seed ? mergeCommunity(e, e) : e,
    );
  }
  return [...communities.values()].sort((x, y) => x.community_id.localeCompare(y.community_id));
}

/**
 * Deterministically union two arrays of tombstones by community_id, keeping the
 * newest removal (commutative, idempotent). A tombstone always stays in the
 * document — liveness is derived from the newest add vs newest removal
 * (CORD-02 §8).
 */
export function mergeCommunityTombstones(a: CommunityTombstone[], b: CommunityTombstone[]): CommunityTombstone[] {
  const tombstones = new Map<string, CommunityTombstone>();
  for (const t of [...(a ?? []), ...(b ?? [])]) {
    if (!t || typeof t.community_id !== "string") continue;
    const prev = tombstones.get(t.community_id);
    tombstones.set(
      t.community_id,
      prev
        ? {
          ...mergeOpaque(prev, t),
          community_id: t.community_id,
          removed_at: Math.max(prev.removed_at, t.removed_at),
        }
        : t,
    );
  }
  return [...tombstones.values()].sort((x, y) => x.community_id.localeCompare(y.community_id));
}

/**
 * The atomic membership mutations (join/leave/refresh) live as composable
 * `CommunityListOperation`s in ../operations/community-list.ts; they are built on
 * the `mergeCommunities`/`mergeCommunityTombstones` primitives above.
 */

/**
 * The serialized byte size of the wire document (`{entries, tombstones}`) —
 * the SINGLE measurement `client.ts`'s `saveCommunityList` diagnostic
 * consumes, so the publish path and any future reader of this figure can
 * never drift apart on how the document is measured (WR-04's original
 * dedup rationale; D-08's retained size trace is why this survives).
 */
export function communityListByteSize(communities: CommunityListCommunity[], tombstones: CommunityTombstone[]): number {
  // The wire document keys the array as `entries` (armada-compatible).
  return new TextEncoder().encode(JSON.stringify({ entries: communities, tombstones })).length;
}

/** The serialized byte size of a single {@link CommunityListCommunity} entry —
 *  its material appears TWICE (`seed` AND `current`), roughly doubling its
 *  footprint versus a naive single-copy estimate. Used by `saveCommunityList`'s
 *  diagnostic to name the largest entry in the size trace (D-08). */
export function communityListEntryByteSize(entry: CommunityListCommunity): number {
  return new TextEncoder().encode(JSON.stringify(entry)).length;
}

/** A validated Concord Community List event (kind 13302). */
export type CommunityListEvent = KnownEvent<typeof COMMUNITY_LIST_KIND>;

/** Validates that an event is a Concord community list (kind 13302). */
export function isValidCommunityList(event: NostrEvent): event is CommunityListEvent {
  return event.kind === COMMUNITY_LIST_KIND;
}

/** Symbol for caching the parsed (decrypted) community list on an event. */
export const CommunityListSymbol: unique symbol = Symbol.for("concord-community-list");

/**
 * Open wire document preserving unknown fields (CORD-02 §6).
 * Missing `entries` and `tombstones` default to empty arrays.
 */
export interface ParsedCommunityList {
  /** The member's joined communities. Defaulted to `[]` when the JSON omits it. */
  entries: CommunityListCommunity[];
  /** Leave tombstones. NOT terminal, unlike an invite revocation — a later
   *  re-join supersedes one (CORD-02 §8). */
  tombstones: CommunityTombstone[];
  /** Every other top-level key the wire document carried, preserved verbatim to
   *  satisfy CORD-02 §6's round-trip MUST. */
  [k: string]: unknown;
}

/**
 * Parse the self-encrypted community list JSON into the open wire document
 * (empty arrays on absent/blank). The returned value is the parsed document
 * spread as-is, with only `entries` and `tombstones` defaulted to `[]` when
 * absent — every other top-level key present in the JSON survives unmodified
 * (D-01/D-12).
 */
export function parseCommunityList(json: string | undefined): ParsedCommunityList {
  if (!json) return { entries: [], tombstones: [] };
  const doc = JSON.parse(json) as ParsedCommunityList;
  return { ...doc, entries: doc.entries ?? [], tombstones: doc.tombstones ?? [] };
}

/** Whether the self-encrypted community list plaintext is unlocked on the event. */
export function isCommunityListUnlocked(event: NostrEvent): boolean {
  return isHiddenContentUnlocked(event);
}

/** Returns the parsed community list if the event has been unlocked, otherwise undefined. */
export function getCommunityList(event: NostrEvent): ParsedCommunityList | undefined {
  const json = getHiddenContent(event);
  if (json === undefined) return undefined;
  return getOrComputeCachedValue(event, CommunityListSymbol, () => decodeLegacyCommunityList(json));
}

/** The live community memberships derived from the unlocked list, or undefined if locked. */
export function getLiveCommunities(event: NostrEvent): CommunityListCommunity[] | undefined {
  const parsed = getCommunityList(event);
  return parsed && liveCommunities(parsed.entries, parsed.tombstones);
}

/** Unlocks and parses the self-encrypted community list using the owning user's signer.
 * An optional plaintext cache reuses authenticated event ids across sessions; cache failures fall back to the signer. */
export async function unlockCommunityList(
  event: NostrEvent,
  signer: HiddenContentSigner,
  cache?: EncryptedContentCache,
): Promise<ParsedCommunityList> {
  if (!isCommunityListUnlocked(event)) {
    const plaintext = await decryptListContent(
      event,
      cache,
      () => unlockHiddenContent(event, signer),
      parseCommunityList,
    );
    setHiddenContentCache(event, plaintext);
    notifyEventUpdate(event);
  }
  return getCommunityList(event) ?? { entries: [], tombstones: [] };
}
