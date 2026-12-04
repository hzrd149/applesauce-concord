// CORD-02 §8: explicit wire boundary for addressable Community List fragments.
import { base64urlnopad } from "@scure/base";
import { bytesToHex, hexToBytes } from "@noble/hashes/utils.js";
import type { CommunityListCommunity, JoinMaterial } from "../types.ts";
import { isCommunityLive, parseCommunityList, type ParsedCommunityList } from "./community-list.ts";
import {
  applyChannelEpochFloors,
  channelEpochFloors,
  publicMembershipEntry,
  stripLocalPrivateHistory,
} from "./local-material.ts";

/** Addressable Community List fragment kind (CORD-02 §8, Appendix B). */
export const COMMUNITY_LIST_FRAGMENT_KIND = 33302;
/** Retired Community List kind, accepted for migration reads only. */
export const LEGACY_COMMUNITY_LIST_KIND = 13302;

/** Membership snapshot on the wire; named keys use unpadded base64url. */
export interface CommunityListWireSnapshot {
  /** Present only for standalone snapshots. */
  community_id?: string;
  /** Owner public key. */
  owner: string;
  /** Owner identity salt. */
  owner_salt: string;
  /** Member read root. */
  community_root: string;
  /** Control stream address. */
  control_pk?: string;
  /** Held staff signing root. */
  control_root?: string;
  /** Root epoch. */
  root_epoch: number;
  /** Private channel key snapshots, including opaque extensions. */
  channels: Record<string, unknown>[];
  /** Relay URLs. */
  relays: string[];
  /** Display name. */
  name: string;
  /** Unknown fields retain their original JSON values. */
  [key: string]: unknown;
}
/** A decrypted wire fragment, before conversion to runtime hex keys. */
export interface CommunityListWireFragment {
  /** Total fragment count. */
  frags: number;
  /** Live memberships. */
  entries: {
    community_id: string;
    current: CommunityListWireSnapshot;
    seed?: CommunityListWireSnapshot;
    added_at: number;
    [key: string]: unknown;
  }[];
  /** Permanent leave records. */
  tombstones: { community_id: string; removed_at: number; [key: string]: unknown }[];
  /** Opaque list extensions. */
  [key: string]: unknown;
}
/** Runtime fragment with hex keys and materialized seed and identity. */
export interface CommunityListFragment extends ParsedCommunityList {
  /** Total fragment count; positive safe integer. */
  frags: number;
}

import { canonicalWire } from "./community-list-canonical.ts";

/** A snapshot's revision (CORD-02 §8): a positive safe integer, else 0 (absent, malformed or past 2^53 − 1). */
export function snapshotRevision(material: { rev?: unknown }): number {
  const rev = material.rev;
  return typeof rev === "number" && Number.isSafeInteger(rev) && rev > 0 ? rev : 0;
}

/** Order two 32-byte ids, given as hex, by their raw bytes. */
function compareIdBytes(a: string, b: string): number {
  const x = a.toLowerCase(), y = b.toLowerCase();
  return x < y ? -1 : x > y ? 1 : 0;
}

function key(value: unknown, encode: boolean): string {
  if (typeof value !== "string") throw new Error("Expected a 32-byte Community List key");
  if (encode) {
    if (!/^[\da-fA-F]{64}$/.test(value)) throw new Error("Expected a hex Community List key");
    return base64urlnopad.encode(hexToBytes(value));
  }
  // CORD-02 §8: earlier writers used 64 lowercase hex characters, which a reader still accepts.
  if (/^[\da-f]{64}$/.test(value)) return value;
  if (!/^[\w-]{43}$/.test(value)) throw new Error("Expected an unpadded base64url Community List key");
  const bytes = base64urlnopad.decode(value);
  if (bytes.length !== 32 || base64urlnopad.encode(bytes) !== value) throw new Error("Noncanonical Community List key");
  return bytesToHex(bytes);
}

/** A key inside a history extension: 64 hex characters (Armada's spelling), or base64url read back to hex. */
function historyKey(value: unknown): string | undefined {
  if (typeof value !== "string") return undefined;
  if (/^[\da-fA-F]{64}$/.test(value)) return value.toLowerCase();
  try {
    return key(value, false);
  } catch {
    return undefined;
  }
}

/**
 * Read historical extensions produced by older clients. Local recovery can use them, but CORD-02 §8
 * keeps intermediate keys off new wire snapshots. Records are sorted newest epoch first.
 */
function historyEntries(value: unknown): Record<string, unknown>[] {
  if (!Array.isArray(value)) return [];
  const out: Record<string, unknown>[] = [];
  for (const raw of value) {
    if (!raw || typeof raw !== "object") continue;
    const entry = { ...(raw as Record<string, unknown>) };
    const k = historyKey(entry.key);
    if (k === undefined || !Number.isSafeInteger(entry.epoch) || (entry.epoch as number) < 0) continue;
    entry.key = k;
    for (const field of ["control_pk", "control_root", "prev_root"]) {
      if (entry[field] === undefined) continue;
      const v = historyKey(entry[field]);
      if (v === undefined) delete entry[field];
      else entry[field] = v;
    }
    out.push(entry);
  }
  return out.sort((a, b) => (b.epoch as number) - (a.epoch as number) || String(a.key).localeCompare(String(b.key)));
}

function snapshot(value: Record<string, unknown>, encode: boolean, embedded: boolean): Record<string, unknown> {
  const out = { ...value };
  for (const field of ["owner", "owner_salt", "community_root"]) key(out[field], encode);
  // Armada omits empty `relays` and `channels` arrays; a missing one reads as empty.
  if (out.relays === undefined) out.relays = [];
  if (out.channels === undefined) out.channels = [];
  if (
    !Number.isSafeInteger(out.root_epoch) || (out.root_epoch as number) < 0 ||
    typeof out.name !== "string" || !Array.isArray(out.relays) || out.relays.some((r) => typeof r !== "string")
  ) {
    throw new Error("Invalid Community List snapshot");
  }
  // CORD-02 §8: invite-only fields and transition-local state never enter membership snapshots.
  for (const field of ["prev_root", "icon", "expires_at", "creator_npub", "label"]) delete out[field];
  delete out.private_history;
  if (!Number.isSafeInteger(out.last_sever_epoch) || (out.last_sever_epoch as number) < 0) delete out.last_sever_epoch;
  // CORD-02 §8: two anchors, never the intermediate root/key or lineage cache.
  const heldRoots = encode ? [] : historyEntries(out.held_roots);
  if (heldRoots.length) out.held_roots = heldRoots;
  else delete out.held_roots;
  if (encode || typeof out.refounder !== "string") delete out.refounder;
  for (const field of ["owner", "owner_salt", "community_root", "control_pk", "control_root"]) {
    if (out[field] !== undefined) out[field] = key(out[field], encode);
  }
  if (embedded) delete out.community_id;
  else out.community_id = key(out.community_id, encode);
  if (!Array.isArray(out.channels)) throw new Error("Invalid Community List channels");
  // CORD-02 §8: a revision of 0 (or one past 2^53 − 1, which reads as 0) is never written.
  if (snapshotRevision(out) === 0) delete out.rev;
  if (encode) {
    // A Private Channel known but not held rides beside the held ones, keyless; a held key supersedes it.
    const held = new Set(
      (out.channels as Record<string, unknown>[]).map((channel) => String(channel.id).toLowerCase()),
    );
    const unheld = ((out.unheld_channels ?? []) as Record<string, unknown>[])
      .filter((channel) => typeof channel?.id === "string" && !held.has(channel.id.toLowerCase()))
      .map((channel) => {
        const { key: _key, ...rest } = channel;
        return rest;
      });
    delete out.unheld_channels;
    // Written in raw id byte order, never by the base64url spelling, so two devices write one byte string.
    out.channels = [...(out.channels as Record<string, unknown>[]), ...unheld]
      .map((channel) => ({ channel, id: key(channel.id, true) }))
      .sort((a, b) => compareIdBytes(String(a.channel.id), String(b.channel.id)))
      .map(({ channel, id }) => {
        const result: Record<string, unknown> = { ...channel, id };
        if (channel.key !== undefined) result.key = key(channel.key, true);
        // Intermediate Channel signing secrets are local, even on a seed or keyless wire entry.
        delete result.held;
        delete result.priors;
        return result;
      });
    return out;
  }
  const channels: Record<string, unknown>[] = [];
  const unheld: Record<string, unknown>[] = [];
  for (const channel of out.channels as Record<string, unknown>[]) {
    if (!channel || typeof channel !== "object") throw new Error("Invalid Community List channel");
    const id = key(channel.id, false);
    // CORD-02 §8: a reader MUST accept a Private Channel known but not held (no `key`).
    if (channel.key === undefined) {
      const { held: _held, priors: _priors, ...metadata } = channel;
      unheld.push({ ...metadata, id });
      continue;
    }
    const result: Record<string, unknown> = { ...channel, id, key: key(channel.key, false) };
    const held = historyEntries(channel.priors ?? channel.held);
    delete result.priors;
    if (held.length) result.held = held;
    else delete result.held;
    channels.push(result);
  }
  out.channels = channels;
  if (unheld.length) out.unheld_channels = unheld;
  else delete out.unheld_channels;
  return out;
}

/** Encode a standalone membership snapshot, retaining its identity (CORD-02 §8). */
export function encodeCommunityListSnapshot(material: JoinMaterial): CommunityListWireSnapshot {
  const safe = applyChannelEpochFloors(material, channelEpochFloors(undefined, material.private_history));
  return snapshot(safe as unknown as Record<string, unknown>, true, false) as unknown as CommunityListWireSnapshot;
}

/** Serialize a fragment canonically, pruning covered entries without mutating local recovery material. */
export function encodeCommunityListFragment(fragment: CommunityListFragment): string {
  if (!Number.isSafeInteger(fragment.frags) || fragment.frags < 1) throw new Error("Invalid fragment count");
  const entries = fragment.entries.filter((entry) => isCommunityLive([entry], fragment.tombstones, entry.community_id))
    .map((raw) => {
      const entry = publicMembershipEntry(raw);
      if (!Number.isSafeInteger(entry.added_at) || entry.added_at < 0) throw new Error("Invalid membership timestamp");
      if (entry.current.community_id !== entry.community_id || entry.seed.community_id !== entry.community_id) {
        throw new Error("Community List snapshot identity mismatch");
      }
      const current = snapshot(entry.current as unknown as Record<string, unknown>, true, true);
      // CORD-02 §8: within one epoch the higher revision wins for `seed` too, so a seed revised past at its own
      // epoch converges onto `current` instead of riding beside it.
      const seedSource = entry.seed.root_epoch === entry.current.root_epoch &&
          snapshotRevision(entry.seed) < snapshotRevision(entry.current)
        ? entry.current
        : entry.seed;
      const seed = snapshot(seedSource as unknown as Record<string, unknown>, true, true);
      seed.name = current.name;
      seed.relays = current.relays;
      seed.channels = (seed.channels as Record<string, unknown>[]).map((channel) => {
        const latest = (current.channels as Record<string, unknown>[]).find((c) => c.id === channel.id);
        return latest ? { ...channel, name: latest.name } : channel;
      });
      const { seed: _seed, current: _current, ...extras } = entry;
      return {
        ...extras,
        community_id: key(entry.community_id, true),
        current,
        ...(canonicalWire(seed) === canonicalWire(current) ? {} : { seed }),
      };
    });
  return canonicalWire({
    ...fragment,
    entries,
    tombstones: fragment.tombstones.map((t) => {
      if (!Number.isSafeInteger(t.removed_at) || t.removed_at < 0) throw new Error("Invalid tombstone timestamp");
      return { ...t, community_id: key(t.community_id, true) };
    }),
  });
}

/** Decode a strict §8 fragment; malformed documents throw without altering retained state. */
export function decodeCommunityListFragment(json: string): CommunityListFragment {
  const doc = JSON.parse(json) as CommunityListWireFragment;
  // Armada omits empty `entries` and `tombstones` arrays; a missing one reads as empty.
  if (doc && typeof doc === "object") {
    doc.entries ??= [];
    doc.tombstones ??= [];
  }
  if (
    !Number.isSafeInteger(doc.frags) || doc.frags < 1 || !Array.isArray(doc.entries) || !Array.isArray(doc.tombstones)
  ) {
    throw new Error("Invalid Community List fragment");
  }
  const entries = doc.entries.map((entry): CommunityListCommunity => {
    if (!Number.isSafeInteger(entry.added_at) || entry.added_at < 0) throw new Error("Invalid membership timestamp");
    const id = key(entry.community_id, false);
    const read = (value: CommunityListWireSnapshot): JoinMaterial =>
      ({
        ...snapshot(value, false, true),
        community_id: id,
      }) as unknown as JoinMaterial;
    const current = read(entry.current);
    return publicMembershipEntry({
      ...entry,
      community_id: id,
      current,
      seed: entry.seed ? read(entry.seed) : current,
    });
  });
  return {
    ...doc,
    entries,
    tombstones: doc.tombstones.map((t) => {
      if (!Number.isSafeInteger(t.removed_at) || t.removed_at < 0) throw new Error("Invalid tombstone timestamp");
      return { ...t, community_id: key(t.community_id, false) };
    }),
  };
}

/** Read-only migration decoder for retired kind-13302 plaintext; never interprets legacy hex as base64url. */
export function decodeLegacyCommunityList(json: string | undefined): ParsedCommunityList {
  const doc = parseCommunityList(json);
  return { ...doc, entries: doc.entries.map((entry) => publicMembershipEntry(stripLocalPrivateHistory(entry))) };
}
