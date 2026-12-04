// The single Concord key-state object and the functional operations over it.
//
// All of a community's cryptographic material for an epoch lives in one
// `ConcordKeys` value, derived purely from its `JoinMaterial` plus the folded
// channel set. Wrapping an event and rotating keys (Refounding) are pure
// functions over that value — the signer is always a *separate* argument
// (mirroring stream.ts's `author`), so the crypto never needs the client class.

import { MessageAlreadyExpiredError, rumorExpiration, stampMessageExpiration } from "./expiration.ts";
import { assertEnvelopeCap } from "./caps.ts";
import { parseMs, rumorMs } from "./stream.ts";
import { generateSecretKey, sha256, verifyWrappedEvent } from "./crypto-provider.ts";
import { bytesToHex, hexToBytes, utf8ToBytes } from "@noble/hashes/utils.js";
import { getOrComputeCachedValue } from "applesauce-core/helpers/cache";
import { unixNow } from "applesauce-core/helpers/time";
import type { NostrEvent } from "applesauce-core/helpers/event";
import type { ISigner } from "applesauce-signers";

import {
  baseRekeyGroupKey,
  channelGroupKey,
  channelRekeyGroupKey,
  controlGroupKey,
  controlKeyFor,
  controlSignerGroupKey,
  dissolvedGroupKey,
  editionBinding,
  epochKeyCommitment,
  guestbookGroupKey,
} from "./crypto.ts";
import type { ControlKey, ControlKeyMaterial, GroupKey } from "./crypto.ts";
import { channelKeyFor } from "./community.ts";
import { type EditionPin, type EditionPinResult, resolveEditionPin } from "./editions.ts";
import { readEditionWire } from "./edition-wire.ts";
import { inviteRetirementEpoch, isPrivateHistoryRead, lastSeverEpoch } from "./local-material.ts";
import {
  base64ToBytes,
  buildRekeyRumors,
  bytesToBase64,
  checkContinuity,
  decodeBaseWrappedKey,
  decodeWrappedKey,
  encodeBaseWrappedKey,
  encodeWrappedKey,
  findBlob,
  groupRotations,
  lowerKeyWins,
  parseRekeyResult,
  rekeyLocator,
  ROOT_SCOPE_HEX,
} from "./rekey.ts";
import type { BaseRekeyMaterial, RekeyRotationSet } from "./rekey.ts";
import { giftWrap, rewrapSeal, sealRumor, toRumor, wrapSeal } from "../operations/gift-wrap.ts";
import { buildSnapshotFactories } from "../factories/guestbook.ts";
import { getSealRumor, PLAINTEXT_SEAL_KIND } from "./gift-wrap.ts";
import {
  channelRotationAuthority,
  channelRotationVac,
  communityChannelPermissions,
  isCurrentStaff,
  refoundAuthority,
  vacVerifier,
} from "./permissions.ts";
import { NICKNAME_KIND, timedGuestbookDraft, TIMEOUT_KIND } from "./guestbook-policy.ts";
import { PERM } from "../types.ts";
import type {
  ChannelKey,
  ChannelMetadata,
  CommunityState,
  DecodedEvent,
  HeldKeyEntry,
  HeldRootEntry,
  JoinMaterial,
  PrivateHistoryRead,
  RumorTemplate,
} from "../types.ts";

/** How {@link classifyRotationAuthority} rated a rotator's CORD-04 citation:
 *  eligible to rotate, `parked` pending a cited edition we have not synced yet,
 *  or a terminal refusal. Parking rather than rejecting is what keeps an
 *  unsynced citation from being mistaken for a forged one. */
export type RotationAuthorityOutcome =
  | { kind: "eligible" }
  | { kind: "parked"; citation: Extract<EditionPinResult, { kind: "missing" | "mismatch" }> }
  | { kind: "unauthorized" }
  | { kind: "rejected"; reason: "citation-mismatch" }
  | { kind: "malformed" };

/**
 * Classify a rotation's CORD-04 authority without performing network work.
 * Exact historical citation resolution is only a synchronization floor; the
 * caller-provided current-roster verdict remains authoritative afterwards.
 */
export function classifyRotationAuthority(
  rotator: string,
  vac: EditionPin | undefined,
  owner: string,
  controlEditions: Iterable<DecodedEvent>,
  isCurrentlyAuthorized: (rotator: string, vac: EditionPin) => boolean,
  opts: { mismatchExhausted?: boolean; settledCitation?: boolean; editionBinding?: string } = {},
): RotationAuthorityOutcome {
  if (rotator === owner) return vac === undefined ? { kind: "eligible" } : { kind: "malformed" };
  if (!vac) return { kind: "malformed" };
  if (opts.settledCitation && isCurrentlyAuthorized(rotator, vac)) return { kind: "eligible" };
  const citation = resolveEditionPin(controlEditions, vac, opts.editionBinding);
  if (citation.kind === "mismatch" && opts.mismatchExhausted) {
    return { kind: "rejected", reason: "citation-mismatch" };
  }
  if (citation.kind === "missing" || citation.kind === "mismatch") return { kind: "parked", citation };
  if (citation.kind === "malformed") return { kind: "malformed" };
  return isCurrentlyAuthorized(rotator, vac) ? { kind: "eligible" } : { kind: "unauthorized" };
}

/** A decrypt-side descriptor: which plane a stream pubkey addresses, and the
 *  NIP-44 conversation key that opens its wraps. */
export interface PlaneInfo {
  /** Expected identity for the publicly writable dissolved address (CORD-02 §9). */
  communityId?: string;
  /** Owner committed to by the community identity. */
  owner?: string;
  /** Which plane this stream pubkey addresses. */
  type: "control" | "guestbook" | "channel" | "dissolved" | "rekey" | "channel-access" | "channel-bootstrap";
  /** The NIP-44 conversation key that opens wraps at this address. */
  convKey: Uint8Array;
  /** The channel this address belongs to, for `channel` planes and
   *  channel-scoped `rekey` addresses. */
  channelId?: string;
  /** The epoch this address derives at, for the planes that ride one — the
   *  Guestbook (CORD-02 §5), channels, and rekey addresses. Control and
   *  dissolved carry none. */
  epoch?: number;
  /** For a retired root's channel planes: unix seconds after which a message sealed there is dropped (the rotation's
   *  publish time, {@link HeldKeyEntry.retired_at}). */
  retiredAt?: number;
  /** On writer-address reads, the independently signed writer epoch (CORD-03 §1). */
  writerEpoch?: number;
  /** The actual ordinary read plane whose conversation key opened a writer wrap. */
  readAddress?: string;
  /** Exclusive cutoff for a historical public channel converted to private (CORD-03 §2). */
  beforeMs?: number;
  /** Candidate held read keys for a retired writer window whose ledger does not name the read root. */
  writerReads?: readonly { address: string; epoch: number; convKey: Uint8Array; beforeMs?: number }[];
  /** This address belongs to the private partition even once the channel is public. */
  privateChannel?: true;
}

/** Channel-independent key material at the current root and its held archives. */
export interface BaseKeys {
  /** The persisted membership/key material this derives from. */
  material: JoinMaterial;
  /** Control read address/key with an optional held staff wrap signer (CORD-02 §5). */
  control: ControlKey;
  /** The Guestbook Plane stream address + key at this epoch (CORD-02 §5). */
  guestbook: GroupKey;
  /** The dissolution-tombstone address. Derived from the community_id alone, so
   *  it is stable across every Refounding. */
  dissolved: GroupKey;
  /** The NEXT epoch's base-rekey listen address (CORD-06 §2): a Refounding
   *  publishes the new community_root here, keyed by the PRIOR root. */
  nextBaseRekey: { key: GroupKey; epoch: number };
  /** Base read routes, including retained roots' historical addresses. */
  planes: ReadonlyMap<string, PlaneInfo>;
  /** Retained root descriptors with their exact material coordinates. */
  archived: readonly { held: HeldRootEntry; material: JoinMaterial }[];
}

/** Current channel write routes and the full decrypt-side plane lookup. */
export interface ChannelPlanes {
  /** channel_id -> group key (public derived from root; private from its key). */
  channels: Map<string, GroupKey>;
  /** channel_id -> the epoch its key derives at (for the CORD-03 receive binding). */
  channelEpochs: Map<string, number>;
  /** Decrypt-side lookup: stream pubkey -> plane info, spanning every plane and
   *  (after a Refounding) retained prior-epoch addresses so history still decodes. */
  planes: Map<string, PlaneInfo>;
}

/** Composed key view for callers that consume both base and channel capabilities. */
export interface ConcordKeys extends Omit<BaseKeys, "planes" | "archived">, ChannelPlanes {}

/** The epoch a channel's chat key derives at: its own for a private channel, the
 *  community root epoch for a public one. */
export function channelEpochOf(keys: ConcordKeys, channelId: string): number {
  return keys.channelEpochs.get(channelId) ?? keys.material.root_epoch;
}

/** The base (channel-independent) group keys, a pure function of `material`.
 *  Memoized on the material object (see {@link baseKeysFor}). */
interface BaseGroupKeys {
  control: ControlKey;
  guestbook: GroupKey;
  dissolved: GroupKey;
  nextBaseRekey: { key: GroupKey; epoch: number };
}

/**
 * Memoize derivations on the stable material object. Cache symbols must be
 * non-enumerable so `rollForward` spreads cannot carry old-epoch keys forward.
 * Symbol-keyed caches are also excluded from JSON persistence.
 */
const BaseKeysSymbol = Symbol.for("concord-base-keys");
const ChannelKeysSymbol = Symbol.for("concord-channel-keys");
const BasePlanesSymbol = Symbol.for("concord-base-planes");
const PrivateHistoryPlanesSymbol = Symbol.for("concord-private-history-planes");
/** Memoizes a Private Channel's current + held message-plane keys on its
 *  {@link ChannelKey} object (see {@link deriveChannelKeys}). */
const ChannelPlaneKeysSymbol = Symbol.for("concord-channel-plane-keys");

function nextEpochFor(epoch: number): number {
  const next = epoch + 1;
  if (!Number.isSafeInteger(epoch) || epoch < 0 || !Number.isSafeInteger(next)) {
    throw new RangeError("next epoch is not representable");
  }
  return next;
}

/**
 * Require the held current Control Plane signing capability before base writes.
 * Legacy material derives its historical signer; split members remain read-only.
 * Call before secret generation, signer I/O or persistence (CORD-06 §3; CORD-02 §5).
 */
export function assertBaseRotationSupported(material: JoinMaterial): void {
  if (!controlKeyFor(material).signing) throw new Error("control signing capability unavailable");
}

/** Check a captured operation around every remote signer boundary, including operations' internal calls. */
function guardedSigner(signer: ISigner, actor: string, assertCurrent?: () => void): ISigner {
  const call = async <T>(operation: () => Promise<T>): Promise<T> => {
    assertCurrent?.();
    try {
      return await operation();
    } finally {
      assertCurrent?.();
    }
  };
  return {
    getPublicKey: async () => {
      const pubkey = await call(() => signer.getPublicKey());
      if (pubkey !== actor) throw new Error("refounding signer does not match actor");
      return pubkey;
    },
    signEvent: async (event) => {
      const signed = await call(() => signer.signEvent(event));
      if (signed.pubkey !== actor) throw new Error("refounding signer does not match actor");
      return signed;
    },
    ...(signer.nip44
      ? {
        nip44: {
          encrypt: (pk: string, content: string) => {
            assertEnvelopeCap(content);
            return call(() => signer.nip44!.encrypt(pk, content));
          },
          decrypt: (pk: string, content: string) => call(() => signer.nip44!.decrypt(pk, content)),
        },
      }
      : {}),
  };
}

/** The base keys for `material`, derived once and memoized on it. */
function baseKeysFor(material: JoinMaterial): BaseGroupKeys {
  return getOrComputeCachedValue(material, BaseKeysSymbol, () => {
    const cid = hexToBytes(material.community_id);
    const root = hexToBytes(material.community_root);
    const nextEpoch = nextEpochFor(material.root_epoch);
    return {
      control: controlKeyFor(material),
      guestbook: guestbookGroupKey(root, cid, material.root_epoch),
      dissolved: dissolvedGroupKey(cid),
      nextBaseRekey: { key: baseRekeyGroupKey(root, cid, nextEpoch), epoch: nextEpoch },
    };
  });
}

/** Derive channel-independent routes once per material value, including archived branch coordinates. */
export function deriveBaseKeys(material: JoinMaterial): BaseKeys {
  const cache = getOrComputeCachedValue(
    material,
    BasePlanesSymbol,
    (): { held?: JoinMaterial["held_roots"]; value?: BaseKeys } => ({}),
  );
  if (cache.value && cache.held === material.held_roots) return cache.value;
  const value = (() => {
    const keys = baseKeysFor(material);
    const { control, guestbook, dissolved, nextBaseRekey } = keys;
    const planes = new Map<string, PlaneInfo>();
    const archived: { held: HeldRootEntry; material: JoinMaterial }[] = [];
    const archives = new Map<string, JoinMaterial>();
    // CORD-06 §3: retained root forks can be read, but do not confer current authority.
    for (const held of material.held_roots ?? []) {
      try {
        const coordinate = JSON.stringify([held.key, held.epoch, held.control_pk, held.control_root]);
        let archive = archives.get(coordinate);
        if (!archive) {
          const { control_pk: _pk, control_root: _root, ...base } = material;
          archive = {
            ...base,
            community_root: held.key,
            root_epoch: held.epoch,
            ...(held.control_pk === undefined ? {} : { control_pk: held.control_pk }),
            ...(held.control_root === undefined ? {} : { control_root: held.control_root }),
          };
          archives.set(coordinate, archive);
        }
        const derived = baseKeysFor(archive);
        archived.push({ held, material: archive });
        planes.set(derived.control.pk, { type: "control", convKey: derived.control.convKey });
        planes.set(derived.guestbook.pk, { type: "guestbook", convKey: derived.guestbook.convKey, epoch: held.epoch });
        const { key, epoch } = derived.nextBaseRekey;
        planes.set(key.pk, { type: "rekey", convKey: key.convKey, epoch });
      } catch { /* A malformed saved descriptor cannot interrupt current reads. */ }
    }
    planes.set(control.pk, { type: "control", convKey: control.convKey });
    planes.set(guestbook.pk, { type: "guestbook", convKey: guestbook.convKey, epoch: material.root_epoch });
    planes.set(dissolved.pk, {
      type: "dissolved",
      convKey: dissolved.convKey,
      communityId: material.community_id,
      owner: material.owner,
    });
    planes.set(nextBaseRekey.key.pk, {
      type: "rekey",
      convKey: nextBaseRekey.key.convKey,
      epoch: nextBaseRekey.epoch,
    });
    return { material, ...keys, planes, archived };
  })();
  cache.held = material.held_roots;
  cache.value = value;
  return value;
}

/** A channel's Chat-Plane group key for `material`, memoized on `material` keyed
 *  by a per-channel signature (public keys derive from the material's root/epoch,
 *  so `channel_id` disambiguates within a material; the private key/epoch are
 *  sourced from `material.channels` — the single source of truth post-D-01 —
 *  and folded in for safety since a private channel derives from its own secret).
 *  Returns `null` when a private channel has no held key (CHAN-01: derives
 *  nothing); the `null` itself is memoized (`cache.has`, not truthiness) so a
 *  cached "no key" result isn't recomputed every call. */
function channelKeyMemo(material: JoinMaterial, channel: ChannelMetadata): GroupKey | null {
  const cache = getOrComputeCachedValue(material, ChannelKeysSymbol, () => new Map<string, GroupKey | null>());
  const held = channel.private ? material.channels.find((c) => c.id === channel.channel_id) : undefined;
  const sig = channel.private
    ? held ? `p|${channel.channel_id}|${held.key}|${held.epoch}` : `p0|${channel.channel_id}`
    : `c|${channel.channel_id}`;
  if (cache.has(sig)) return cache.get(sig)!;
  const gk = channelKeyFor(material, channel);
  cache.set(sig, gk);
  return gk;
}

/** Derive routes from committed capabilities; prior planes can never restore a removed capability. */
export function deriveChannelPlanes(
  material: JoinMaterial,
  channels: readonly ChannelMetadata[],
  prior?: ConcordKeys,
): ChannelPlanes {
  return channelPlanesFor(material, channels, prior, true);
}

function channelPlanesFor(
  material: JoinMaterial,
  channels: readonly ChannelMetadata[],
  prior: ConcordKeys | undefined,
  includeHeldPrivate: boolean,
): ChannelPlanes {
  const base = deriveBaseKeys(material);
  const channelKeys = new Map<string, GroupKey>();
  const channelEpochs = new Map<string, number>();
  const privateIds = new Set<string>();
  for (const ch of channels) {
    const gk = channelKeyMemo(material, ch);
    if (!gk) continue; // CHAN-01: keyless private channel — no entry, no epoch, no plane
    const held = ch.private ? material.channels.find((c) => c.id === ch.channel_id) : undefined;
    channelKeys.set(ch.channel_id, gk);
    // CHAN-03: the epoch the held key actually derived at, never ch.epoch ?? 1
    // off the edition (that field no longer exists post-D-01).
    channelEpochs.set(ch.channel_id, ch.private ? held!.epoch : material.root_epoch);
    if (held) privateIds.add(ch.channel_id);
  }

  const planes = new Map<string, PlaneInfo>(base.planes);
  // CORD-03 §2: retain only pre-conversion public posts once the channel stands private.
  const publicHistory = channels.flatMap((channel) =>
    !channel.private ? [channel] : Number.isSafeInteger(channel.public_until)
      ? [
        { ...channel, private: false },
      ]
      : []
  );
  const archivedSources = new Map<string, string>();
  for (const { held, material: archive } of base.archived) {
    try {
      const source = JSON.stringify([
        held.key,
        held.epoch,
        held.control_pk,
        held.control_root,
        held.prev_root,
        held.refounder,
        held.candidate_id,
        held.vac,
      ]);
      for (const channel of publicHistory) {
        const key = channelKeyMemo(archive, channel)!;
        const previousSource = archivedSources.get(key.pk);
        // The same public address can appear under distinct split control pairs.
        // Only an exact-source duplicate can fill its missing time.
        if (
          previousSource !== undefined && (previousSource !== source || planes.get(key.pk)?.retiredAt !== undefined)
        ) continue;
        archivedSources.set(key.pk, source);
        planes.set(key.pk, {
          type: "channel",
          convKey: key.convKey,
          channelId: channel.channel_id,
          epoch: held.epoch,
          ...(Number.isSafeInteger(held.retired_at) ? { retiredAt: held.retired_at } : {}),
          ...(typeof channel.public_until === "number" && Number.isSafeInteger(channel.public_until)
            ? { beforeMs: channel.public_until }
            : {}),
        });
      }
    } catch { /* A malformed saved descriptor cannot interrupt current reads. */ }
  }
  for (const channel of publicHistory) {
    if (typeof channel.public_until !== "number" || !Number.isSafeInteger(channel.public_until)) continue;
    const key = channelKeyMemo(material, channel)!;
    planes.set(key.pk, {
      type: "channel",
      channelId: channel.channel_id,
      convKey: key.convKey,
      epoch: material.root_epoch,
      beforeMs: channel.public_until,
    });
  }
  for (const [address, info] of privateHistoryPlanes(material)) planes.set(address, info);
  for (const held of includeHeldPrivate ? material.channels : []) {
    if (!privateIds.has(held.id)) continue;
    for (const { key, epoch, retiredAt } of channelMessageKeys(held).held) {
      const previous = planes.get(key.pk);
      planes.set(key.pk, {
        type: "channel",
        channelId: held.id,
        epoch,
        convKey: key.convKey,
        privateChannel: true,
        ...(retiredAt === undefined ? {} : { retiredAt }),
        ...(previous?.privateChannel ? earlierCutoffs(previous, { retiredAt }) : {}),
      });
    }
  }
  for (const [channelId, key] of channelKeys) {
    planes.set(key.pk, {
      type: "channel",
      convKey: key.convKey,
      channelId,
      epoch: channelEpochs.get(channelId),
      ...(privateIds.has(channelId) ? { privateChannel: true } : {}),
    });
  }
  // A cache hint may reuse a descriptor, but is never a source of readable routes.
  if (prior?.material === material) {
    for (const [address, info] of planes) {
      const previous = prior.planes.get(address);
      if (
        previous && previous.convKey === info.convKey && previous.type === info.type &&
        previous.channelId === info.channelId && previous.epoch === info.epoch &&
        previous.retiredAt === info.retiredAt &&
        previous.beforeMs === info.beforeMs && previous.privateChannel === info.privateChannel &&
        previous.communityId === info.communityId && previous.owner === info.owner &&
        previous.writerEpoch === undefined &&
        previous.readAddress === undefined && previous.writerReads === undefined
      ) planes.set(address, previous);
    }
  }

  return { channels: channelKeys, channelEpochs, planes };
}

/** Transitional composition of independently derived base and channel routes. */
export function deriveConcordKeys(
  material: JoinMaterial,
  channels: readonly ChannelMetadata[],
  prior?: ConcordKeys,
): ConcordKeys {
  const { control, guestbook, dissolved, nextBaseRekey } = deriveBaseKeys(material);
  // Existing hosted engines still own their active channel histories. The split
  // plane boundary supplies those routes to consumers as they move off this wrapper.
  const composed = {
    material,
    control,
    guestbook,
    dissolved,
    nextBaseRekey,
    ...channelPlanesFor(material, channels, prior, false),
  };
  // The transitional facade still recovers original *Control seals* from its wrap cache,
  // including on rollover after a root's retirement. Live authority always uses `control`.
  // Private or other routes must never survive a capability removal via this compatibility hint.
  if (
    prior?.material.community_id === material.community_id && prior.material.owner === material.owner &&
    prior.material.owner_salt === material.owner_salt
  ) {
    for (const [address, plane] of prior.planes) {
      if (plane.type === "control" && !composed.planes.has(address)) composed.planes.set(address, plane);
    }
  }
  return composed;
}

function earlierCutoffs(
  a: Pick<PlaneInfo, "retiredAt" | "beforeMs">,
  b: Pick<PlaneInfo, "retiredAt" | "beforeMs">,
): Pick<PlaneInfo, "retiredAt" | "beforeMs"> {
  const retiredAt = Math.min(a.retiredAt ?? Infinity, b.retiredAt ?? Infinity);
  const beforeMs = Math.min(a.beforeMs ?? Infinity, b.beforeMs ?? Infinity);
  return {
    ...(Number.isFinite(retiredAt) ? { retiredAt } : {}),
    ...(Number.isFinite(beforeMs) ? { beforeMs } : {}),
  };
}

function privateHistoryPlane(read: PrivateHistoryRead): PlaneInfo | undefined {
  if (!isPrivateHistoryRead(read)) return undefined;
  return {
    type: "channel",
    channelId: read.channel_id,
    epoch: read.epoch,
    convKey: hexToBytes(read.conv_key),
    privateChannel: true,
    ...(read.retired_at === undefined ? {} : { retiredAt: read.retired_at }),
    ...(read.before_ms === undefined ? {} : { beforeMs: read.before_ms }),
  };
}

/** Reconstruct locally archived private message routes without a private signer or Control fold. */
export function privateHistoryPlanes(material: JoinMaterial): ReadonlyMap<string, PlaneInfo> {
  return getOrComputeCachedValue(material, PrivateHistoryPlanesSymbol, () => {
    const planes = new Map<string, PlaneInfo>();
    const conflicts = new Set<string>();
    for (const read of Array.isArray(material.private_history) ? material.private_history : []) {
      const info = privateHistoryPlane(read);
      if (!info || conflicts.has(read.address)) continue;
      const old = planes.get(read.address);
      if (
        old && (
          old.channelId !== info.channelId || old.epoch !== info.epoch || bytesToHex(old.convKey) !== read.conv_key
        )
      ) {
        planes.delete(read.address);
        conflicts.add(read.address);
      } else {
        planes.set(read.address, old ? { ...old, ...earlierCutoffs(old, info) } : info);
      }
    }
    return planes;
  });
}

/**
 * CORD-03 §2: retain private-era readability on verified conversion to public,
 * but drop the active private key and all historical private signing material.
 */
export function convertPrivateChannelMaterial(
  material: JoinMaterial,
  channelId: string,
  beforeMs?: number,
): JoinMaterial {
  const channel = material.channels.find(({ id }) => id === channelId);
  if (!channel) return material;
  if (beforeMs !== undefined && (!Number.isSafeInteger(beforeMs) || beforeMs < 0)) {
    throw new RangeError("invalid private history conversion cutoff");
  }
  const { current, held } = channelMessageKeys(channel);
  const reads = [{ key: current, epoch: channel.epoch, retiredAt: undefined }, ...held].map(
    ({ key, epoch, retiredAt }): PrivateHistoryRead => ({
      channel_id: channelId,
      epoch,
      address: key.pk,
      conv_key: bytesToHex(key.convKey),
      ...(retiredAt === undefined ? {} : { retired_at: retiredAt }),
      ...(beforeMs === undefined ? {} : { before_ms: beforeMs }),
    }),
  );
  const next: JoinMaterial = {
    ...material,
    channels: material.channels.filter(({ id }) => id !== channelId),
    private_history: [...(material.private_history ?? []), ...reads],
  };
  // Collapse duplicates without mixing same-epoch addresses or loosening a committed cutoff.
  const retained = [...privateHistoryPlanes(next)].map(([address, plane]): PrivateHistoryRead => ({
    channel_id: plane.channelId!,
    epoch: plane.epoch!,
    address,
    conv_key: bytesToHex(plane.convKey),
    ...(plane.retiredAt === undefined ? {} : { retired_at: plane.retiredAt }),
    ...(plane.beforeMs === undefined ? {} : { before_ms: plane.beforeMs }),
  }));
  return { ...next, private_history: retained };
}

/** Remove both current and historical private read capabilities after verified removal or explicit leave. */
export function removePrivateChannelMaterial(material: JoinMaterial, channelId: string): JoinMaterial {
  const channels = material.channels.filter(({ id }) => id !== channelId);
  const history = material.private_history?.filter((read) => read?.channel_id !== channelId);
  if (channels.length === material.channels.length && history?.length === material.private_history?.length) {
    return material;
  }
  const { private_history: _removed, ...rest } = material;
  return { ...rest, channels, ...(history?.length ? { private_history: history } : {}) };
}

/** Which plane to wrap an event for. */
export type WrapTarget = { plane: "control" | "guestbook" | "dissolved" } | { plane: "channel"; channelId: string };

/** Resolve a {@link WrapTarget} to its wrapping key. Read-only control rejects
 * with `control signing capability unavailable` before author signer I/O. */
export function planeKeyFor(keys: ConcordKeys, target: WrapTarget): GroupKey {
  switch (target.plane) {
    case "control":
      // CORD-02 §5: reading a stream never implies its independent signing capability.
      if (!keys.control.signing) throw new Error("control signing capability unavailable");
      return { ...keys.control.signing, convKey: keys.control.convKey };
    case "guestbook":
      return keys.guestbook;
    case "dissolved":
      return keys.dissolved;
    case "channel": {
      const key = keys.channels.get(target.channelId);
      if (!key) throw new Error("unknown channel");
      return key;
    }
  }
}

/**
 * Seal + gift-wrap a rumor for a plane, purely from the key state + a signer.
 * A rumor that carries a valid `ms` tag keeps the `created_at` stamped together
 * with it (the single bind-time clock read of `includeMs`/`bindToChannel`, the
 * guestbook factories and the snapshot chunk operation), so
 * `created_at * 1000 + ms` stays the true send time (CORD-02 §4); any other
 * rumor (Control editions, dissolution, genesis Control rumors) is stamped at
 * wrap time. A durable Chat message's signed expiration is recomputed from the
 * kept `created_at` plus the timer, and the wrap is refused with a
 * {@link MessageAlreadyExpiredError} when that moment has already passed: before
 * any signing, and again after the last signer call, so a slow signer never
 * yields an already-expired wrap; either way nothing is returned to send
 * (CORD-08 §2). Returns the kind-1059 wrap, the inner rumor id, and
 * `key` — the exact {@link GroupKey} that finalized `wrap` (`wrap.pubkey ===
 * key.pk`). A caller that must be able to NIP-42-authenticate the wrap's
 * author registers this returned value rather than re-resolving the target
 * through {@link planeKeyFor} a second time — a second resolution after an
 * `await` can race a concurrent key change (see `ConcordCommunity.publishToPlane`).
 */
export async function wrapForTarget(
  keys: ConcordKeys,
  target: WrapTarget,
  author: ISigner,
  rumor: RumorTemplate,
  opts: {
    plaintext?: boolean;
    ephemeral?: boolean;
    ephemeralSk?: Uint8Array;
    assertCurrent?: () => void;
    messageExpiration?: number;
    /** Restricted chat signs at a verified writer address but uses the channel read conversation key. */
    channelRoute?: { address: string; signingKey: Uint8Array; convKey: Uint8Array };
  } = {},
): Promise<{ wrap: NostrEvent; rumorId: string; key: GroupKey }> {
  // CORD-02 §5/§9: plane policy is fixed; generic CORD-01 builders remain flexible.
  const plaintext = target.plane === "control" || target.plane === "dissolved";
  if (opts.plaintext !== undefined && opts.plaintext !== plaintext) {
    throw new Error(`invalid seal type for ${target.plane} plane`);
  }
  const route = target.plane === "channel" ? opts.channelRoute : undefined;
  const key = route ? { pk: route.address, sk: route.signingKey, convKey: route.convKey } : planeKeyFor(keys, target);
  // CORD-02 §4: keep the bind-time created_at only when it was stamped together with a valid
  // `ms` tag (one clock read), so created_at * 1000 + ms is the true send time; any other
  // rumor is stamped at wrap time. Build the rumor first so we can return its id, then seal +
  // wrap it onto the plane.
  const { created_at: boundAt, ...template } = rumor;
  const msTag = template.tags.find((tag) => tag[0] === "ms")?.[1];
  const writerEdition = target.plane === "control" && template.kind === 3308 &&
    template.tags.some(([name, value]) => name === "vsk" && value === "18");
  const keepBound = boundAt !== undefined && Number.isSafeInteger(boundAt) &&
    (parseMs(msTag) !== null || writerEdition);
  const draft = { ...template, created_at: keepBound ? boundAt : unixNow() };
  const ready = target.plane === "channel"
    ? stampMessageExpiration(draft, opts.messageExpiration, opts.ephemeral)
    : draft;
  // CORD-08 §2: a kept created_at can leave the timer already run out; never sign or send that.
  const expiration = target.plane === "channel" ? rumorExpiration(ready) : undefined;
  if (expiration !== undefined && expiration <= Date.now() / 1000) throw new MessageAlreadyExpiredError(expiration);
  const stamped = await toRumor(author)(ready);
  opts.assertCurrent?.();
  const seal = await sealRumor(key.convKey, author, { plaintext })(stamped);
  opts.assertCurrent?.();
  const wrap = await wrapSeal(key.sk, key.convKey, {
    ephemeral: opts.ephemeral,
    ephemeralSk: opts.ephemeralSk,
    expiration: target.plane === "channel" ? rumorExpiration(stamped) : undefined,
  })(seal);
  opts.assertCurrent?.();
  // CORD-08 §2: signer I/O may have outlived the timer; never hand back an already-expired wrap to publish.
  if (expiration !== undefined && expiration <= Date.now() / 1000) throw new MessageAlreadyExpiredError(expiration);
  return { wrap, rumorId: stamped.id, key };
}

/**
 * Mint a fresh private-channel key and return a new key state with it appended
 * to `material.channels` (immutably — the input is unchanged). The channel's
 * stream key only surfaces once its CHANNEL edition folds, since the derived
 * addresses come from the folded channel set; this only records the secret so it
 * can be persisted and shared in invites.
 */
export function addChannelKey(keys: ConcordKeys, channelId: string, name: string): ConcordKeys {
  const key = bytesToHex(generateSecretKey());
  const material: JoinMaterial = {
    ...keys.material,
    channels: [...keys.material.channels, { id: channelId, key, epoch: 1, name }],
  };
  return { ...keys, material };
}

/**
 * Roll the key state forward to a new community_root/epoch: keep the prior root
 * in `held_roots` so past history stays decodable, then re-derive every address
 * while retaining the prior planes (so already-fetched wraps still decode).
 * An explicit target descriptor supplies split control capabilities; omission
 * selects a historical legacy target, never inherited split fields (CORD-06 §1–3).
 */
export function rollForward(
  keys: ConcordKeys,
  newRoot: Uint8Array,
  newEpoch: number,
  refounder: string,
  channels: ChannelMetadata[],
  control?: { control_pk: string; control_root?: string },
  retiredAt?: number,
): ConcordKeys {
  return deriveConcordKeys(
    rollForwardMaterial(keys, newRoot, newEpoch, refounder, control, retiredAt),
    channels,
    keys,
  );
}

/** Prepare the next material before deriving routes, including any held attribution. */
function rollForwardMaterial(
  keys: ConcordKeys,
  newRoot: Uint8Array,
  newEpoch: number,
  refounder: string,
  control?: { control_pk: string; control_root?: string },
  retiredAt?: number,
): JoinMaterial {
  const priorRoots = Array.isArray(keys.material.held_roots) ? keys.material.held_roots : [];
  const { control_pk: _priorPk, control_root: _priorRoot, ...priorMaterial } = keys.material;
  const material: JoinMaterial = {
    ...priorMaterial,
    last_sever_epoch: inviteRetirementEpoch(keys.material),
    ...(control
      ? {
        control_pk: control.control_pk,
        ...(control.control_root !== undefined ? { control_root: control.control_root } : {}),
      }
      : {}),
    community_root: bytesToHex(newRoot),
    root_epoch: newEpoch,
    prev_root: keys.material.community_root,
    refounder,
    held_roots: [
      // ROTATE-12: attribute the now-historical OLD epoch to the refounder that
      // actually minted it (keys.material.refounder), not the new tip — buildChain
      // reads this per-epoch field instead of inheriting the tip's refounder. The
      // key is omitted (not set to `undefined`) when there is none, mirroring how
      // every other optional JoinMaterial field behaves — an explicit `undefined`
      // property changes the object's shape (Object.keys) even though its JSON
      // form is identical, which defeats value-based model-cache keys downstream.
      {
        epoch: keys.material.root_epoch,
        key: keys.material.community_root,
        ...(keys.material.prev_root !== undefined ? { prev_root: keys.material.prev_root } : {}),
        ...(keys.material.refounder !== undefined ? { refounder: keys.material.refounder } : {}),
        ...(keys.material.control_pk !== undefined ? { control_pk: keys.material.control_pk } : {}),
        ...(keys.material.control_root !== undefined ? { control_root: keys.material.control_root } : {}),
        // The rotation's publish time: messages sealed under the old root after it are dropped, as Armada does.
        ...(retiredAt !== undefined ? { retired_at: retiredAt } : {}),
      },
      ...priorRoots,
    ],
  };
  return material;
}

/** The wraps a Refounding must publish, plus the rolled-forward key state. */
export interface RefoundingPlan {
  /** Per-recipient rekey blobs at the base-rekey address — publish (await) first. */
  rekeyWraps: NostrEvent[];
  /** Channel-scoped rekey blobs for the bundled private channels (CORD-06 §3),
   *  sealed under the PRIOR root — publish (await) alongside `rekeyWraps`. Empty
   *  unless `channelRekeys` was passed. */
  channelRekeyWraps: NostrEvent[];
  /** Mandatory original signed control heads re-wrapped into the new epoch; publish only after root confirmation. */
  compactionWraps: NostrEvent[];
  /** New-guestbook snapshot rumors (best-effort, non-gating). */
  snapshotWraps: NostrEvent[];
  /** Complete paired key state to persist and adopt after common mandatory-artifact confirmation. */
  next: ConcordKeys;
  /** The epoch `next` is rolled forward to (the prior `root_epoch` plus one). */
  newEpoch: number;
  /** The base-rekey address every entry in `rekeyWraps` was finalized under
   *  (`baseRekeyGroupKey(oldRoot, cidBytes, newEpoch)`). A caller that must
   *  NIP-42-authenticate the root-roll wraps MUST register this value, not
   *  recompute the address from `this.material.community_root` after an await —
   *  a concurrent `adoptRefounding()` can roll `material` forward mid-flight and
   *  desync a recomputed address from what the wraps actually carry (WR-01). */
  rekeyKey: GroupKey;
  /** One `GroupKey` per bundled channel rekey in `opts.channelRekeys`, in the same
   *  order, each the address that channel's own `channelRekeyWraps` entries were
   *  finalized under. Same registration hazard as `rekeyKey`, per-channel. */
  channelRekeyKeys: GroupKey[];
}

/**
 * Build a Refounding (CORD-06 §3): mint a new community_root, deliver it to
 * `recipients` as per-recipient rekey blobs at the base-rekey address (under the
 * PRIOR root), compact the Control Plane by re-wrapping each head's plaintext
 * seal into the new epoch, and seed the new Guestbook with a snapshot. Pure over
 * `(keys, signer)`; the caller publishes the returned wraps and adopts `next`.
 * Requires held current control signing capability, verified current authority
 * and a NIP-44 signer. Every kept member receives the 104-byte split read form;
 * only {@link isCurrentStaff} recipients receive the 136-byte staff form.
 * This prepares signed artifacts without publishing or persisting them. A
 * standalone caller must maintain current authority through `assertCurrent`,
 * confirm root delivery before compaction, and persist complete material before
 * exposure. Historical 72-byte base operations are read/resume inputs only.
 */
export async function buildRefounding(
  keys: ConcordKeys,
  signer: ISigner,
  opts: {
    /** Verified current fold used for actor authority and recipient staff classification. */
    state: CommunityState;
    /** The npubs that keep access (must include `self`). */
    recipients: string[];
    /** The rotator (our) hex pubkey. */
    self: string;
    /** The Control-Plane winning heads, for compaction. */
    heads: Iterable<DecodedEvent>;
    /** The current folded channels, for re-deriving the rolled key state. */
    channels: ChannelMetadata[];
    /** Private channels to ALSO rekey (CORD-06 §3), each to its own recipients —
     *  sealed under the prior root so the blob is openable on either base fork. */
    channelRekeys?: Array<{ channel: ChannelKey; recipients: string[] }>;
    /** Retire creator-owned invite links minted before the new epoch (CORD-06 §3). */
    sever?: boolean;
    /** Injectable new root (tests); defaults to a fresh random key. */
    newRoot?: Uint8Array;
    /** Independent fresh control root, injectable for deterministic tests. */
    newControlRoot?: Uint8Array;
    /** Throws if captured actor, authority, material or recipient support changed; called around signer awaits. */
    assertCurrent?: () => void;
    /** The rotator's own Grant citation (CORD-04 `vac`, D-08) — omitted for the
     *  owner. Rides both the root-roll rumors and any bundled channel rekeys
     *  (same rotator, same citation). */
    vac?: [string, string, string];
  },
): Promise<RefoundingPlan> {
  assertBaseRotationSupported(keys.material);
  if (!signer.nip44) throw new Error("this signer can't rotate keys (NIP-44 unsupported)");
  const { material } = keys;
  const heads = [...opts.heads];
  const coordinate = (
    value: JoinMaterial,
  ) => [value.community_id, value.owner, value.community_root, value.root_epoch, value.control_pk, value.control_root];
  if (JSON.stringify(coordinate(opts.state.material)) !== JSON.stringify(coordinate(material))) {
    throw new Error("refounding state does not match current material");
  }
  if (
    opts.state.controlVerification?.incomplete ||
    (opts.state.controlVerification?.activation && opts.state.controlVerification.suspended.size > 0)
  ) throw new Error("refounding aborted: unresolved Control evidence");
  const verification = opts.state.controlVerification;
  if (opts.state.everyone) {
    if (!verification?.activation || verification.communityId !== material.community_id) {
      throw new Error("refounding aborted: missing verified Roles v2 Control");
    }
    const binding = editionBinding(hexToBytes(material.community_id));
    const expected = new Set(
      [...verification.heads.values(), ...(verification.compactionSupport ?? [])]
        .map((head) => `${head.edition.author}:${head.edition.rumor.id}:${head.hash}`),
    );
    for (const input of heads) {
      const wire = readEditionWire(input, binding);
      const original = input.seal && getSealRumor(input.seal, keys.control.convKey);
      if (
        !wire || !input.seal || !original || original.id !== input.rumor.id || original.pubkey !== input.author ||
        !expected.delete(`${input.author}:${input.rumor.id}:${wire.hash}`)
      ) throw new Error("refounding aborted: invalid or unexpected Control original");
    }
    if (expected.size) throw new Error("refounding aborted: incomplete Control compaction input");
  }
  if (!refoundAuthority(opts.state)(opts.self) || !vacVerifier(opts.state, PERM.BAN)(opts.self, opts.vac)) {
    throw new Error("missing current verified refounding authority");
  }
  if (
    opts.channelRekeys?.length && (!channelRotationAuthority(opts.state)(opts.self) ||
      !channelRotationVac(opts.state)(opts.self, opts.vac))
  ) {
    throw new Error("missing current verified bundled channel authority");
  }
  const recipients = [...new Set(opts.recipients)];
  if (!recipients.includes(opts.self)) throw new Error("refounding recipients must include self");
  if (opts.state.everyone && opts.self !== material.owner) {
    const protectedMembers = [material.owner, ...opts.state.grants.keys()].filter((member) =>
      !refoundAuthority(opts.state, PERM.BAN, member)(opts.self)
    );
    if (protectedMembers.some((member) => !recipients.includes(member))) {
      throw new Error("refounding would omit a member this rotator cannot remove");
    }
  }
  if (opts.state.everyone) {
    const inventory = new Map(
      material.channels.filter(({ id }) =>
        opts.state.channels.some((channel) => channel.channel_id === id && channel.private && !channel.deleted)
      ).map((channel) => [channel.id, channel]),
    );
    for (const entry of opts.channelRekeys ?? []) {
      const held = inventory.get(entry.channel.id);
      if (
        !held || held.key !== entry.channel.key || held.epoch !== entry.channel.epoch ||
        !entry.recipients.includes(opts.self) ||
        entry.recipients.some((recipient) =>
          !recipients.includes(recipient) ||
          (recipient !== material.owner && recipient !== opts.self && !opts.state.members.has(recipient)) ||
          ((communityChannelPermissions(opts.state, held.id, recipient) ?? 0n) & PERM.VIEW_CHANNEL) === 0n
        )
      ) throw new Error("refounding cannot deliver a private channel key outside current entitlement");
      const expected = recipients.filter((recipient) =>
        (recipient === material.owner || recipient === opts.self || opts.state.members.has(recipient)) &&
        ((communityChannelPermissions(opts.state, held.id, recipient) ?? 0n) & PERM.VIEW_CHANNEL) !== 0n
      );
      if (expected.some((recipient) => !entry.recipients.includes(recipient))) {
        throw new Error("refounding omitted an eligible private channel reader");
      }
      inventory.delete(held.id);
    }
    if (inventory.size) throw new Error("refounding must rotate every held private channel");
  }
  signer = guardedSigner(signer, opts.self, opts.assertCurrent);
  if (await signer.getPublicKey() !== opts.self) throw new Error("refounding signer does not match actor");
  const oldRoot = hexToBytes(material.community_root);
  const oldEpoch = material.root_epoch;
  const newEpoch = nextEpochFor(oldEpoch);
  const cidBytes = hexToBytes(material.community_id);
  const newRoot = opts.newRoot ?? generateSecretKey();
  const newControlRoot = opts.newControlRoot ?? generateSecretKey();
  if (bytesToHex(newRoot) === bytesToHex(newControlRoot)) throw new Error("refounding roots must be independent");
  const newSigner = controlSignerGroupKey(newControlRoot, cidBytes, newEpoch);
  const prevCommit = bytesToHex(epochKeyCommitment(oldEpoch, oldRoot));

  // 1. The root roll: per-recipient rekey blobs at the base-rekey address (keyed
  //    by the PRIOR root, so every current holder converges).
  const blobs = [];
  for (const pk of recipients) {
    // CORD-06 §1/§3; CORD-04 §3: keep membership never conveys staff capability.
    const plain = bytesToBase64(
      encodeBaseWrappedKey(
        BigInt(newEpoch),
        newRoot,
        hexToBytes(newSigner.pk),
        isCurrentStaff(opts.state, pk) ? newControlRoot : undefined,
      ),
    );
    const wrapped = await signer.nip44!.encrypt(pk, plain);
    blobs.push({ locator: rekeyLocator(opts.self, pk, ROOT_SCOPE_HEX, BigInt(newEpoch)), wrapped });
  }
  const rekeyAddr = baseRekeyGroupKey(oldRoot, cidBytes, newEpoch);
  const rekeyWraps: NostrEvent[] = [];
  for (
    const rumor of buildRekeyRumors(
      {
        scope: { kind: "root" },
        newEpoch: BigInt(newEpoch),
        prevEpoch: BigInt(oldEpoch),
        prevCommit,
        vac: opts.vac,
        sever: opts.sever,
      },
      blobs,
    )
  ) {
    const wrap = await giftWrap(rekeyAddr.sk, rekeyAddr.convKey, signer)(await rumor);
    rekeyWraps.push(wrap);
  }

  // 1b. Channel rekeys (CORD-06 §3): rotate each named Private Channel, delivering
  //     its new key only to that channel's kept members. Sealed under the PRIOR
  //     root (buildChannelRekey's default) so the blob stays openable on either
  //     base fork under a racing Refounding. The rolled channel keys are NOT baked
  //     into `next` — each channel's sub-engine reads its own rekey and persists.
  const channelRekeyWraps: NostrEvent[] = [];
  const channelRekeyKeys: GroupKey[] = [];
  for (const { channel, recipients } of opts.channelRekeys ?? []) {
    const cr = await buildChannelRekey(material, channel, signer, {
      recipients,
      self: opts.self,
      vac: opts.vac,
      assertCurrent: opts.assertCurrent,
    });
    channelRekeyWraps.push(...cr.rekeyWraps);
    channelRekeyKeys.push(cr.rekeyKey);
  }

  // 2. Compaction: re-wrap each Control-Plane head's plaintext seal into the new
  //    epoch so members read current state without re-syncing from genesis.
  const rolled = rollForward(keys, newRoot, newEpoch, opts.self, opts.channels, {
    control_pk: newSigner.pk,
    control_root: bytesToHex(newControlRoot),
  }, Math.floor(Date.now() / 1000));
  const next = opts.sever
    ? deriveConcordKeys(
      { ...rolled.material, last_sever_epoch: Math.max(lastSeverEpoch(material), newEpoch) },
      opts.channels,
      keys,
    )
    : rolled;
  const newControl = next.control;
  const compactionWraps: NostrEvent[] = [];
  for (const head of heads) {
    // CORD-06 §3: "If the Refounder cannot reliably fold all Control events, the
    // Refounding must be aborted." A non-plaintext or un-rewrappable head can't be
    // safely compacted into the new epoch — abort (throw) BEFORE any wraps are
    // returned, rather than silently skipping it and shipping a partial
    // compactionWraps set. buildRefounding is awaited before refound() publishes
    // anything, so this throw aborts the whole Refounding atomically.
    if (!head.seal || head.sealKind !== PLAINTEXT_SEAL_KIND || !verifyWrappedEvent(structuredClone(head.seal))) {
      throw new Error("refounding aborted: control head cannot be folded into the new epoch");
    }
    try {
      opts.assertCurrent?.();
      compactionWraps.push(rewrapSeal(head.seal, newSigner.sk, newControl.convKey));
    } catch {
      throw new Error("refounding aborted: control head cannot be folded into the new epoch");
    }
  }

  // 3. Guestbook snapshot (best-effort, non-gating — CORD-02 §5).
  const newGuestbook = guestbookGroupKey(newRoot, cidBytes, newEpoch);
  const snapshotWraps: NostrEvent[] = [];
  for (const factory of buildSnapshotFactories(recipients, bytesToHex(generateSecretKey()))) {
    const wrap = await giftWrap(newGuestbook.sk, newGuestbook.convKey, signer)(await factory);
    snapshotWraps.push(wrap);
  }
  if (opts.state.everyone) {
    const nowSeconds = Math.floor(Date.now() / 1000);
    for (const timeout of opts.state.timeouts?.values() ?? []) {
      if (
        timeout.until <= nowSeconds ||
        !vacVerifier(opts.state, PERM.MODERATE_MEMBERS)(opts.self, opts.vac, timeout.member)
      ) continue;
      const draft = timedGuestbookDraft(TIMEOUT_KIND, timeout.member, "", opts.vac, timeout.from * 1000, timeout.until);
      snapshotWraps.push(await giftWrap(newGuestbook.sk, newGuestbook.convKey, signer)(draft));
    }
    for (const nickname of opts.state.nicknames?.values() ?? []) {
      if (
        nickname.member === nickname.edition.author || !recipients.includes(nickname.member) ||
        !vacVerifier(opts.state, PERM.MANAGE_NICKNAMES)(opts.self, opts.vac, nickname.member)
      ) continue;
      const draft = timedGuestbookDraft(NICKNAME_KIND, nickname.member, nickname.name, opts.vac, nickname.edition.ms);
      snapshotWraps.push(await giftWrap(newGuestbook.sk, newGuestbook.convKey, signer)(draft));
    }
  }

  opts.assertCurrent?.();
  return {
    rekeyWraps,
    channelRekeyWraps,
    compactionWraps,
    snapshotWraps,
    next,
    newEpoch,
    rekeyKey: rekeyAddr,
    channelRekeyKeys,
  };
}

/** The outcome of folding the rekey blobs at the next-epoch base-rekey address. */
export type RekeyOutcome =
  | { kind: "adopt"; next: ConcordKeys; rotator: string; epoch: number; diagnostics?: RekeyCandidateDiagnostic[] }
  | { kind: "removed"; epoch: number; diagnostics?: RekeyCandidateDiagnostic[] }
  | {
    kind: "none";
    diagnostics?: RekeyCandidateDiagnostic[];
    /** Prior material plus validated parked evidence; current capabilities are unchanged. */
    retainedMaterial?: JoinMaterial;
  };

/** Why one rekey candidate was parked or rejected. Bounded and value-free, so a
 *  client can surface or log it without leaking key material. */
export type RekeyDiagnosticReason =
  | "malformed"
  | "incomplete"
  | "inconsistent"
  | "continuity-gap"
  | "continuity-fork"
  | "citation-missing"
  | "citation-mismatch"
  | "unauthorized"
  | "owner-citation"
  | "paired-control-conflict"
  | "decrypt-failed";

/** One non-adopted rekey candidate, explained. Rotation reads are total — an
 *  unusable candidate is reported here rather than thrown. */
export interface RekeyCandidateDiagnostic {
  /** The candidate rotation's stable id, or the wrap id when the chunk never
   *  parsed into one. */
  candidateId: string;
  /** `parked` may still resolve once more events arrive; `rejected` is final. */
  status: "parked" | "rejected";
  /** Which check the candidate failed. */
  reason: RekeyDiagnosticReason;
  /** Compatibility field for caller-authored diagnostics. Readers omit thrown
   * values so decrypted material and signer error text cannot reach logs. */
  cause?: unknown;
}

/**
 * Select parsed root-scope candidates for the material's next epoch (CORD-06 §2).
 * Empty, malformed, channel-scoped and archived evidence cannot dispatch a base
 * transition. This checks scope/epoch only; {@link readRekey} still checks authority
 * and continuity before adopting a complete delivered capability record.
 */
export function currentBaseRekeys(material: JoinMaterial, events: Iterable<DecodedEvent>): DecodedEvent[] {
  const nextEpoch = BigInt(material.root_epoch) + 1n;
  return [...events].filter((event) => {
    const parsed = parseRekeyResult(event);
    return parsed.kind === "parsed" && parsed.value.scopeIdHex === ROOT_SCOPE_HEX &&
      parsed.value.newEpoch === nextEpoch;
  });
}

/**
 * Fold the rekey blobs at the next-epoch base-rekey address (CORD-06 §2/§3): a
 * verified, AUTHORIZED, continuity-checked owner opening may deliver a root/control pair
 * before other chunks arrive (races converge on the lowest read root); a complete
 * rotation with NO blob for us means we've been removed. Authority is the roster
 * (`isAuthorized`), never key possession. Pure over `(keys, signer)`; the caller
 * decides what to do with the outcome. Requires a NIP-44 signer. Optional
 * `heldNext` protects an already-held next-epoch pair at this predecessor.
 * Conflicting lowest-root control pairs park with retained evidence under the
 * defensive D-13 policy; a strictly lower unambiguous pair may still win. This
 * does not define a control-key comparator beyond CORD-06 §3's base ordering.
 */
export async function readRekey(
  keys: ConcordKeys,
  rekeyEvents: Iterable<DecodedEvent>,
  isAuthorized: (rotator: string) => boolean,
  self: string,
  signer: ISigner,
  channels: ChannelMetadata[],
  canRemoveSelf?: (rotator: string) => boolean,
  verifyVac?: (
    rotator: string,
    vac: [string, string, string] | undefined,
  ) => boolean | RotationAuthorityOutcome,
  /** Already-held next epoch, anchored to this community/owner proof and predecessor. */
  heldNext?: JoinMaterial,
  /** Current verified state for mandatory protected recipients in a Roles v2 base rotation. */
  roster?: CommunityState,
): Promise<RekeyOutcome> {
  if (!signer.nip44) return { kind: "none" };
  const retained: ValidatedRekeyCandidate[] = [];
  const sameIdentity = (material: JoinMaterial): boolean =>
    material.community_id === keys.material.community_id && material.owner === keys.material.owner &&
    material.owner_salt === keys.material.owner_salt && material.root_epoch === keys.material.root_epoch + 1 &&
    (material.prev_root === undefined || material.prev_root === keys.material.community_root);
  const entries: HeldRootEntry[] = [
    ...(keys.material.held_roots ?? []),
    ...(heldNext && sameIdentity(heldNext)
      ? [{
        epoch: heldNext.root_epoch,
        key: heldNext.community_root,
        prev_root: keys.material.community_root,
        refounder: heldNext.refounder,
        ...(heldNext.control_pk !== undefined ? { control_pk: heldNext.control_pk } : {}),
        ...(heldNext.control_root !== undefined ? { control_root: heldNext.control_root } : {}),
      }]
      : []),
  ];
  for (const entry of entries) {
    if (entry.epoch !== keys.material.root_epoch + 1 || entry.prev_root !== keys.material.community_root) continue;
    try {
      // Saved read capability supplies no authority: recheck the exact citation
      // and current shared predicate before considering retained evidence.
      const root = hexToBytes(entry.key);
      if (root.length !== 32 || (entry.candidate_id !== undefined && !entry.refounder)) continue;
      // A held anchor protects its coordinate even on older saved records
      // without attribution; this comparison actor never creates authority.
      const actor = entry.refounder ?? keys.material.owner;
      const authority = verifyVac?.(actor, entry.vac);
      if (
        entry.candidate_id !== undefined && (!isAuthorized(actor) || authority === false ||
          (authority !== undefined && authority !== true && authority.kind !== "eligible"))
      ) continue;
      const bytes = new Uint8Array(entry.control_pk ? entry.control_root ? 136 : 104 : 72);
      new DataView(bytes.buffer).setBigUint64(32, BigInt(entry.epoch), false);
      bytes.set(root, 40);
      if (entry.control_pk) {
        const pk = hexToBytes(entry.control_pk);
        if (pk.length !== 32) continue;
        bytes.set(pk, 72);
      }
      if (entry.control_root) {
        const secret = hexToBytes(entry.control_root);
        if (secret.length !== 32 || !entry.control_pk) continue;
        bytes.set(secret, 104);
      }
      retained.push({
        key: root,
        base: decodeBaseWrappedKey(bytes, BigInt(entry.epoch), hexToBytes(keys.material.community_id)),
        rotator: actor,
        candidateId: entry.candidate_id ?? "held",
        ...(entry.sever === true ? { sever: true } : {}),
        ...(entry.vac ? { vac: entry.vac } : {}),
      });
    } catch { /* Invalid restored coordinates do not affect current material. */ }
  }
  const scoped = await readRekeyScoped(
    {
      scopeIdHex: ROOT_SCOPE_HEX,
      scopeId: new Uint8Array(32),
      heldEpoch: keys.material.root_epoch,
      heldKey: hexToBytes(keys.material.community_root),
      communityId: hexToBytes(keys.material.community_id),
      retained,
      canRemoveSelf,
      verifyVac,
      positiveWithoutComplete: (rotator) => rotator === keys.material.owner,
      validRecipients: roster?.everyone
        ? (set) => {
          if (set.rotator === roster.material.owner) return true;
          const recipients = [roster.material.owner, ...roster.grants.keys()].filter((member) =>
            member !== set.rotator && !refoundAuthority(roster, PERM.BAN, member)(set.rotator)
          );
          return recipients.every((member) =>
            !!findBlob(set, rekeyLocator(set.rotator, member, ROOT_SCOPE_HEX, set.newEpoch))
          );
        }
        : undefined,
    },
    rekeyEvents,
    isAuthorized,
    self,
    signer,
  );
  const complete = new Map<string, ValidatedRekeyCandidate>();
  for (const candidate of scoped.kind === "removed" ? [] : scoped.candidates ?? []) {
    const id = JSON.stringify([
      candidate.candidateId,
      bytesToHex(candidate.key),
      candidate.base?.control_pk ? bytesToHex(candidate.base.control_pk) : undefined,
    ]);
    const old = complete.get(id);
    complete.set(id, {
      ...(old?.base?.control_root ? old : candidate),
      ...(old?.sever || candidate.sever ? { sever: true } : {}),
    });
  }
  const evidence = [...complete.values()]
    .filter((candidate) => candidate.candidateId !== "held").map((candidate): HeldRootEntry => ({
      epoch: keys.material.root_epoch + 1,
      key: bytesToHex(candidate.key),
      refounder: candidate.rotator,
      prev_root: keys.material.community_root,
      candidate_id: candidate.candidateId,
      ...(candidate.sever ? { sever: true } : {}),
      ...(candidate.vac ? { vac: candidate.vac } : {}),
      ...(candidate.base!.control_pk ? { control_pk: bytesToHex(candidate.base!.control_pk) } : {}),
      ...(candidate.base!.control_root ? { control_root: bytesToHex(candidate.base!.control_root) } : {}),
    }));
  const withEvidence = (records: HeldRootEntry[]): ConcordKeys => ({
    ...keys,
    material: {
      ...keys.material,
      held_roots: [
        ...(keys.material.held_roots ?? []).filter((old) =>
          !records.some((entry) =>
            entry.candidate_id === old.candidate_id && entry.control_pk === old.control_pk && entry.key === old.key
          )
        ),
        ...records,
      ],
    },
  });
  if (scoped.kind === "adopt") {
    const losing = evidence.filter((candidate) =>
      candidate.key !== bytesToHex(scoped.newKey) ||
      candidate.control_pk !== (scoped.base?.control_pk ? bytesToHex(scoped.base.control_pk) : undefined)
    );
    let material = rollForwardMaterial(
      withEvidence(losing),
      scoped.newKey,
      scoped.epoch,
      scoped.rotator,
      scoped.base?.control_pk
        ? {
          control_pk: bytesToHex(scoped.base.control_pk),
          ...(scoped.base.control_root ? { control_root: bytesToHex(scoped.base.control_root) } : {}),
        }
        : undefined,
      scoped.publishedAt,
    );
    // CORD-06 §3: only the accepted candidate advances account policy.
    const lastSever = Math.max(
      lastSeverEpoch(keys.material),
      heldNext && sameIdentity(heldNext) ? lastSeverEpoch(heldNext) : 0,
      scoped.sever ? scoped.epoch : 0,
    );
    if (lastSever) material = { ...material, last_sever_epoch: lastSever };
    if (
      heldNext && sameIdentity(heldNext) && heldNext.community_root === material.community_root &&
      heldNext.control_pk === material.control_pk
    ) {
      // Matching enrichment preserves the held epoch's original attribution,
      // including absence on pre-field history, rather than inventing a minter.
      const { refounder: _selectedActor, ...rest } = material;
      material = { ...rest, ...(heldNext.refounder !== undefined ? { refounder: heldNext.refounder } : {}) };
    }
    return {
      kind: "adopt",
      next: deriveConcordKeys(material, channels, keys),
      rotator: scoped.rotator,
      epoch: scoped.epoch,
      ...(scoped.diagnostics ? { diagnostics: scoped.diagnostics } : {}),
    };
  }
  if (scoped.kind === "removed") {
    return { kind: "removed", epoch: scoped.epoch, ...(scoped.diagnostics ? { diagnostics: scoped.diagnostics } : {}) };
  }
  return {
    kind: "none",
    ...(evidence.length ? { retainedMaterial: withEvidence(evidence).material } : {}),
    ...(scoped.diagnostics ? { diagnostics: scoped.diagnostics } : {}),
  };
}

//
// A Private Channel is a sub-community: independently keyed (unrelated to the
// community_root, CORD-03) at its OWN epoch, so it can be rekeyed alone. The
// scope-generic wire codec + convergence machinery (rekey.ts) are shared with
// the root Refounding via `readRekeyScoped`; only the held key/epoch and the
// listen address differ.

/** The held key + scope a rekey read is evaluated against. */
interface ScopedHeld {
  /** Complete base candidates revalidated by the base reader. */
  retained?: ValidatedRekeyCandidate[];
  /** Lowercased 32-byte scope id hex: `ROOT_SCOPE_HEX` or the channel id. */
  scopeIdHex: string;
  /** The scope id bytes (zeros for root, channel id for a channel). */
  scopeId: Uint8Array;
  /** The epoch of the key we currently hold for this scope. */
  heldEpoch: number;
  /** The key we currently hold for this scope. */
  heldKey: Uint8Array;
  /** Present only for base-form validation (CORD-06 §1; CORD-02 §5). */
  communityId?: Uint8Array;
  /** CORD-06 §2: an authorized owner delivery may advance on its opening chunk alone. */
  positiveWithoutComplete?: (rotator: string) => boolean;
  /**
   * Whether `rotator` is authorized to remove US specifically (CORD-04: holds the
   * bit AND strictly outranks us). Gates ONLY the `removed` outcome, never
   * adoption — so a lower-ranked manager can't sever a higher-ranked member by
   * rotating them out, but legitimate convergence among peers is unaffected.
   * REQUIRED to honor a removal: CORD-06 §3 requires the outrank check "in both"
   * the root and channel paths, so an omitted predicate fails closed — a removal
   * is denied, not permitted, when this is absent.
   */
  canRemoveSelf?: (rotator: string) => boolean;
  /**
   * vac verification against the folded Roster (CORD-04 D-08/D-12) — the
   * receive-side sibling of `canRemoveSelf`, gating whether a rotator is
   * honored AT ALL (both adopt and removed), independent of the `isAuthorized`
   * roster-bit check already applied above. Built by {@link vacVerifier}. When
   * ABSENT, no vac gating happens (opt-in, unlike `canRemoveSelf`'s
   * fail-closed-on-absence) — every real call site supplies one; tests may omit
   * it.
   */
  verifyVac?: (
    rotator: string,
    vac: [string, string, string] | undefined,
  ) => boolean | RotationAuthorityOutcome;
  validRecipients?: (set: RekeyRotationSet) => boolean;
}

type ScopedRekeyOutcome =
  | {
    kind: "adopt";
    newKey: Uint8Array;
    base?: BaseRekeyMaterial;
    rotator: string;
    epoch: number;
    publishedAt?: number;
    sever?: boolean;
    diagnostics?: RekeyCandidateDiagnostic[];
    candidates?: ValidatedRekeyCandidate[];
  }
  | { kind: "removed"; epoch: number; diagnostics?: RekeyCandidateDiagnostic[] }
  | { kind: "none"; diagnostics?: RekeyCandidateDiagnostic[]; candidates?: ValidatedRekeyCandidate[] };

interface ValidatedRekeyCandidate {
  sever?: boolean;
  key: Uint8Array;
  base?: BaseRekeyMaterial;
  rotator: string;
  candidateId: string;
  vac?: [string, string, string];
  /** Unix seconds the rotation was published (its newest chunk's `ms`): the retired epoch's read cutoff. */
  publishedAt?: number;
}

/** Convert a signed CORD-02 §4 chunk timestamp to the history filter's inclusive Unix second. */
function rekeyPublicationSecond(ms: number): number | undefined {
  return Number.isSafeInteger(ms) && ms > 0 ? Math.floor(ms / 1000) : undefined;
}

/**
 * Resolve authorized, continuous next-epoch rotations (CORD-06 §2/§3).
 * The lowest decryptable key wins only when no opaque competitor prevents ranking.
 * A decrypt failure is keep-evidence: defer, never infer removal. With no
 * decryptable candidates, genuine no-blob exclusion requires `canRemoveSelf`.
 * Requires `signer.nip44`.
 */
async function readRekeyScoped(
  held: ScopedHeld,
  rekeyEvents: Iterable<DecodedEvent>,
  isAuthorized: (rotator: string) => boolean,
  self: string,
  signer: ISigner,
): Promise<ScopedRekeyOutcome> {
  const heldEpoch = BigInt(held.heldEpoch);
  const diagnostics: RekeyCandidateDiagnostic[] = [];
  const parsed = [...rekeyEvents].flatMap((event) => {
    const result = parseRekeyResult(event);
    if (result.kind === "parsed") {
      return result.value.scopeIdHex === held.scopeIdHex && result.value.newEpoch === heldEpoch + 1n
        ? [result.value]
        : [];
    }
    diagnostics.push({ candidateId: event.wrapId, status: "rejected", reason: "malformed" });
    return [];
  });
  // Positive owner openings are evaluated by signed generation. Rows can
  // share a chunk index: retain the full set of their recipient blobs.
  const signedGenerations = new Map<number, typeof parsed>();
  const ordinary = parsed.filter((chunk) => {
    if (!held.positiveWithoutComplete?.(chunk.rotator)) return true;
    let generation = signedGenerations.get(chunk.ms);
    if (!generation) signedGenerations.set(chunk.ms, generation = []);
    generation.push(chunk);
    return false;
  });
  const rotations: { set: RekeyRotationSet; signed?: typeof parsed }[] = [];
  for (
    const { set, signed } of [
      ...groupRotations(ordinary).map((set) => ({ set, signed: undefined })),
      ...[...signedGenerations.values()].flatMap((signed) => groupRotations(signed).map((set) => ({ set, signed }))),
    ]
  ) {
    if (!isAuthorized(set.rotator)) {
      diagnostics.push({ candidateId: set.candidateId, status: "rejected", reason: "unauthorized" });
      continue;
    }
    if (!set.consistent) {
      diagnostics.push({ candidateId: set.candidateId, status: "parked", reason: "inconsistent" });
      continue;
    }
    if (!set.complete && !held.positiveWithoutComplete?.(set.rotator)) {
      diagnostics.push({ candidateId: set.candidateId, status: "parked", reason: "incomplete" });
      continue;
    }
    if (held.validRecipients && !held.validRecipients(set)) {
      diagnostics.push({ candidateId: set.candidateId, status: "rejected", reason: "unauthorized" });
      continue;
    }
    const continuity = checkContinuity(set, heldEpoch, held.heldKey);
    if (!continuity.ok) {
      diagnostics.push({
        candidateId: set.candidateId,
        status: continuity.reason === "gap" ? "parked" : "rejected",
        reason: continuity.reason === "gap" ? "continuity-gap" : "continuity-fork",
      });
      continue;
    }
    const authority = held.verifyVac?.(set.rotator, set.vac);
    if (authority === false) {
      diagnostics.push({ candidateId: set.candidateId, status: "rejected", reason: "unauthorized" });
      continue;
    }
    if (authority !== undefined && authority !== true && authority.kind !== "eligible") {
      let reason: RekeyDiagnosticReason;
      if (authority.kind === "unauthorized") reason = "unauthorized";
      else if (authority.kind === "malformed") reason = "owner-citation";
      else if (authority.kind === "rejected") reason = authority.reason;
      else reason = authority.citation.kind === "missing" ? "citation-missing" : "citation-mismatch";
      diagnostics.push({
        candidateId: set.candidateId,
        status: authority.kind === "parked" ? "parked" : "rejected",
        reason,
      });
      continue;
    }
    rotations.push({ set, signed });
  }
  // CORD-06 §3: owner timestamp generations split blob decoding, not rotation
  // identity. A valid mark on any authenticated generation survives retries.
  const severed = new Set([
    ...rotations.filter(({ set }) => set.sever).map(({ set }) => set.candidateId),
    ...(held.retained ?? []).filter((candidate) => candidate.sever && candidate.candidateId !== "held")
      .map((candidate) => candidate.candidateId),
  ]);
  for (const { set } of rotations) if (severed.has(set.candidateId)) set.sever = true;
  const withDiagnostics = <T extends object>(outcome: T): T & { diagnostics?: RekeyCandidateDiagnostic[] } => {
    const unique = [
      ...new Map(
        diagnostics.map((
          diagnostic,
        ) => [JSON.stringify([diagnostic.candidateId, diagnostic.status, diagnostic.reason]), diagnostic]),
      ).values(),
    ].slice(0, 128);
    return unique.length ? { ...outcome, diagnostics: unique } : outcome;
  };
  if (rotations.length === 0 && !held.retained?.length) return withDiagnostics({ kind: "none" as const });

  const targetEpoch = held.heldEpoch + 1;
  const decryptable: ValidatedRekeyCandidate[] = [...(held.retained ?? [])];
  const noBlobRotators: string[] = []; // genuinely excluded from these sets — removal candidates
  let decryptThrew = false; // a blob at OUR locator decrypted-threw: positive keep-evidence, defer removal (D-06)

  for (const { set, signed } of rotations) {
    const locator = rekeyLocator(set.rotator, self, held.scopeIdHex, set.newEpoch);
    const sightings = signed &&
      new Set(
        signed.flatMap((chunk) =>
          chunk.rotator === set.rotator && chunk.prevCommit === set.prevCommit
            ? chunk.blobs.filter((blob) => blob.locator === locator).map((blob) => blob.wrapped)
            : []
        ),
      );
    if (sightings && sightings.size > 1) {
      decryptThrew = true;
      diagnostics.push({ candidateId: set.candidateId, status: "parked", reason: "inconsistent" });
      continue;
    }
    const cipher = sightings ? sightings.values().next().value : findBlob(set, locator)?.wrapped;
    if (!cipher) {
      // CORD-06 §2: a single opening can advance an authorized holder, but
      // no absence verdict exists before the full chunk set is present.
      if (!set.complete) {
        diagnostics.push({ candidateId: set.candidateId, status: "parked", reason: "incomplete" });
        continue;
      }
      // No blob for us anywhere in this complete authorized+continuity set: a
      // competing fork we cannot rank, and — if it turns out to be the only
      // kind of set in play — the classic removal case.
      noBlobRotators.push(set.rotator);
      continue;
    }
    let plain: string;
    try {
      plain = await signer.nip44!.decrypt(set.rotator, cipher);
    } catch {
      // A signer rejection is opaque keep-evidence, never absence (CORD-06 §2).
      decryptThrew = true;
      diagnostics.push({ candidateId: set.candidateId, status: "parked", reason: "decrypt-failed" });
      continue;
    }
    try {
      const bytes = base64ToBytes(plain);
      if (bytesToBase64(bytes) !== plain) throw new Error("noncanonical wrapped key encoding");
      const base = held.communityId ? decodeBaseWrappedKey(bytes, set.newEpoch, held.communityId) : undefined;
      const newKey = base ? base.community_root : decodeWrappedKey(bytes, held.scopeId, set.newEpoch);
      const publishedAt = rekeyPublicationSecond(Math.max(...[...set.chunks.values()].map((chunk) => chunk.ms)));
      decryptable.push({
        key: newKey,
        ...(base ? { base } : {}),
        rotator: set.rotator,
        candidateId: set.candidateId,
        ...(set.sever ? { sever: true } : {}),
        ...(set.vac ? { vac: set.vac } : {}),
        ...(publishedAt !== undefined ? { publishedAt } : {}),
      });
    } catch {
      // Successfully opened but invalid plaintext is deterministic rejection
      // (CORD-06 §1). It supplies neither an opaque competitor nor removal.
      diagnostics.push({ candidateId: set.candidateId, status: "rejected", reason: "malformed" });
    }
  }

  if (decryptable.length > 0) {
    for (const candidate of decryptable) {
      if (rotations.some(({ set }) => set.sever && set.rotator === candidate.rotator)) candidate.sever = true;
    }
    let winner = decryptable[0];
    for (const candidate of decryptable.slice(1)) {
      if (lowerKeyWins(winner.key, candidate.key) === candidate.key) winner = candidate;
    }
    if (held.communityId) {
      const lowest = decryptable.filter((candidate) => bytesToHex(candidate.key) === bytesToHex(winner.key));
      const controlPk = (candidate: ValidatedRekeyCandidate): string =>
        candidate.base!.control_pk
          ? bytesToHex(candidate.base!.control_pk)
          : controlGroupKey(candidate.key, held.communityId!, targetEpoch).pk;
      // CORD-06 §3 orders read roots only. Where one lowest root arrives with two control addresses, take the lowest
      // address so every reader lands on one, rather than parking and stranding the member on the old epoch while
      // Armada members move on.
      const pks = [...new Set(lowest.map(controlPk))].sort();
      const paired = lowest.filter((candidate) => controlPk(candidate) === pks[0]);
      if (pks.length > 1) {
        for (const candidate of lowest) {
          if (paired.includes(candidate)) continue;
          diagnostics.push({
            candidateId: candidate.candidateId,
            status: "rejected",
            reason: "paired-control-conflict",
          });
        }
      }
      // A validated full record enriches only its exact matching coordinate.
      winner = paired.find((candidate) => candidate.base!.control_root !== undefined) ?? paired[0];
      if (paired.some((candidate) => candidate.sever)) winner = { ...winner, sever: true };
    }
    // A signer that failed to open our own blob may be hiding a lower key meant for us, so wait for it to recover. A
    // competing rotation that simply has no blob for us cannot be ours to adopt: like Armada, take the lowest root we
    // can read rather than staying on the old epoch.
    if (decryptThrew) return withDiagnostics({ kind: "none" as const, candidates: decryptable });
    return withDiagnostics({
      kind: "adopt" as const,
      newKey: winner.key,
      ...(winner.base ? { base: winner.base } : {}),
      rotator: winner.rotator,
      ...(winner.sever ? { sever: true } : {}),
      epoch: targetEpoch,
      ...(winner.publishedAt !== undefined ? { publishedAt: winner.publishedAt } : {}),
      candidates: decryptable,
    });
  }

  // No decryptable candidate at all. A decrypt-throw at our own locator is
  // positive evidence we WERE a recipient somewhere (D-06), undetermined but
  // never absence — so defer even when a competing no-blob removal set also
  // exists: transient keep-evidence outranks an unproven removal, and the
  // down-only re-read spine revisits this epoch once the signer recovers.
  if (decryptThrew) return withDiagnostics({ kind: "none" as const });
  // Only a genuine no-blob set can honor removal, and only from a rotator
  // authorized to remove US (CORD-04). An absent/false predicate denies the
  // removal (fail-closed): we keep our current key either way.
  for (const rotator of noBlobRotators) {
    if (held.canRemoveSelf?.(rotator) === true) {
      return withDiagnostics({ kind: "removed" as const, epoch: targetEpoch });
    }
  }
  return withDiagnostics({ kind: "none" as const });
}

/** The outcome of folding a channel's rekey blobs at its next-epoch address. */
export type ChannelRekeyOutcome =
  | { kind: "adopt"; next: ChannelKey; rotator: string; epoch: number; diagnostics?: RekeyCandidateDiagnostic[] }
  | { kind: "removed"; epoch: number; diagnostics?: RekeyCandidateDiagnostic[] }
  | { kind: "none"; diagnostics?: RekeyCandidateDiagnostic[] };

/**
 * Roll a single {@link ChannelKey} forward to a new key/epoch, retaining the
 * prior key in `held` (newest-first) so messages under prior channel epochs
 * still decode. Pure; the input is unchanged. Analog of {@link rollForward}.
 *
 * @param retiredAt - The verified rotation's publication time in Unix seconds, inclusive for prior-epoch rumors.
 */
export function rollForwardChannel(
  channel: ChannelKey,
  newKey: string,
  newEpoch: number,
  retiredAt?: number,
): ChannelKey {
  const held = channel.held ?? [];
  const sameCoordinate = (entry: HeldKeyEntry) => entry.epoch === channel.epoch && entry.key === channel.key;
  const cutoff = Number.isSafeInteger(retiredAt)
    ? retiredAt
    : held.find((entry) => sameCoordinate(entry) && Number.isSafeInteger(entry.retired_at))?.retired_at;
  return {
    ...channel,
    key: newKey,
    epoch: newEpoch,
    held: [
      { epoch: channel.epoch, key: channel.key, ...(cutoff !== undefined ? { retired_at: cutoff } : {}) },
      ...held.filter((entry) => !sameCoordinate(entry)),
    ],
  };
}

/** Every stream address a Private Channel holder listens on: its message plane at
 *  the current + held epochs, plus the next-epoch channel-rekey address(es). */
export interface ChannelKeys {
  /** The channel's 32-byte id, hex. */
  channelId: string;
  /** The channel's OWN current epoch, independent of the community root epoch —
   *  so a Refounding does not move it (CORD-03). */
  epoch: number;
  /** Current-epoch channel message-plane key. */
  current: GroupKey;
  /** Prior-epoch message-plane keys (held), so old messages still decode. */
  held: Array<{
    epoch: number;
    key: GroupKey;
    /** Inclusive Unix-second cutoff for rumors on this retired plane, when known. */
    retiredAt?: number;
  }>;
  /** The next channel-epoch's rekey listen address, derived once per community
   *  root we hold — the current root (a standalone Rekey) and each held root (a
   *  Refounding-bundled channel rekey is sealed under the PRIOR root, CORD-06 §3). */
  nextRekey: Array<{ key: GroupKey; epoch: number }>;
  /** Decrypt-side lookup: stream pubkey → plane info (message planes + rekey addresses). */
  planes: Map<string, PlaneInfo>;
}

/**
 * Derive every stream address a holder of `channel` listens on, given the
 * community `material` (for the root(s) the channel-rekey address keys on). The
 * message plane derives from the channel's OWN secret/epoch — independent of the
 * community root — so it is stable across Refoundings.
 */
function channelMessageKeys(channel: ChannelKey): { current: GroupKey; held: ChannelKeys["held"] } {
  const channelId = hexToBytes(channel.id);
  // Channel message keys depend only on `channel`; non-enumerable caches do not
  // survive rotation spreads. Root-dependent rekey addresses stay per-call.
  return getOrComputeCachedValue(channel, ChannelPlaneKeysSymbol, () => {
    const held = new Map<string, ChannelKeys["held"][number]>();
    for (const h of channel.held ?? []) {
      const id = `${h.epoch}:${h.key}`;
      const previous = held.get(id);
      const retiredAt = Number.isSafeInteger(h.retired_at) ? h.retired_at : undefined;
      // Saved duplicates must not replace an established cutoff. A known cutoff
      // may enrich a legacy copy, but competing cutoff values are not compared here.
      if (previous && (previous.retiredAt !== undefined || retiredAt === undefined)) continue;
      try {
        held.set(id, {
          epoch: h.epoch,
          key: previous?.key ?? channelGroupKey(hexToBytes(h.key), channelId, h.epoch),
          ...(retiredAt !== undefined ? { retiredAt } : {}),
        });
      } catch { /* Invalid historical descriptors cannot interrupt current reads. */ }
    }
    return {
      current: channelGroupKey(hexToBytes(channel.key), channelId, channel.epoch),
      held: [...held.values()],
    };
  });
}

/** Derive a Private Channel's current and retained chat routes plus its next rekey addresses. */
export function deriveChannelKeys(material: JoinMaterial, channel: ChannelKey): ChannelKeys {
  const channelId = hexToBytes(channel.id);
  const { current, held } = channelMessageKeys(channel);
  const newEpoch = nextEpochFor(channel.epoch);
  const roots = [material.community_root, ...(material.held_roots ?? []).map((r) => r.key)];
  const seenRoot = new Set<string>();
  const nextRekey = roots
    .filter((r) => (seenRoot.has(r) ? false : (seenRoot.add(r), true)))
    .map((r) => ({ key: channelRekeyGroupKey(hexToBytes(r), channelId, newEpoch), epoch: newEpoch }));

  const planes = new Map<string, PlaneInfo>();
  for (const h of held) {
    planes.set(h.key.pk, {
      type: "channel",
      convKey: h.key.convKey,
      channelId: channel.id,
      epoch: h.epoch,
      privateChannel: true,
      ...(h.retiredAt !== undefined ? { retiredAt: h.retiredAt } : {}),
    });
  }
  planes.set(current.pk, {
    type: "channel",
    convKey: current.convKey,
    channelId: channel.id,
    epoch: channel.epoch,
    privateChannel: true,
  });
  for (const rk of nextRekey) {
    planes.set(rk.key.pk, { type: "rekey", convKey: rk.key.convKey, channelId: channel.id, epoch: newEpoch });
  }

  return { channelId: channel.id, epoch: channel.epoch, current, held, nextRekey, planes };
}

/**
 * Build a channel-scoped Rekey (CORD-06): mint a fresh channel key at the next
 * channel epoch and deliver it to `recipients` as per-recipient channel-scoped
 * blobs at the channel-rekey address. Sealed under `priorRoot` (default: the
 * current community_root — a standalone Rekey; a Refounding passes the prior root
 * so the blob is openable on either base fork, CORD-06 §3). No compaction: a
 * channel is just chat, so prior messages stay readable under the held key.
 * Returns the wraps + the rolled-forward channel key. Requires a NIP-44 signer.
 */
export async function buildChannelRekey(
  material: JoinMaterial,
  channel: ChannelKey,
  signer: ISigner,
  opts: {
    recipients: string[];
    self: string;
    newKey?: Uint8Array;
    priorRoot?: string;
    /** The rotator's own Grant citation (CORD-04 `vac`, D-08) — omitted for the owner. */
    vac?: [string, string, string];
    /** Throws when bundled or standalone preparation becomes stale. */
    assertCurrent?: () => void;
  },
): Promise<{ rekeyWraps: NostrEvent[]; next: ChannelKey; newEpoch: number; rekeyKey: GroupKey }> {
  if (!signer.nip44) throw new Error("this signer can't rotate keys (NIP-44 unsupported)");
  signer = guardedSigner(signer, opts.self, opts.assertCurrent);
  const channelId = hexToBytes(channel.id);
  const oldEpoch = channel.epoch;
  const newEpoch = nextEpochFor(oldEpoch);
  const newKey = opts.newKey ?? generateSecretKey();
  const prevCommit = bytesToHex(epochKeyCommitment(oldEpoch, hexToBytes(channel.key)));

  const plain = bytesToBase64(encodeWrappedKey(channelId, BigInt(newEpoch), newKey));
  const blobs = [];
  for (const pk of new Set(opts.recipients)) {
    const wrapped = await signer.nip44!.encrypt(pk, plain);
    blobs.push({ locator: rekeyLocator(opts.self, pk, channel.id, BigInt(newEpoch)), wrapped });
  }

  const rekeyAddr = channelRekeyGroupKey(hexToBytes(opts.priorRoot ?? material.community_root), channelId, newEpoch);
  const rekeyWraps: NostrEvent[] = [];
  let publishedMs = -Infinity;
  for (
    const rumor of buildRekeyRumors(
      {
        scope: { kind: "channel", channelId },
        newEpoch: BigInt(newEpoch),
        prevEpoch: BigInt(oldEpoch),
        prevCommit,
        vac: opts.vac,
      },
      blobs,
    )
  ) {
    const chunk = await toRumor(signer)(await rumor);
    publishedMs = Math.max(publishedMs, rumorMs(chunk));
    const seal = await sealRumor(rekeyAddr.convKey, signer)(chunk);
    rekeyWraps.push(await wrapSeal(rekeyAddr.sk, rekeyAddr.convKey)(seal));
  }

  return {
    rekeyWraps,
    next: rollForwardChannel(channel, bytesToHex(newKey), newEpoch, rekeyPublicationSecond(publishedMs)),
    newEpoch,
    // The exact address every wrap above was finalized under (`wrapSeal(rekeyAddr.sk, ...)`).
    // A caller that must NIP-42-authenticate these wraps MUST register this value, not
    // recompute the address from `material` after this call — `material` (and therefore a
    // recomputed address) can roll forward mid-await if a concurrent Refounding is adopted,
    // desyncing the registration from what the wraps actually carry (WR-01).
    rekeyKey: rekeyAddr,
  };
}

/**
 * Fold a channel's rekey blobs (CORD-06): a complete, AUTHORIZED,
 * continuity-checked channel rotation carrying our blob means adopt the new
 * channel key; a complete rotation with no blob for us means we've been removed
 * from the channel. Authority is `MANAGE_CHANNELS` + outranking the targets (the
 * caller's predicate), never key possession. Requires a NIP-44 signer.
 */
export async function readChannelRekey(
  channel: ChannelKey,
  rekeyEvents: Iterable<DecodedEvent>,
  isAuthorized: (rotator: string) => boolean,
  self: string,
  signer: ISigner,
  canRemoveSelf?: (rotator: string) => boolean,
  verifyVac?: (
    rotator: string,
    vac: [string, string, string] | undefined,
  ) => boolean | RotationAuthorityOutcome,
): Promise<ChannelRekeyOutcome> {
  if (!signer.nip44) return { kind: "none" };
  const scoped = await readRekeyScoped(
    {
      scopeIdHex: channel.id.toLowerCase(),
      scopeId: hexToBytes(channel.id),
      heldEpoch: channel.epoch,
      heldKey: hexToBytes(channel.key),
      canRemoveSelf,
      verifyVac,
    },
    rekeyEvents,
    isAuthorized,
    self,
    signer,
  );
  if (scoped.kind === "adopt") {
    return {
      kind: "adopt",
      next: rollForwardChannel(channel, bytesToHex(scoped.newKey), scoped.epoch, scoped.publishedAt),
      rotator: scoped.rotator,
      epoch: scoped.epoch,
      ...(scoped.diagnostics ? { diagnostics: scoped.diagnostics } : {}),
    };
  }
  if (scoped.kind === "removed") {
    return { kind: "removed", epoch: scoped.epoch, ...(scoped.diagnostics ? { diagnostics: scoped.diagnostics } : {}) };
  }
  return { kind: "none", ...(scoped.diagnostics ? { diagnostics: scoped.diagnostics } : {}) };
}

/** Default bound on distinct Control pairs whose scope {@link controlPairScope} or address {@link controlPkFor} remembers. */
const CONTROL_PAIR_SCOPE_CACHE = 1024;

/**
 * An opaque cache key covering every input a Control pair derivation depends on (including whether the split fields
 * are present). It is a SHA-256 digest, so a cache keyed by it retains no root secret.
 */
function controlPairDigest(material: ControlKeyMaterial): string {
  return bytesToHex(sha256(utf8ToBytes(JSON.stringify([
    material.community_id,
    material.community_root,
    material.root_epoch,
    "control_pk" in material ? [material.control_pk ?? null] : [],
    "control_root" in material ? [material.control_root ?? null] : [],
  ]))));
}

/** Remember a derived public value per Control pair digest, evicting the least recently used beyond `capacity`. */
function memoizeControlPair(
  derive: (material: ControlKeyMaterial) => string,
  capacity: number,
  cache: Map<string, string>,
): (material: ControlKeyMaterial) => string {
  return (material) => {
    const key = controlPairDigest(material);
    const cached = cache.get(key);
    if (cached !== undefined) {
      cache.delete(key);
      cache.set(key, cached);
      return cached;
    }
    const value = derive(material);
    if (cache.size >= capacity) cache.delete(cache.keys().next().value!);
    cache.set(key, value);
    return value;
  };
}

/**
 * Build a Control address lookup that runs the ECDH behind `controlKeyFor(material).pk` once per distinct pair instead
 * of once per call. Like {@link createControlPairScope} it is keyed by a SHA-256 digest of every input (archive
 * coordinates are rebuilt per read, so object identity cannot key it) and holds only the public address, evicts the
 * least recently used pair beyond `capacity`, and never caches a rejected pair. `addresses` lets a caller own (and
 * inspect) the cache. Never pass the map given to {@link createControlPairScope}: both key by the same pair digest, so
 * a shared map would return a scope as an address (or the reverse); separate caches are what prevent that collision.
 */
export function createControlPk(
  controlPk: (material: ControlKeyMaterial) => string = (material) => controlKeyFor(material).pk,
  capacity: number = CONTROL_PAIR_SCOPE_CACHE,
  addresses: Map<string, string> = new Map(),
): (material: ControlKeyMaterial) => string {
  return memoizeControlPair(controlPk, capacity, addresses);
}

const sharedControlPk = createControlPk();

/** The Control address of `material`'s pair (`controlKeyFor(material).pk`), derived once per distinct pair. */
export function controlPkFor(material: ControlKeyMaterial): string {
  return sharedControlPk(material);
}

/**
 * Build a Control pair scope function that remembers each pair's scope, so the ECDH behind its control address runs
 * once per distinct pair instead of once per call. The cache is keyed by every input the scope depends on (including
 * whether the split fields are present) rather than object identity, because archive coordinates are rebuilt per read;
 * the key is a SHA-256 digest of those inputs, so no root secret is retained. It evicts the least recently used pair
 * beyond `capacity`, and a failing derivation is never cached. `scopes` lets a caller own (and inspect) the cache.
 */
export function createControlPairScope(
  controlPk: (material: ControlKeyMaterial) => string = controlPkFor,
  capacity: number = CONTROL_PAIR_SCOPE_CACHE,
  scopes: Map<string, string> = new Map(),
): (material: ControlKeyMaterial) => string {
  return memoizeControlPair(
    (material) =>
      bytesToHex(sha256(new TextEncoder().encode(JSON.stringify([
        "concord/control-partition/v1",
        material.community_id,
        material.root_epoch,
        material.community_root,
        controlPk(material),
      ])))),
    capacity,
    scopes,
  );
}

const sharedControlPairScope = createControlPairScope();

/** A partition name can identify the complete read/sign pair without exposing its secret. */
export function controlPairScope(material: ControlKeyMaterial): string {
  return sharedControlPairScope(material);
}
