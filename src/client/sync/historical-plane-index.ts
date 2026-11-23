// Pure historical read descriptors (CORD-02 §§3, 5; CORD-06 §3): archived public channel planes with their strictest
// accepted retirement and conversion bounds, and the channel cutoffs reconstructed from held roots. Every function
// reads only the committed material and Control state it is given.
import { canonicalJson } from "../../helpers/community-list.ts";
import { controlKeyFor, type GroupKey } from "../../helpers/crypto.ts";
import { deriveChannelKeys, deriveConcordKeys, type PlaneInfo } from "../../helpers/keys.ts";
import type { CommunityState, JoinMaterial } from "../../types.ts";
import { archiveChannelPlane, archiveCoordinate, archiveMaterial } from "./historical.ts";
import { historyDigest } from "./history-proof.ts";

/** A retained prior root of committed material. */
export type HeldRoot = NonNullable<JoinMaterial["held_roots"]>[number];
/** Channel definitions, current or recovered from an archived Control plane. */
export type Channels = CommunityState["channels"];

/**
 * @param material The committed material.
 * @returns Its held roots at or before its epoch, newest first.
 */
export function sortedRoots(material: JoinMaterial): HeldRoot[] {
  return [...material.held_roots ?? []].filter((root) => root.epoch <= material.root_epoch)
    .sort((a, b) => b.epoch - a.epoch);
}

/**
 * The retired public roots of `material` whose Control pair is unambiguous. An ambiguous or tentative Control pair
 * cannot tighten a public plane's retirement bound.
 *
 * @param material The committed material.
 * @returns Its retired roots with an unambiguous Control pair, newest first.
 */
export function retiredPublicRoots(material: JoinMaterial): HeldRoot[] {
  const groups = new Map<string, HeldRoot[]>();
  for (const held of sortedRoots(material)) {
    if (held.candidate_id !== undefined) continue;
    const id = canonicalJson([held.epoch, held.key]);
    let group = groups.get(id);
    if (!group) groups.set(id, group = []);
    group.push(held);
  }
  const retired: HeldRoot[] = [];
  for (const group of groups.values()) {
    try {
      const pairs = new Set(group.map((root) => controlKeyFor(archiveMaterial(material, root)).pk));
      if (pairs.size === 1) retired.push(...group.filter((root) => Number.isSafeInteger(root.retired_at)));
    } catch { /* A malformed/conflicting pair cannot tighten an irreversible fence. */ }
  }
  return retired;
}

/**
 * @param root A held root.
 * @returns Its identity inputs, for selector digests.
 */
export function archiveInput(root: HeldRoot): unknown[] {
  return [
    root.epoch,
    root.key,
    root.control_pk,
    root.control_root,
    root.prev_root,
    root.refounder,
    root.retired_at,
    root.candidate_id,
  ];
}

/** Historical public channel read descriptors and the stream keys that read them. */
export interface HistoricalPlaneIndex {
  planes: Map<string, PlaneInfo>;
  signers: GroupKey[];
}

/**
 * Read descriptors include the strictest accepted archival retirement and conversion bounds.
 * @param material The committed material.
 * @param channels Today's Control channels.
 * @param archives Channel definitions recovered per archived root coordinate.
 * @returns The historical planes, keyed by stream address, and their stream keys.
 */
export function historicalPlaneIndex(
  material: JoinMaterial,
  channels: Channels,
  archives: ReadonlyMap<string, Channels>,
): HistoricalPlaneIndex {
  const planes = new Map<string, PlaneInfo>();
  const signers: GroupKey[] = [];
  const fallback = channels.filter((channel) => !channel.private);
  const converted = new Map(
    channels.filter((channel) => channel.private && Number.isSafeInteger(channel.public_until))
      .map((channel) => [channel.channel_id, channel]),
  );
  const retired = new Map<string, number>();
  for (const root of retiredPublicRoots(material)) {
    const coordinate = canonicalJson([root.epoch, root.key]);
    retired.set(coordinate, Math.min(retired.get(coordinate) ?? Infinity, root.retired_at!));
  }
  const roots = sortedRoots(material);
  if (converted.size) {
    roots.push({
      key: material.community_root,
      epoch: material.root_epoch,
      control_pk: material.control_pk,
      control_root: material.control_root,
    });
  }
  for (const root of roots) {
    try {
      const definitions = new Map(fallback.map((channel) => [channel.channel_id, channel]));
      for (const [id, channel] of converted) definitions.set(id, { ...channel, private: false });
      for (const channel of archives.get(archiveCoordinate(root)) ?? []) {
        definitions.set(channel.channel_id, channel);
      }
      const keys = deriveConcordKeys(archiveMaterial(material, root), [...definitions.values()]);
      for (const [id, key] of keys.channels) {
        if (root.epoch === material.root_epoch && !converted.has(id)) continue;
        const plane = archiveChannelPlane(keys, key.pk, retired.get(canonicalJson([root.epoch, root.key])))!;
        const cutoff = converted.get(id)?.public_until;
        if (typeof cutoff === "number") plane.beforeMs = cutoff;
        const old = planes.get(key.pk);
        if ((old?.retiredAt ?? Infinity) < (plane.retiredAt ?? Infinity)) continue;
        planes.set(key.pk, plane);
        signers.push(key);
      }
    } catch { /* Malformed archive reads must not block the accepted tip. */ }
  }
  return { planes, signers };
}

/**
 * Reconstruct historical cutoff descriptors even for channels deleted from today's Control.
 * @param id The channel id.
 * @param material The committed material.
 * @returns The channel's retired planes, keyed by stream address.
 */
export function channelCutoffs(id: string, material: JoinMaterial): Map<string, PlaneInfo> {
  const planes = new Map<string, PlaneInfo>();
  for (const held of retiredPublicRoots(material)) {
    try {
      const keys = deriveConcordKeys(archiveMaterial(material, held), [{ channel_id: id, name: "", private: false }]);
      const author = keys.channels.get(id)?.pk;
      if (!author) continue;
      const plane = archiveChannelPlane(keys, author, held.retired_at)!;
      if ((planes.get(author)?.retiredAt ?? Infinity) > plane.retiredAt!) planes.set(author, plane);
    } catch { /* Malformed records do not create a cutoff. */ }
  }
  const key = material.channels.find((key) => key.id === id);
  if (key) {
    try {
      for (const [author, plane] of deriveChannelKeys(material, key).planes) {
        if (plane.type === "channel" && plane.retiredAt !== undefined) planes.set(author, plane);
      }
    } catch { /* Malformed records do not create a cutoff. */ }
  }
  return planes;
}

/**
 * Earliest valid bound for the existing scan/retention owner.
 * @param material The committed material.
 * @returns The earliest retirement time, if any.
 */
export function earliestChannelCutoff(material: JoinMaterial): number | undefined {
  let earliest = Infinity;
  for (const held of [...retiredPublicRoots(material), ...material.channels.flatMap((key) => key.held ?? [])]) {
    if (Number.isSafeInteger(held.retired_at) && held.retired_at! >= 0) {
      earliest = Math.min(earliest, held.retired_at!);
    }
  }
  return Number.isFinite(earliest) ? earliest : undefined;
}

/**
 * Opaque selector identity, not a source of authority.
 * @param material The committed material.
 * @returns A digest that changes whenever a cutoff could change.
 */
export function channelCutoffRevision(material: JoinMaterial): string {
  return historyDigest(
    [
      ...retiredPublicRoots(material).map(archiveInput),
      ...material.channels.flatMap((channel) =>
        (channel.held ?? []).flatMap((held) =>
          Number.isSafeInteger(held.retired_at) ? [[channel.id, held.epoch, held.key, held.retired_at]] : []
        )
      ),
    ].map(canonicalJson).sort(),
  );
}
