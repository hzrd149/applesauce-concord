import type { ChannelKey, CommunityListCommunity, JoinMaterial, PrivateHistoryRead } from "../types.ts";

/** Read a trusted account snapshot's accepted sever watermark; malformed extensions carry no policy. */
export function lastSeverEpoch(material: { last_sever_epoch?: unknown }): number {
  const epoch = material.last_sever_epoch;
  return typeof epoch === "number" && Number.isSafeInteger(epoch) && epoch > 0 ? epoch : 0;
}

/**
 * CORD-06 §3: fresh material cannot prove that earlier epochs never severed.
 * Until account policy is known, retire links older than the acquired root.
 */
export function inviteRetirementEpoch(material: JoinMaterial): number {
  const epoch = material.last_sever_epoch;
  return typeof epoch === "number" && Number.isSafeInteger(epoch) && epoch >= 0 ? epoch : material.root_epoch;
}

/** A malformed local archive record cannot grant a route or fence a current key. */
export function isPrivateHistoryRead(read: unknown): read is PrivateHistoryRead {
  if (!read || typeof read !== "object") return false;
  const { channel_id, address, conv_key, epoch, retired_at, before_ms } = read as Record<string, unknown>;
  const key = (value: unknown) => typeof value === "string" && /^[a-f0-9]{64}$/.test(value);
  const time = (value: unknown) => typeof value === "number" && value >= 0 && Number.isSafeInteger(value);
  return key(channel_id) && key(address) && key(conv_key) && time(epoch) &&
    (retired_at === undefined || time(retired_at)) && (before_ms === undefined || time(before_ms));
}

/** Lowest usable epoch per channel, based on explicit cuts and locally retired write capabilities. */
export function channelEpochFloors(
  cuts: unknown,
  history?: readonly PrivateHistoryRead[],
): ReadonlyMap<string, number> {
  const floors = new Map<string, number>();
  const record = (id: unknown, epoch: unknown, increment: number) => {
    if (
      typeof id !== "string" || !/^[a-f0-9]{64}$/i.test(id) ||
      typeof epoch !== "number" || !Number.isSafeInteger(epoch) || epoch < 0
    ) return;
    const channel = id.toLowerCase();
    floors.set(channel, Math.max(floors.get(channel) ?? 0, epoch + increment));
  };
  for (const cut of Array.isArray(cuts) ? cuts : []) record(cut?.id, cut?.epoch, 0);
  for (const read of Array.isArray(history) ? history : []) {
    if (isPrivateHistoryRead(read)) record(read.channel_id, read.epoch, 1);
  }
  return floors;
}

/** Drop retired signing material from both active keys and a later key's nested prior inventory. */
export function applyChannelEpochFloors(material: JoinMaterial, floors: ReadonlyMap<string, number>): JoinMaterial {
  if (!material || !floors.size) return material;
  const channels = Array.isArray(material.channels)
    ? material.channels.flatMap((channel: ChannelKey & { priors?: ChannelKey["held"] }) => {
      const floor = floors.get(String(channel?.id).toLowerCase());
      if (floor === undefined) return [channel];
      if (!Number.isSafeInteger(channel.epoch) || channel.epoch < floor) return [];
      const { held, priors, ...rest } = channel;
      const retained = (entries: ChannelKey["held"]) =>
        Array.isArray(entries)
          ? entries.filter((entry) => Number.isSafeInteger(entry?.epoch) && entry.epoch >= floor)
          : [];
      const keepHeld = retained(held);
      const keepPriors = retained(priors);
      return [
        {
          ...rest,
          ...(keepHeld.length ? { held: keepHeld } : {}),
          ...(keepPriors.length ? { priors: keepPriors } : {}),
        },
      ];
    })
    : material.channels;
  const unheld = Array.isArray(material.unheld_channels)
    ? material.unheld_channels.map((channel) => {
      if (!floors.has(String(channel?.id).toLowerCase())) return channel;
      const { key: _key, held: _held, priors: _priors, ...rest } = channel;
      return rest;
    })
    : undefined;
  return { ...material, channels, ...(unheld ? { unheld_channels: unheld } : {}) };
}

/** Drop local-only private history on both sides of the legacy Community List wire boundary. */
export function stripLocalPrivateHistory(entry: CommunityListCommunity): CommunityListCommunity {
  const strip = (material: JoinMaterial): JoinMaterial => {
    if (!material || !Object.hasOwn(material, "private_history")) return material;
    const { private_history: _history, ...rest } = material;
    return rest;
  };
  return !entry ? entry : { ...entry, current: strip(entry.current), seed: strip(entry.seed) };
}

/** Sanitize both wire snapshots before dropping locally retained conversion capabilities. */
export function publicMembershipEntry(entry: CommunityListCommunity): CommunityListCommunity {
  if (!entry) return entry;
  const floors = channelEpochFloors(entry.channel_cuts, entry.current?.private_history);
  return stripLocalPrivateHistory({
    ...entry,
    current: applyChannelEpochFloors(entry.current, floors),
    seed: applyChannelEpochFloors(entry.seed, floors),
  });
}
