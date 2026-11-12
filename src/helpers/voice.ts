// CORD-07 Voice — voice/video channel presence.
import type { Rumor } from "../types.ts";
import { rumorMs } from "./stream.ts";

/** Concord voice presence kind (CORD-07 §4). */
export const VOICE_PRESENCE_KIND = 23313;

/** How often a member in a call re-publishes `joined` (CORD-07 §4). */
export const VOICE_HEARTBEAT_MS = 30_000;

/** A `joined` older than this (three missed heartbeats) counts as absent (CORD-07 §4). */
export const VOICE_STALE_MS = 90_000;

/** One member's presence in a channel call, read from a kind 23313 rumor (CORD-07 §4). */
export interface VoicePresence {
  /** The member. */
  author: string;
  /** Whether the member is in the call. */
  status: "joined" | "left";
  /** The broker-assigned SFU identity the member announces (joined only). */
  identity?: string;
  /** Every identity the member announces, primary first (Armada adds one for a screen-share publisher). */
  identities: string[];
  /** The broker origin the member is on (joined only). */
  broker?: string;
  /** Whether the member's hand is raised (Armada's `["hand", "1"]` extension). */
  hand: boolean;
  /** Millisecond send time (CORD-02 §4). */
  ms: number;
  /** The rumor id, the equal-ms tie-break. */
  rumorId: string;
}

/** Parse a kind 23313 presence rumor, or `undefined` when it is not well-formed presence. Never throws. */
export function parseVoicePresence(rumor: Rumor): VoicePresence | undefined {
  if (!rumor || rumor.kind !== VOICE_PRESENCE_KIND || !Array.isArray(rumor.tags)) return undefined;
  if (rumor.content !== "joined" && rumor.content !== "left") return undefined;
  const status = rumor.content;
  const identities = [
    ...new Set(
      rumor.tags
        .filter((tag) => Array.isArray(tag) && tag[0] === "identity")
        .map((tag) => tag[1])
        .filter((value): value is string => typeof value === "string" && value.length > 0 && value.length <= 128),
    ),
  ].slice(0, 4);
  if (status === "joined" && identities.length === 0) return undefined;
  const broker = rumor.tags.find((tag) => Array.isArray(tag) && tag[0] === "broker")?.[1];
  const joined = status === "joined";
  return {
    author: rumor.pubkey,
    status,
    ...(joined ? { identity: identities[0] } : {}),
    identities: joined ? identities : [],
    ...(joined && typeof broker === "string" && broker.length > 0 && broker.length <= 256 ? { broker } : {}),
    hand: joined && rumor.tags.some((tag) => Array.isArray(tag) && tag[0] === "hand" && tag[1] === "1"),
    ms: rumorMs(rumor),
    rumorId: rumor.id,
  };
}

/**
 * The members currently in a channel's call: per author the latest presence wins (millisecond order, then the lower
 * rumor id), and a `joined` older than {@link VOICE_STALE_MS} counts as absent (CORD-07 §4). Sorted by author.
 */
export function activeVoiceParticipants(rumors: Iterable<Rumor>, nowMs: number = Date.now()): VoicePresence[] {
  const latest = new Map<string, VoicePresence>();
  for (const rumor of rumors) {
    const presence = parseVoicePresence(rumor);
    if (!presence) continue;
    const held = latest.get(presence.author);
    if (!held || presence.ms > held.ms || (presence.ms === held.ms && presence.rumorId < held.rumorId)) {
      latest.set(presence.author, presence);
    }
  }
  return [...latest.values()]
    .filter((presence) => presence.status === "joined" && nowMs - presence.ms <= VOICE_STALE_MS)
    .sort((a, b) => (a.author < b.author ? -1 : a.author > b.author ? 1 : 0));
}
