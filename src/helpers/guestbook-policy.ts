import type { EventTemplate } from "applesauce-core/helpers/event";
import type { CommunityState, DecodedEvent, Rumor } from "../types.ts";
import { PERM } from "../types.ts";
import { refoundAuthority, vacVerifier } from "./permissions.ts";
import { hasMalformedMs } from "./stream.ts";

/** CORD-04 §8: a Guestbook moderation timeout. */
export const TIMEOUT_KIND = 3314;
/** CORD-04 §10: a Community-specific display name. */
export const NICKNAME_KIND = 3315;
/** Timeout dates are seconds; the reader caps any interval to 28 days. */
export const MAX_TIMEOUT_SECONDS: number = 28 * 24 * 60 * 60;

export interface GuestbookTimeout {
  member: string;
  from: number;
  until: number;
  edition: DecodedEvent;
}

export interface GuestbookNickname {
  member: string;
  name: string;
  edition: DecodedEvent;
}

function singleTag(rumor: Rumor, name: string): string | undefined {
  const tags = rumor.tags.filter(([tag]) => tag === name);
  return tags.length === 1 && tags[0].length === 2 ? tags[0][1] : undefined;
}

function pin(rumor: Rumor): [string, string, string] | undefined {
  const pins = rumor.tags.filter(([tag]) => tag === "vac");
  return pins.length === 1 && pins[0].length >= 4 ? [pins[0][1], pins[0][2], pins[0][3]] : undefined;
}

function newer(event: DecodedEvent, prior?: DecodedEvent): boolean {
  return !prior || event.ms > prior.ms || (event.ms === prior.ms && event.rumor.id < prior.rumor.id);
}

/** Fold signed current-epoch activity without treating absence as a moderation verdict (CORD-04 §§8, 10). */
export function foldGuestbookPolicy(
  state: CommunityState,
  events: readonly DecodedEvent[],
  nowMs: number,
): { timeouts: Map<string, GuestbookTimeout>; nicknames: Map<string, GuestbookNickname> } {
  const timeouts = new Map<string, GuestbookTimeout>();
  const nicknames = new Map<string, GuestbookNickname>();
  const owner = state.material.owner;
  const mayTimeout = vacVerifier(state, PERM.MODERATE_MEMBERS);
  const eligible = (event: DecodedEvent): string | undefined => {
    if (
      event.author !== event.rumor.pubkey || state.banlist.has(event.author) ||
      hasMalformedMs(event.rumor) || event.ms > nowMs + 3_600_000
    ) return;
    const member = singleTag(event.rumor, "p");
    return member && /^[0-9a-f]{64}$/i.test(member) ? member.toLowerCase() : undefined;
  };
  for (const event of events) {
    if (event.rumor.kind !== TIMEOUT_KIND || !state.everyone || event.rumor.content !== "") continue;
    const member = eligible(event);
    if (
      !member || member === owner || !newer(event, timeouts.get(member)?.edition) ||
      !mayTimeout(event.author, pin(event.rumor), member)
    ) continue;
    const raw = singleTag(event.rumor, "until");
    if (!raw || !/^[0-9]+$/.test(raw)) continue;
    const significant = raw.replace(/^0+(?=[0-9])/, "");
    if (significant.length > 20 || BigInt(significant) > (1n << 64n) - 1n) continue;
    const from = Math.floor(event.ms / 1000);
    timeouts.set(member, {
      member,
      from,
      until: Math.min(Number(significant), from + MAX_TIMEOUT_SECONDS),
      edition: event,
    });
  }
  const mayRename = vacVerifier(state, PERM.MANAGE_NICKNAMES);
  for (const event of events) {
    if (event.rumor.kind !== NICKNAME_KIND || /\p{Cc}/u.test(event.rumor.content)) continue;
    const member = eligible(event);
    if (!member || !newer(event, nicknames.get(member)?.edition)) continue;
    if (member === event.author) {
      if (state.everyone && !refoundAuthority(state, PERM.CHANGE_NICKNAME)(member)) continue;
    } else if (!state.everyone || !mayRename(event.author, pin(event.rumor), member)) continue;
    nicknames.set(member, { member, name: [...event.rumor.content].slice(0, 32).join(""), edition: event });
  }
  return { timeouts, nicknames };
}

/** An active timeout is advisory and its bounds are exclusive at `until`. */
export function activeMemberTimeout(state: CommunityState, member: string, now: number): GuestbookTimeout | undefined {
  const timeout = state.timeouts?.get(member);
  return timeout && now >= timeout.from && now < timeout.until ? timeout : undefined;
}

export function timedGuestbookDraft(
  kind: number,
  member: string,
  content: string,
  vac: [string, string, string] | undefined,
  ms: number,
  until?: number,
): EventTemplate {
  const seconds = Math.floor(ms / 1000);
  return {
    kind,
    content,
    created_at: seconds,
    tags: [
      ["p", member],
      ...(until === undefined ? [] : [["until", String(until)]]),
      ...(vac ? [["vac", ...vac]] : []),
      ["ms", String(ms - seconds * 1000)],
    ],
  };
}
