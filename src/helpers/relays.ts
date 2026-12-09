import { errorMessage } from "../logger.ts";
import type { Debugger } from "applesauce-core";
import type { NostrEvent } from "applesauce-core/helpers/event";
import { normalizeRelayUrl } from "applesauce-core/helpers/relays";
import { catchError, distinctUntilChanged, isObservable, type Observable, of, startWith } from "rxjs";

import { logger } from "../logger.ts";
import { STOCK_RELAYS } from "./invite-bundle.ts";

/** Module-scope debug logger for this file, derived once from the package
 *  logger (D-16) — never `.extend()`d again at an individual log call site. */
const log = logger.extend("extra-relays");

/**
 * The transport-only `extraRelays` option shape every Concord engine's options
 * interface reuses: either a static list or a live stream of relay URLs. This
 * set is NEVER merged into a community's protocol relay set (`material.relays`,
 * `CommunityMetadata.relays`) — it only ever widens which relays an engine
 * additionally *dials* for its own reads/writes (D-01). It is purely additive:
 * with no extras supplied, the client's `ExtraRelays.merge` empty-extras identity
 * fast path returns the base set completely unchanged (D-14).
 */
export type ExtraRelaysOption = string[] | Observable<string[]>;

/** Content equality for relay-URL arrays, comparing deduplicated membership
 *  (order- and multiplicity-insensitive) after applesauce's relay URL
 *  normalization, so `wss://relay.example` and `wss://relay.example/` name the
 *  same relay. An entry that does not parse as a relay URL compares verbatim.
 *  An array rebuilt with the same members in a different order/instance — or
 *  with duplicate entries — does not read as a change, while a genuine
 *  membership difference is never masked by a duplicate on either side. */
export function sameRelaySet(a: string[], b: string[]): boolean {
  if (a === b) return true;
  const setA = new Set(a.map(relayKey));
  const setB = new Set(b.map(relayKey));
  if (setA.size !== setB.size) return false;
  for (const value of setB) if (!setA.has(value)) return false;
  return true;
}

function relayKey(url: string): string {
  try {
    return normalizeRelayUrl(url);
  } catch {
    return url;
  }
}

/**
 * Resolve extras continuously, starting empty so traffic never waits for an
 * emission. Equal membership sets are deduplicated; source errors fall back
 * to empty extras without failing the host application.
 */
export function toRelaysObservable(option?: ExtraRelaysOption, trace: Debugger = log): Observable<string[]> {
  const source = isObservable(option) ? option : of(option ?? []);
  return source.pipe(
    catchError((error) => {
      trace("extras source errored, degrading to the empty relay set: %s", errorMessage(error));
      return of([] as string[]);
    }),
    startWith([] as string[]),
    distinctUntilChanged(sameRelaySet),
  );
}

/** NIP-17 DM inbox relay list kind, which Concord reuses for Direct Invite delivery (CORD-05 §6). */
export const DM_RELAYS_KIND = 10050;
/** NIP-65 relay list kind. */
export const RELAY_LIST_KIND = 10002;

/**
 * A recipient's Direct Invite inbox from their relay lists (CORD-05 §6): the `relay` tags of their newest kind 10050,
 * else the read relays (unmarked or `read`) of their newest NIP-65 list, else empty. Capped at 5 relays.
 * Callers authenticate the recipient's events; equal timestamps select the lowest event ID (NIP-01).
 */
export function inboxRelaysFrom(events: readonly NostrEvent[]): string[] {
  const newest = (kind: number) =>
    events.filter((event) =>
      event?.kind === kind && Number.isFinite(event.created_at) && typeof event.id === "string" &&
      Array.isArray(event.tags)
    ).sort((a, b) => b.created_at - a.created_at || (a.id < b.id ? -1 : a.id > b.id ? 1 : 0))[0];
  const isRelay = (url: unknown): url is string => typeof url === "string" && /^wss?:\/\//.test(url);
  const dm = (newest(DM_RELAYS_KIND)?.tags ?? []).filter((tag) => Array.isArray(tag) && tag[0] === "relay")
    .map((tag) => tag[1]);
  if (dm.some(isRelay)) return [...new Set(dm.filter(isRelay))].slice(0, 5);
  const reads = (newest(RELAY_LIST_KIND)?.tags ?? [])
    .filter((tag) => Array.isArray(tag) && tag[0] === "r" && tag[2] !== "write")
    .map((tag) => tag[1]);
  return [...new Set(reads.filter(isRelay))].slice(0, 5);
}

/** Where a Direct Invite is delivered: the recipient's inbox, else the stock relay set (CORD-05 §6). */
export function inviteDeliveryRelays(inbox: readonly string[]): string[] {
  return inbox.length > 0 ? [...inbox] : [...STOCK_RELAYS];
}
