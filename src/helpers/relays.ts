import type { NostrEvent } from "applesauce-core/helpers/event";
import { mergeRelaySets } from "applesauce-core/helpers/relays";
import {
  BehaviorSubject,
  catchError,
  distinctUntilChanged,
  isObservable,
  type Observable,
  of,
  startWith,
  type Subscription,
} from "rxjs";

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
 * with no extras supplied, {@link ExtraRelays.merge}'s empty-extras identity
 * fast path returns the base set completely unchanged (D-14).
 */
export type ExtraRelaysOption = string[] | Observable<string[]>;

/** Content equality for relay-URL arrays, comparing deduplicated membership
 *  (order- and multiplicity-insensitive). Mirrors the `sameSet` comparator
 *  convention used elsewhere in concord's client layer (see
 *  `packages/concord/src/client/community.ts`), so an array rebuilt with the
 *  same members in a different order/instance — or with duplicate entries —
 *  does not read as a change, while a genuine membership difference is never
 *  masked by a duplicate on either side. */
export function sameRelaySet(a: string[], b: string[]): boolean {
  if (a === b) return true;
  const setA = new Set(a);
  const setB = new Set(b);
  if (setA.size !== setB.size) return false;
  for (const value of setB) if (!setA.has(value)) return false;
  return true;
}

/**
 * Resolve extras continuously, starting empty so traffic never waits for an
 * emission. Equal membership sets are deduplicated; source errors fall back
 * to empty extras without failing the host application.
 */
export function toRelaysObservable(option?: ExtraRelaysOption): Observable<string[]> {
  const source = isObservable(option) ? option : of(option ?? []);
  return source.pipe(
    catchError((error) => {
      log("extras source errored, degrading to the empty relay set: %o", error);
      return of([] as string[]);
    }),
    startWith([] as string[]),
    distinctUntilChanged(sameRelaySet),
  );
}

/**
 * A per-engine holder that resolves an {@link ExtraRelaysOption} into a hot,
 * synchronously-readable snapshot (D-04's "one place resolves the extras
 * snapshot and dedupes"). Each engine constructs its own holder, so if an app
 * wants several engines to share one live extras stream it should pass a hot
 * source (a `BehaviorSubject`, or a `shareReplay(1)`-wrapped Observable) rather
 * than a cold one — otherwise each holder subscribes its own independent
 * execution of the source (D-10's documented consequence).
 */
export class ExtraRelays {
  private readonly subject = new BehaviorSubject<string[]>([]);
  private readonly subscription: Subscription;

  /** Subscribes to `option` immediately, so the snapshot is synchronously
   *  readable from construction onward rather than only after the first emission. */
  constructor(option?: ExtraRelaysOption) {
    // Defense in depth: `toRelaysObservable` already degrades an errored source
    // to `of([])` via `catchError`, so this `error` handler should never fire.
    // It exists so a future refactor that removes the operator-level guard
    // still leaves this holder degrading instead of crashing the host process.
    // It must NOT error or complete the internal subject - downstream
    // consumers must keep receiving values.
    this.subscription = toRelaysObservable(option).subscribe({
      next: (relays) => this.subject.next(relays),
      error: (error) => {
        log("extras subscription errored unexpectedly, degrading to the empty relay set: %o", error);
        this.subject.next([]);
      },
    });
  }

  /** The resolved extras as a continuous stream — every consumer inside this
   *  engine shares the one subscription created in the constructor. */
  get relays$(): Observable<string[]> {
    return this.subject;
  }

  /** The synchronous snapshot of the currently resolved extras, read with no
   *  `await` — the value every per-operation call site reads (D-11). */
  get current(): string[] {
    return this.subject.value;
  }

  /**
   * Return `base` unchanged when extras are empty; otherwise normalize and
   * deduplicate the union, dropping unparseable entries. Transport targets
   * only: never write this result into signed or published content.
   */
  merge(base: string[]): string[] {
    if (this.current.length === 0) return base;

    const merged = mergeRelaySets(base, this.current);
    // Check parseability individually; normalization duplicates are not parse failures.
    const unparseable = [...base, ...this.current].filter((entry) => mergeRelaySets(entry).length === 0).length;
    if (unparseable > 0) {
      log(
        "merge dropped %d unparseable relay URL(s) out of %d total entries",
        unparseable,
        base.length + this.current.length,
      );
    }
    return merged;
  }

  /** Unsubscribes from the source Observable and completes the subject. A
   *  value pushed on the source after this call no longer changes `.current`. */
  dispose(): void {
    this.subscription.unsubscribe();
    this.subject.complete();
  }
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
