import type { Model } from "applesauce-core/event-store";
import type { Rumor } from "applesauce-core/helpers/event";
import type { Filter } from "applesauce-core/helpers/filter";
import { rumorExpiration, TIMER_NOTICE_KIND } from "../../helpers/expiration.ts";
import { combineLatest, EMPTY, expand, map, of, switchMap, timer } from "rxjs";

const MAX_TIMER_MS = 2_147_483_647;
import type { Observable } from "rxjs";

/**
 * Expose retained channel rumors whose authors are absent from the current bans.
 * Ban emissions refilter cached history without new chat ingress. Ordering and
 * rumor identity are preserved; the host store remains raw diagnostic evidence.
 * Request every kind needed by downstream message/edit/reaction/delete folds so
 * banned effects are excluded before projection (CORD-03 §3).
 * @param bans Current resolved community bans; callers must keep this source current.
 * @param filters Nostr filters for the raw timeline, defaulting to every kind.
 */
export function ConcordChatTimelineModel(
  bans: Observable<ReadonlySet<string>>,
  filters: Filter[] = [{}],
  canManageMetadata: Observable<(author: string) => boolean> = of(() => false),
  canModerate: Observable<ModerationAuthority> = of(() => false),
): Model<Rumor[], Rumor> {
  return (store) => chatTimeline(store.timeline(filters, { batchWindow: false }), bans, canManageMetadata, canModerate);
}

/**
 * Shared projection for store models and channel-scoped merged history.
 * `admitted` gates even cached inputs on every projection, before deletion effects are folded.
 */
export function chatTimeline(
  inputs: Observable<Rumor[]>,
  bans: Observable<ReadonlySet<string>>,
  canManageMetadata: Observable<(author: string) => boolean>,
  canModerate: Observable<ModerationAuthority>,
  admitted?: (rumor: Rumor) => boolean,
): Observable<Rumor[]> {
  return combineLatest([inputs, bans, canManageMetadata, canModerate]).pipe(
    switchMap(([snapshot, currentBans, authorized, moderates]) => {
      const rumors = admitted ? snapshot.filter(admitted) : snapshot;
      const removed = moderatorDeleted(rumors, moderates);
      const compute = () => {
        const now = Date.now() / 1000;
        let next = Infinity;
        const visible = rumors.filter((rumor) => {
          const expiration = rumorExpiration(rumor);
          if (expiration !== undefined && expiration > now) next = Math.min(next, expiration);
          return !currentBans.has(rumor.pubkey) && !(expiration !== undefined && expiration <= now) &&
            !removed.has(rumor.id) && (rumor.kind !== TIMER_NOTICE_KIND || authorized(rumor.pubkey));
        });
        // Re-evaluate only at the next expiry boundary of any held rumor (messages and Edits alike), not on a fixed tick.
        const delay = Number.isFinite(next) ? Math.min(MAX_TIMER_MS, Math.ceil((next - now) * 1000)) : undefined;
        return { visible, delay };
      };
      return of(compute()).pipe(
        expand(({ delay }) => delay === undefined ? EMPTY : timer(delay).pipe(map(compute))),
        map(({ visible }) => visible),
      );
    }),
  );
}

/**
 * Whether `moderator` may delete a message by `author` under the cited Grant `vac` (Armada's moderator delete: a kind 5
 * carrying `["vac", eid, version, hash]` from a MANAGE_MESSAGES holder who strictly outranks the author).
 */
export type ModerationAuthority = (moderator: string, author: string, vac: [string, string, string]) => boolean;

/** The ids of rumors removed by an authorized moderator's kind 5 (an author's own deletes are the store's job). */
export function moderatorDeleted(rumors: readonly Rumor[], canModerate: ModerationAuthority): Set<string> {
  const authors = new Map<string, string>();
  for (const rumor of rumors) authors.set(rumor.id, rumor.pubkey);
  const removed = new Set<string>();
  for (const rumor of rumors) {
    if (rumor.kind !== 5 || !Array.isArray(rumor.tags)) continue;
    const vac = rumor.tags.find((tag) => Array.isArray(tag) && tag[0] === "vac");
    if (!vac || vac.length < 4) continue;
    for (const tag of rumor.tags) {
      if (!Array.isArray(tag) || tag[0] !== "e" || typeof tag[1] !== "string") continue;
      const author = authors.get(tag[1]);
      if (author === undefined || author === rumor.pubkey) continue;
      if (canModerate(rumor.pubkey, author, [vac[1], vac[2], vac[3]])) removed.add(tag[1]);
    }
  }
  return removed;
}
