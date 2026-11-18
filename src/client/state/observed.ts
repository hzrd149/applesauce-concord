import type { Model } from "applesauce-core/event-store";
import { isEphemeralKind, type Rumor } from "applesauce-core/helpers/event";
import { TimelineModel } from "applesauce-core/models";
import { distinctUntilChanged, map } from "rxjs";
import { rumorMs } from "../../helpers/stream.ts";

/** Latest durable activity by author (CORD-02 §5); store timelines own hydration, replacement and claims. */
export function ConcordObservedAuthorsModel(): Model<Map<string, number>, Rumor> {
  return (store) =>
    TimelineModel<Rumor>([{}], { batchWindow: false })(store).pipe(
      map((rumors) => {
        const latest = new Map<string, number>();
        for (const rumor of rumors) {
          // CORD-03 §1: a writer-address post is not proof of presence.
          if (isEphemeralKind(rumor.kind) || rumor.tags.some(([tag]) => tag === "wepoch")) continue;
          const time = rumorMs(rumor);
          if (time > (latest.get(rumor.pubkey) ?? 0)) latest.set(rumor.pubkey, time);
        }
        return latest;
      }),
      distinctUntilChanged((before, after) =>
        before.size === after.size &&
        [...before].every(([author, time]) => after.get(author) === time)
      ),
    );
}

/** Combine activity across the guestbook and channel stores for the membership fold. */
export function mergeObserved(maps: Iterable<Map<string, number>>): Map<string, number> {
  const merged = new Map<string, number>();
  for (const observed of maps) {
    for (const [pubkey, ms] of observed) if (ms > (merged.get(pubkey) ?? 0)) merged.set(pubkey, ms);
  }
  return merged;
}
