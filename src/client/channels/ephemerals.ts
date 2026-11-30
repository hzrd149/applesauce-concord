import type { Rumor } from "applesauce-core/helpers/event";
import { Observable, Subject } from "rxjs";
import { hasMalformedMs, rumorMs } from "../../helpers/stream.ts";

const MAX_CHANNELS = 128;
const MAX_READERS_PER_CHANNEL = 32;
const MAX_DEDUPE = 256;
const TYPING = 23311;
const VOICE_PRESENCE = 23313;
const VOICE_DIRECTIVE = 23314;
const MINUTE = 60_000;

type ActiveLane = { events: Subject<Rumor>; readers: number; seen: Set<string> };

/** Live-only, bounded channel signal fan-out after the owning ingress revalidates source and authority. */
export class ChannelEphemerals {
  private readonly lanes = new Map<string, ActiveLane>();
  private stopped = false;
  private delivering = false;

  constructor(private readonly now: () => number = Date.now) {}

  /** No initial state or replay. Consumers own their typing and presence timeouts. */
  observe(channelId: string): Observable<Rumor> {
    return new Observable((observer) => {
      if (this.stopped) {
        observer.complete();
        return;
      }
      let lane = this.lanes.get(channelId);
      if (!lane) {
        if (this.lanes.size >= MAX_CHANNELS) {
          observer.error(new RangeError("Too many active channel signal streams"));
          return;
        }
        lane = { events: new Subject<Rumor>(), readers: 0, seen: new Set() };
        this.lanes.set(channelId, lane);
      }
      if (lane.readers >= MAX_READERS_PER_CHANNEL) {
        observer.error(new RangeError("Too many readers for this channel signal stream"));
        return;
      }
      lane.readers++;
      const active = lane;
      const sub = active.events.subscribe({
        next: (rumor) => observer.next(structuredClone(rumor)),
        complete: () => observer.complete(),
      });
      return () => {
        sub.unsubscribe();
        if (--active.readers === 0 && this.lanes.get(channelId) === active) this.lanes.delete(channelId);
      };
    });
  }

  /** Offer a verified ephemeral wrap. `isCurrent` checks exact read/write capability and settled authority. */
  offer(channelId: string, rumor: Rumor, isCurrent: () => boolean): boolean {
    const lane = this.lanes.get(channelId);
    if (
      this.stopped || this.delivering || !lane || lane.seen.has(rumor.id) ||
      !/^[a-f0-9]{64}$/.test(rumor.id) || hasMalformedMs(rumor)
    ) return false;
    // CORD-02 Appendix B: only ephemeral Chat rumor kinds are forwarded, never durable post/edit/delete inputs.
    if (rumor.kind !== TYPING && rumor.kind !== VOICE_PRESENCE && rumor.kind !== VOICE_DIRECTIVE) return false;
    const channels = rumor.tags.filter(([tag]) => tag === "channel");
    if (channels.length !== 1 || channels[0][1] !== channelId) return false;
    // CORD-07 §§4, 7 freshness for voice; typing is a short-lived delivery hint, not durable activity.
    const age = this.now() - rumorMs(rumor);
    if (!Number.isFinite(age) || age < -MINUTE || age > (rumor.kind === TYPING ? MINUTE : 5 * MINUTE)) return false;
    this.delivering = true;
    try {
      if (!isCurrent() || this.stopped || this.lanes.get(channelId) !== lane) return false;
      lane.seen.add(rumor.id);
      if (lane.seen.size > MAX_DEDUPE) lane.seen.delete(lane.seen.values().next().value!);
      lane.events.next(rumor);
      return true;
    } finally {
      this.delivering = false;
    }
  }

  /** Discard all transient state and complete every live reader. */
  dispose(): void {
    if (this.stopped) return;
    this.stopped = true;
    for (const lane of this.lanes.values()) lane.events.complete();
    this.lanes.clear();
  }
}
