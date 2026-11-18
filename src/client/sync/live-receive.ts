import type { EventStore } from "applesauce-core";
import type { NostrEvent } from "applesauce-core/helpers/event";
import type { PlaneInfo } from "../../helpers/keys.ts";
import type { DecodedEvent } from "../../types.ts";
import { addWrap, decodeReceivedWrap } from "./receive.ts";

interface PendingWrap {
  event: NostrEvent;
  bytes: number;
}

interface Lane {
  limit: number;
  pending: number;
  bytes: number;
  queue: PendingWrap[];
  replay: Set<string>;
  worker?: Promise<void>;
}

const MAX_BYTES = 4 * 1024 * 1024;
const MAX_REPLAY_AUTHORS = 128;

/** Explicitly incomplete live ingestion; canonical replay may still be possible later. */
export class LiveReceiveError extends Error {
  override name = "LiveReceiveError";
}

/**
 * Bounded live routing, separate from finite reconciliation and its transport budget.
 *
 * Authority has 32 pending wraps/4 MiB; channel/guestbook data has 64/4 MiB.
 * Each lane has one worker and at most 128 replay author IDs. Overflow uses only the
 * owning signed EventStore as a spool, including ephemeral 21059 wraps; it is NOT
 * crash-durable unless the application persists that store. No decoded-history cache.
 * Signed-store growth is not bounded here. Oversized/unspoolable events and exhausted
 * replay-author capacity report explicit incomplete ingestion. Failed writes report and
 * remain eligible for subsequent ingestion/replay, without an infinite retry loop.
 * Route owners must recheck access after their own asynchronous persistence boundaries.
 */
export class LiveReceive {
  private readonly authority: Lane = { limit: 32, pending: 0, bytes: 0, queue: [], replay: new Set() };
  private readonly data: Lane = { limit: 64, pending: 0, bytes: 0, queue: [], replay: new Set() };
  private readonly status = new WeakMap<NostrEvent, "pending" | "done">();
  private cancelled = false;

  /** Resolve only accepted readable descriptors; diagnostic callbacks must not publish. */
  constructor(
    private readonly eventStore: EventStore,
    private readonly resolve: (author: string) => PlaneInfo | undefined,
    private readonly route: (info: PlaneInfo, decoded: DecodedEvent) => Promise<void>,
    private readonly alive: () => boolean,
    private readonly onError: (error: unknown) => void,
  ) {}

  /** Authenticate before canonical insertion; never create one producer promise per arrival. */
  ingest(wire: NostrEvent): void {
    if (!this.active()) return;
    try {
      const info = this.resolve(wire.pubkey);
      if (!info || !decodeReceivedWrap(wire, info)) return;
      const canonical = addWrap(this.eventStore, wire, info);
      if (!canonical || this.status.has(canonical)) return;
      // Do not trust a captured descriptor, or a different canonical wire returned by the store.
      const current = this.resolve(canonical.pubkey);
      if (!current || !decodeReceivedWrap(canonical, current)) return;
      const lane = this.lane(current);
      const bytes = this.size(canonical);
      if (bytes > MAX_BYTES) {
        this.report(new LiveReceiveError("Live wrap exceeds the pending byte limit; ingestion incomplete"));
        return;
      }
      if (lane.pending < lane.limit && bytes <= MAX_BYTES - lane.bytes) {
        this.status.set(canonical, "pending");
        lane.pending++;
        lane.bytes += bytes;
        lane.queue.push({ event: canonical, bytes });
      } else {
        // addWrap can return a valid expired-outer-tag wire WITHOUT storing it.
        if (this.eventStore.getEvent(canonical.id) !== canonical) {
          this.report(new LiveReceiveError("Live wrap could not be spooled under pressure; ingestion incomplete"));
          return;
        }
        if (!this.replay(lane, canonical.pubkey)) return;
      }
      this.start(lane);
    } catch (error) {
      this.report(error);
    }
  }

  /** Stop new work, discard unstarted admissions, and let already-started routes finish. */
  cancel(): void {
    this.cancelled = true;
    for (const lane of [this.authority, this.data]) {
      for (const item of lane.queue.splice(0)) {
        this.status.delete(item.event);
        lane.pending--;
        lane.bytes -= item.bytes;
      }
      lane.replay.clear();
    }
  }

  /** Includes canonical replay and all started writes; call after cancel before partition cleanup. */
  async drain(): Promise<void> {
    while (this.authority.worker || this.data.worker) {
      await Promise.all([this.authority.worker, this.data.worker]);
    }
  }

  private active(): boolean {
    return !this.cancelled && this.alive();
  }

  private lane(info: PlaneInfo): Lane {
    return info.type === "channel" || info.type === "guestbook" ? this.data : this.authority;
  }

  private size(event: NostrEvent): number {
    return new TextEncoder().encode(JSON.stringify(event)).byteLength;
  }

  private report(error: unknown): void {
    // A diagnostic observer must not strand a lane or turn ingest into a rejected producer.
    try {
      this.onError(error);
    } catch { /* The original failure remains incomplete; no recursive reporting. */ }
  }

  private replay(lane: Lane, author: string): boolean {
    if (!lane.replay.has(author) && lane.replay.size >= MAX_REPLAY_AUTHORS) {
      this.report(new LiveReceiveError("Live replay author limit reached; ingestion incomplete"));
      return false;
    }
    lane.replay.add(author);
    return true;
  }

  private start(lane: Lane): void {
    if (lane.worker) return;
    lane.worker = Promise.resolve().then(() => this.work(lane)).catch((error) => this.report(error)).finally(() => {
      lane.worker = undefined;
      // An arrival can land after work() observes an empty lane but before this finally.
      if (this.active() && (lane.queue.length || lane.replay.size)) this.start(lane);
    });
  }

  private async work(lane: Lane): Promise<void> {
    while (this.active()) {
      const item = lane.queue.shift();
      if (item) {
        await this.retain(lane, item);
        continue;
      }
      const author = lane.replay.values().next().value;
      if (author === undefined) return;
      lane.replay.delete(author);
      // References into the SAME canonical store, not a second event/decoded-history cache.
      const events = this.eventStore.getByFilters({ authors: [author], kinds: [1059, 21059] });
      for (const event of events) {
        if (!this.active()) return;
        if (this.status.has(event)) continue;
        const bytes = this.size(event);
        if (bytes > MAX_BYTES) {
          this.report(new LiveReceiveError("Canonical live wrap exceeds replay byte limit; ingestion incomplete"));
          continue;
        }
        // Replay is sequential and begins with no queued admissions. Arrivals may refill
        // that queue during an awaited write, so yield to the queue before admitting more.
        if (lane.pending >= lane.limit || bytes > MAX_BYTES - lane.bytes) {
          this.replay(lane, author);
          break;
        }
        this.status.set(event, "pending");
        lane.pending++;
        lane.bytes += bytes;
        await this.retain(lane, { event, bytes });
      }
    }
  }

  private async retain(lane: Lane, item: PendingWrap): Promise<void> {
    try {
      if (!this.active()) return;
      const info = this.resolve(item.event.pubkey);
      // Re-resolve AND re-decode immediately before calling the owning retention boundary.
      // This enforces key removal, fresh cutoffs, signature and plane bindings on queued work.
      const decoded = info && decodeReceivedWrap(item.event, info);
      if (!info || !decoded) return;
      if (this.lane(info) !== lane) {
        this.report(new LiveReceiveError("Live plane changed lanes before retention; ingestion incomplete"));
        return;
      }
      await this.route(info, decoded);
      this.status.set(item.event, "done");
    } catch (error) {
      this.report(error);
    } finally {
      if (this.status.get(item.event) !== "done") this.status.delete(item.event);
      lane.pending--;
      lane.bytes -= item.bytes;
    }
  }
}
