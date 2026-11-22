import type { EventStore } from "applesauce-core";
import type { NostrEvent } from "applesauce-core/helpers/event";
import { addSeenRelay, getSeenRelays } from "applesauce-core/helpers/relays";
import { EPHEMERAL_GIFT_WRAP_KIND } from "../../helpers/gift-wrap.ts";
import type { PlaneInfo } from "../../helpers/keys.ts";
import type { DecodedEvent } from "../../types.ts";
import { addWrap, decodeReceivedWrap } from "./receive.ts";
import { proofWireSize } from "./sync-stream.ts";

interface PendingWrap {
  event: NostrEvent;
  bytes: number;
  chat?: string;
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
 * Chat bytes never enter the shared EventStore. A full Chat queue reports a gap;
 * only non-ephemeral traffic is eligible for finite reconciliation. Other planes
 * retain the existing bounded replay-author spool. Oversized events and exhausted
 * replay-author capacity report explicit incomplete ingestion. Failed writes report and
 * remain eligible for subsequent ingestion/replay, without an infinite retry loop.
 * Route owners must recheck access after their own asynchronous persistence boundaries.
 */
export class LiveReceive {
  private readonly authority: Lane = { limit: 32, pending: 0, bytes: 0, queue: [], replay: new Set() };
  private readonly data: Lane = { limit: 64, pending: 0, bytes: 0, queue: [], replay: new Set() };
  private readonly status = new WeakMap<NostrEvent, "pending" | "done">();
  private readonly newObservations = new WeakSet<NostrEvent>();
  private readonly chatPending = new Set<string>();
  private readonly chatCompleted = new Set<string>();
  private cancelled = false;

  /** Resolve only accepted readable descriptors; diagnostic callbacks must not publish. */
  constructor(
    private readonly eventStore: EventStore,
    private readonly resolve: (author: string) => PlaneInfo | undefined,
    private readonly route: (info: PlaneInfo, decoded: DecodedEvent, wrap: NostrEvent) => Promise<void>,
    /** Aborts when the owning engine stops; no arrival is admitted after it. */
    private readonly signal: AbortSignal,
    private readonly onError: (error: unknown, authority?: boolean) => void,
    private readonly onAdmission?: (info: PlaneInfo, decoded: DecodedEvent, wrap: NostrEvent) => void,
    private readonly onDataGap?: (author: string, recoverable: boolean, cause: LiveReceiveError) => void,
  ) {}

  /** Authenticate before canonical insertion; never create one producer promise per arrival. */
  ingest(wire: NostrEvent): void {
    if (!this.active()) return;
    try {
      const info = this.resolve(wire.pubkey);
      if (!info) return;
      const bytes = this.size(wire);
      if (bytes > MAX_BYTES) {
        this.report(
          new LiveReceiveError("Live wrap exceeds the pending byte limit; ingestion incomplete"),
          this.lane(info),
        );
        if (info.type === "channel") {
          this.onDataGap?.(
            wire.pubkey,
            wire.kind !== EPHEMERAL_GIFT_WRAP_KIND,
            new LiveReceiveError("Live Chat wrap exceeds the byte limit"),
          );
        }
        return;
      }
      const verified = decodeReceivedWrap(wire, info);
      if (!info || !verified) return;
      if (info.type === "channel") {
        const lane = this.data;
        const chat = JSON.stringify([wire.id, [...getSeenRelays(wire) ?? []].sort()]);
        if (this.chatPending.has(chat) || this.chatCompleted.has(chat)) return;
        if (lane.pending >= lane.limit || bytes > MAX_BYTES - lane.bytes) {
          const error = new LiveReceiveError("Live Chat admission limit reached; ingestion incomplete");
          this.report(error, lane);
          this.onDataGap?.(wire.pubkey, wire.kind !== EPHEMERAL_GIFT_WRAP_KIND, error);
          return;
        }
        this.chatPending.add(chat);
        lane.pending++;
        lane.bytes += bytes;
        lane.queue.push({ event: wire, bytes, chat });
        this.onAdmission?.(info, verified, wire);
        this.start(lane);
        return;
      }
      const canonical = addWrap(this.eventStore, wire, info);
      if (!canonical) return;
      const prior = getSeenRelays(canonical);
      let newRelay = false;
      for (const relay of getSeenRelays(wire) ?? []) {
        if (prior?.has(relay)) continue;
        addSeenRelay(canonical, relay);
        newRelay = true;
      }
      const status = this.status.get(canonical);
      if (status === "pending" && newRelay) this.newObservations.add(canonical);
      if (status && !(newRelay && status === "done")) return;
      // Do not trust a captured descriptor, or a different canonical wire returned by the store.
      const current = this.resolve(canonical.pubkey);
      const decoded = current && decodeReceivedWrap(canonical, current);
      if (!current || !decoded) return;
      const lane = this.lane(current);
      if (lane.pending < lane.limit && bytes <= MAX_BYTES - lane.bytes) {
        this.status.set(canonical, "pending");
        lane.pending++;
        lane.bytes += bytes;
        lane.queue.push({ event: canonical, bytes });
        this.onAdmission?.(current, decoded, wire);
      } else {
        // addWrap can return a valid expired-outer-tag wire WITHOUT storing it.
        if (this.eventStore.getEvent(canonical.id) !== canonical) {
          this.report(
            new LiveReceiveError("Live wrap could not be spooled under pressure; ingestion incomplete"),
            lane,
          );
          return;
        }
        if (!this.replay(lane, canonical.pubkey)) return;
        this.onAdmission?.(current, decoded, wire);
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
        if (item.chat) this.chatPending.delete(item.chat);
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
    return !this.cancelled && !this.signal.aborted;
  }

  private lane(info: PlaneInfo): Lane {
    return info.type === "channel" || info.type === "guestbook" ? this.data : this.authority;
  }

  private size(event: NostrEvent): number {
    return proofWireSize(event, MAX_BYTES) ?? Infinity;
  }

  private report(error: unknown, lane?: Lane): void {
    // A diagnostic observer must not strand a lane or turn ingest into a rejected producer.
    try {
      this.onError(error, lane && lane === this.authority);
    } catch { /* The original failure remains incomplete; no recursive reporting. */ }
  }

  private replay(lane: Lane, author: string): boolean {
    if (!lane.replay.has(author) && lane.replay.size >= MAX_REPLAY_AUTHORS) {
      this.report(new LiveReceiveError("Live replay author limit reached; ingestion incomplete"), lane);
      return false;
    }
    lane.replay.add(author);
    return true;
  }

  private start(lane: Lane): void {
    if (lane.worker) return;
    lane.worker = Promise.resolve().then(() => this.work(lane)).catch((error) => this.report(error, lane)).finally(
      () => {
        lane.worker = undefined;
        // An arrival can land after work() observes an empty lane but before this finally.
        if (this.active() && (lane.queue.length || lane.replay.size)) this.start(lane);
      },
    );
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
          this.report(
            new LiveReceiveError("Canonical live wrap exceeds replay byte limit; ingestion incomplete"),
            lane,
          );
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
        this.report(new LiveReceiveError("Live plane changed lanes before retention; ingestion incomplete"), lane);
        return;
      }
      await this.route(info, decoded, item.event);
      if (item.chat) {
        this.chatCompleted.add(item.chat);
        if (this.chatCompleted.size > 256) this.chatCompleted.delete(this.chatCompleted.values().next().value!);
      } else this.status.set(item.event, "done");
    } catch (error) {
      this.report(error, lane);
    } finally {
      if (this.status.get(item.event) !== "done") this.status.delete(item.event);
      if (item.chat) this.chatPending.delete(item.chat);
      lane.pending--;
      lane.bytes -= item.bytes;
      if (this.active() && this.newObservations.delete(item.event)) {
        this.status.delete(item.event);
        if (this.eventStore.getEvent(item.event.id) === item.event) {
          this.replay(lane, item.event.pubkey);
        } else {this.report(
            new LiveReceiveError("Could not replay additional observations; ingestion incomplete"),
            lane,
          );}
      }
    }
  }
}
