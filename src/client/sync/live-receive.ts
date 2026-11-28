import type { EventStore } from "applesauce-core";
import type { NostrEvent } from "applesauce-core/helpers/event";
import { addSeenRelay, getSeenRelays } from "applesauce-core/helpers/relays";
import { EPHEMERAL_GIFT_WRAP_KIND } from "../../helpers/gift-wrap.ts";
import type { PlaneInfo } from "../../helpers/keys.ts";
import type { DecodedEvent } from "../../types.ts";
import { addWrap, decodeReceivedWrap } from "./receive.ts";
import { ProcessingLane } from "./processing-lane.ts";
import { proofWireSize } from "./wire-bounds.ts";

/** Explicitly incomplete live ingestion; canonical replay may still be possible later. */
export class LiveReceiveError extends Error {
  override name = "LiveReceiveError";
}

/**
 * Independent authority and current-data processors. Original wires wait in memory;
 * verification and retention run only when their lane is ready. History has separate
 * finite readers, so its backlog cannot occupy either live processor.
 */
export class LiveReceive {
  private readonly authority: ProcessingLane<() => Promise<void>>;
  private readonly data: ProcessingLane<() => Promise<void>>;
  private readonly pending = new WeakSet<NostrEvent>();
  private readonly completed = new Set<string>();
  private cancelled = false;

  /** Resolve only accepted readable descriptors; diagnostic callbacks must not publish. */
  constructor(
    private readonly eventStore: EventStore,
    private readonly resolve: (author: string) => PlaneInfo | undefined,
    private readonly route: (info: PlaneInfo, decoded: DecodedEvent, wrap: NostrEvent) => Promise<void>,
    private readonly signal: AbortSignal,
    private readonly onError: (error: unknown, authority?: boolean) => void,
    private readonly onAdmission?: (info: PlaneInfo, decoded: DecodedEvent, wrap: NostrEvent) => void,
    private readonly onDataGap?: (author: string, recoverable: boolean, cause: LiveReceiveError) => void,
    private readonly lanes?: {
      authority: ProcessingLane<() => Promise<void>>;
      current: ProcessingLane<() => Promise<void>>;
    },
  ) {
    const lane = () => new ProcessingLane<() => Promise<void>>((run) => run(), () => {});
    this.authority = lanes?.authority ?? lane();
    this.data = lanes?.current ?? lane();
  }

  /** Buffer raw wraps without decrypting or inserting unverified input into the signed cache. */
  ingest(wire: NostrEvent): void {
    try {
      if (!this.active() || this.pending.has(wire)) return;
      const info = this.resolve(wire.pubkey);
      if (!info) return;
      const authority = info.type !== "channel" && info.type !== "guestbook";
      const lane = authority ? this.authority : this.data;
      // Per-wire validation is separate from the much larger backlog budget.
      const bytes = proofWireSize(wire, 4 * 1024 * 1024);
      this.pending.add(wire);
      if (bytes === undefined || !lane.push(() => this.retain(wire, authority), bytes)) {
        this.pending.delete(wire);
        const error = new LiveReceiveError("Live memory budget exhausted; ingestion incomplete");
        this.report(error, authority);
        this.gap(wire, error);
      }
    } catch (error) {
      this.pending.delete(wire);
      this.report(error);
    }
  }

  /** Stop arrivals; queued work is skipped, but started writes remain drainable. */
  cancel(): void {
    this.cancelled = true;
    if (!this.lanes) {
      this.authority.close();
      this.data.close();
    }
  }

  /** Wait for both processing lanes before partition cleanup. */
  async drain(): Promise<void> {
    await Promise.all([this.authority.drain(), this.data.drain()]);
  }

  private active(): boolean {
    return !this.cancelled && !this.signal.aborted;
  }

  private report(error: unknown, authority?: boolean): void {
    try {
      this.onError(error, authority);
    } catch { /* Diagnostic observers cannot strand accepted work. */ }
  }

  private gap(wire: NostrEvent, error: LiveReceiveError): void {
    if (this.resolve(wire.pubkey)?.type === "channel") {
      this.onDataGap?.(wire.pubkey, wire.kind !== EPHEMERAL_GIFT_WRAP_KIND, error);
    }
  }

  private async retain(wire: NostrEvent, authority: boolean): Promise<void> {
    try {
      if (!this.active()) return;
      const info = this.resolve(wire.pubkey);
      const verified = info && decodeReceivedWrap(wire, info);
      if (!info || !verified) return;
      // Deduplicate only authenticated input: a forged wire with a real ID cannot poison the queue.
      const key = JSON.stringify([wire.id, [...getSeenRelays(wire) ?? []].sort()]);
      if (this.completed.has(key)) return;
      if (info.type === "channel") {
        this.onAdmission?.(info, verified, wire);
        await this.route(info, verified, wire);
      } else {
        const canonical = addWrap(this.eventStore, wire, info);
        if (!canonical) return;
        for (const relay of getSeenRelays(wire) ?? []) addSeenRelay(canonical, relay);
        const current = this.resolve(canonical.pubkey);
        const decoded = current && decodeReceivedWrap(canonical, current);
        if (!current || !decoded) return;
        this.onAdmission?.(current, decoded, wire);
        await this.route(current, decoded, canonical);
      }
      this.completed.add(key);
      if (this.completed.size > 256) this.completed.delete(this.completed.values().next().value!);
    } catch (error) {
      this.report(error, authority);
      this.gap(wire, new LiveReceiveError("Live retention failed; ingestion incomplete"));
    } finally {
      this.pending.delete(wire);
    }
  }
}
