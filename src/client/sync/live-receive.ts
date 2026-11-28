import type { EventStore } from "applesauce-core";
import type { NostrEvent } from "applesauce-core/helpers/event";
import { addSeenRelay, getSeenRelays } from "applesauce-core/helpers/relays";
import { EPHEMERAL_GIFT_WRAP_KIND } from "../../helpers/gift-wrap.ts";
import type { PlaneInfo } from "../../helpers/keys.ts";
import type { DecodedEvent } from "../../types.ts";
import { addWrap, decodeReceivedWrap } from "./receive.ts";
import { ProcessingLane } from "./processing-lane.ts";
import { proofWireSize } from "./wire-bounds.ts";
import { BehaviorSubject, type Observable } from "rxjs";

/** Current incomplete live admissions, recovered only by successful redelivery of the same authenticated wrap. */
export interface ConcordIngestionFailure {
  readonly author: string;
  readonly wrapId: string;
  readonly error: unknown;
}

/** Live ingestion state is independent from deletion barriers and relay connectivity. */
export interface ConcordIngestionStatus {
  /** Observations could not resume after cleanup; this does not assert a remaining deletion fence. */
  readonly resumeError?: unknown;
  readonly failures: readonly ConcordIngestionFailure[];
  /** Failure tracking reached its bound; restart sync to establish complete coverage. */
  readonly incomplete: boolean;
}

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
  private readonly status = new BehaviorSubject<ConcordIngestionStatus>({ failures: [], incomplete: false });
  /** Current unresolved admissions, bounded with the live receive work. */
  readonly status$: Observable<ConcordIngestionStatus> = this.status.asObservable();
  /** Record only the current owner's observation-resume result. */
  recordResume(error?: unknown): void {
    if (!this.active()) return;
    if (error === this.status.value.resumeError) return;
    const { resumeError: _prior, ...status } = this.status.value;
    this.status.next(error === undefined ? status : { ...status, resumeError: error });
  }
  private readonly failures = new Map<string, ConcordIngestionFailure>();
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
        this.status.next({ ...this.status.value, incomplete: true });
        this.report(error, authority);
        this.gap(wire, error);
      }
    } catch (error) {
      this.pending.delete(wire);
      if (this.active()) this.status.next({ ...this.status.value, incomplete: true });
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
  /** Terminal teardown: accepted writes still drain, but cannot mutate this owner's completed status. */
  dispose(): void {
    this.cancel();
    this.status.complete();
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

  private failed(wire: NostrEvent, error: unknown): void {
    if (!this.active()) return;
    const key = `${wire.pubkey}:${wire.id}`;
    if (!this.failures.has(key) && this.failures.size >= 256) {
      this.status.next({ ...this.status.value, incomplete: true });
      return;
    }
    this.failures.set(key, { author: wire.pubkey, wrapId: wire.id, error });
    this.status.next({ ...this.status.value, failures: [...this.failures.values()] });
  }

  /** A matching live or finite replay durably settled this exact wrap. */
  retained(wire: NostrEvent): void {
    if (this.active() && this.failures.delete(`${wire.pubkey}:${wire.id}`)) {
      this.status.next({ ...this.status.value, failures: [...this.failures.values()] });
    }
  }

  private async retain(wire: NostrEvent, authority: boolean): Promise<void> {
    let authenticated = false;
    try {
      if (!this.active()) return;
      const info = this.resolve(wire.pubkey);
      const verified = info && decodeReceivedWrap(wire, info);
      if (!info || !verified) return;
      authenticated = true;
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
      // Only the routing owner can attest durable retention (via retained()). A resolved route may instead drop,
      // reject or fence this wire, and must not clear or deduplicate an unresolved admission.
      if (!this.failures.has(`${wire.pubkey}:${wire.id}`)) this.completed.add(key);
      if (this.completed.size > 256) this.completed.delete(this.completed.values().next().value!);
    } catch (error) {
      if (authenticated) this.failed(wire, error);
      this.report(error, authority);
      this.gap(wire, new LiveReceiveError("Live retention failed; ingestion incomplete", { cause: error }));
    } finally {
      this.pending.delete(wire);
    }
  }
}
