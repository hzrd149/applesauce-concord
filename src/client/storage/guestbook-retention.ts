import { distinctUntilChanged, map, type Observable, type Subscription } from "rxjs";
import type { ConcordEnvelopeStore } from "./envelopes/store.ts";
import { parsePartition } from "./envelopes/partitions.ts";

const pageSize = 32;
const maxPages = 128;

function guestbookEpoch(partition: string): number | undefined {
  const parsed = parsePartition(partition);
  return parsed?.type === "guestbook" ? parsed.epoch : undefined;
}

/** The root epochs of durably accepted local material, never of a proposed rotation. */
export interface GuestbookEpochs {
  /** The current root epoch. */
  readonly current: number;
  /** Past root epochs whose roots are still held. */
  readonly held: readonly number[];
}

/** A value stream of {@link GuestbookEpochs}: it emits the current value on subscription, then each change. */
export type GuestbookEpochSource = Observable<GuestbookEpochs> & { readonly value: GuestbookEpochs };

/** An omitted past epoch may be trimmed; current, held and not-yet-accepted epochs may not. */
function retired(epochs: GuestbookEpochs, epoch: number): boolean {
  return epoch < epochs.current && !epochs.held.includes(epoch);
}

const epochsKey = ({ current, held }: GuestbookEpochs): string =>
  JSON.stringify([current, [...new Set(held)].sort((a, b) => a - b)]);

interface GuestbookRetentionOptions {
  store: Pick<ConcordEnvelopeStore, "partitions" | "retirePartition">;
  /** Accepted epochs; every change after {@link GuestbookRetention.start} rescans. */
  epochs$: GuestbookEpochSource;
  /** Release the cached handle and drain accepted higher-level reads of the exact partition. */
  retireReads(partition: string, epoch: number): Promise<void>;
  report(error: unknown): void;
}

/**
 * Reconcile aged-out local Guestbook generations. The database's durable
 * `closing` state is the retry journal; no account-wide media or key-value
 * removal is implied by a Guestbook retirement.
 */
export class GuestbookRetention {
  private work?: Promise<void>;
  private dirty = false;
  private stopped = false;
  private retiring?: string;
  private subscription?: Subscription;

  constructor(private readonly options: GuestbookRetentionOptions) {}

  /** New opens must not recreate an aged-out Guestbook or bypass an in-process retirement. */
  blocks(partition: string): boolean {
    const epoch = guestbookEpoch(partition);
    return this.retiring === partition || (epoch !== undefined && retired(this.options.epochs$.value, epoch));
  }

  /** Scan now and again whenever the accepted epochs change, until {@link dispose}. */
  // Changes only mark the serial scan dirty: switching would abandon, not cancel, an in-flight database retirement.
  start(): void {
    if (this.stopped || this.subscription) return;
    this.subscription = this.options.epochs$.pipe(map(epochsKey), distinctUntilChanged())
      .subscribe(() => this.refresh());
  }

  /** Rescan now, for example on an explicit cleanup retry. */
  refresh(): void {
    if (this.stopped) return;
    this.dirty = true;
    if (this.work) return;
    this.work = this.run().finally(() => {
      this.work = undefined;
      if (this.dirty) this.refresh();
    });
  }

  /** Stop new scans; already submitted database mutations keep their ownership. */
  dispose(): void {
    this.stopped = true;
    this.subscription?.unsubscribe();
  }

  /** Wait for outstanding reconciliation; the caller owns the overall drain deadline. */
  async drain(): Promise<void> {
    while (this.work) await this.work;
  }

  private async run(): Promise<void> {
    while (this.dirty && !this.stopped) {
      this.dirty = false;
      try {
        await this.scan();
      } catch (error) {
        this.options.report(error);
      }
    }
  }

  private async scan(): Promise<void> {
    const { store, epochs$, retireReads, report } = this.options;
    let cursor: string | undefined;
    for (let n = 0; n < maxPages && !this.stopped; n++) {
      const page = await store.partitions({ limit: pageSize, cursor, consistency: "reconcile" });
      for (const state of page.rows) {
        if (this.stopped) return;
        const partition = state.partition;
        const epoch = guestbookEpoch(partition);
        if (epoch === undefined || state.state === "erased") continue;
        const stillRetired = () => !this.stopped && retired(epochs$.value, epoch);
        if (state.state === "open" && !stillRetired()) continue;
        this.retiring = partition;
        try {
          await retireReads(partition, epoch);
          if (state.state === "closing" || stillRetired()) {
            await store.retirePartition({ partition, generation: state.generation }, stillRetired);
          }
        } catch (error) {
          // Leave the exact generation available to a later sweep, and do not
          // let a failed generation skip other partitions from this page.
          report(error);
        } finally {
          this.retiring = undefined;
        }
      }
      cursor = page.cursor;
      if (!cursor) return;
    }
    if (cursor && !this.stopped) throw new Error("Guestbook retirement partition scan exceeds its page budget");
  }
}
