import type { JoinMaterial } from "../../types.ts";
import type { ConcordEnvelopeStore } from "./envelopes/store.ts";

const pageSize = 32;
const maxPages = 128;

function guestbookEpoch(partition: string): number | undefined {
  const match = /^guestbook@(0|[1-9]\d*)$/.exec(partition);
  if (!match) return undefined;
  const epoch = Number(match[1]);
  return Number.isSafeInteger(epoch) ? epoch : undefined;
}

/** An omitted past epoch may be trimmed; current, held and not-yet-accepted epochs may not. */
function retired(material: JoinMaterial, epoch: number): boolean {
  return epoch < material.root_epoch && !material.held_roots?.some((root) => root.epoch === epoch);
}

interface GuestbookRetentionOptions {
  store: Pick<ConcordEnvelopeStore, "partitions" | "retirePartition">;
  /** Return only durably accepted local material, not a proposed rotation. */
  material(): JoinMaterial;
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

  constructor(private readonly options: GuestbookRetentionOptions) {}

  /** New opens must not recreate an aged-out Guestbook or bypass an in-process retirement. */
  blocks(partition: string): boolean {
    const epoch = guestbookEpoch(partition);
    return this.retiring === partition || (epoch !== undefined && retired(this.options.material(), epoch));
  }

  /** Rescan after a durable material change, restart, or explicit cleanup retry. */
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
    const { store, material, retireReads, report } = this.options;
    let cursor: string | undefined;
    for (let n = 0; n < maxPages && !this.stopped; n++) {
      const page = await store.partitions({ limit: pageSize, cursor, consistency: "reconcile" });
      for (const state of page.rows) {
        if (this.stopped) return;
        const partition = state.partition;
        const epoch = guestbookEpoch(partition);
        if (epoch === undefined || state.state === "erased") continue;
        const stillRetired = () => !this.stopped && retired(material(), epoch);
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
