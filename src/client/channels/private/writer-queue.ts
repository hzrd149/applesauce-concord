import type { NostrEvent } from "applesauce-core/helpers/event";
import { EPHEMERAL_GIFT_WRAP_KIND } from "../../../helpers/gift-wrap.ts";
import { INGESTION_BUFFER_BYTES } from "../../sync/processing-lane.ts";
import type { PrivateChannelJobs } from "./jobs.ts";
import type { PrivateChannelScope } from "./scope.ts";
import type { PrivateChannelState } from "./state.ts";

/** Most serialized bytes of live writer wraps waiting for admission at once. */
const MAX_PENDING_BYTES = INGESTION_BUFFER_BYTES;

/** What {@link PrivateWriterQueue} tracks work through and recovers with. */
export interface PrivateWriterQueueOptions extends Pick<PrivateChannelScope, "failed"> {
  readonly state: Readonly<Pick<PrivateChannelState, "disposed">>;
  readonly jobs: Pick<PrivateChannelJobs, "track">;
  /**
   * Run after already queued work when a durable live wrap overflowed ingress: the dropped wraps must be read again
   * from relays.
   */
  readonly resync: () => Promise<void>;
  /** Byte budget for buffered live wraps; processing concurrency is always one. */
  readonly maxPendingBytes?: number;
}

/**
 * One serial lane for writer and access admissions, so a channel's writer evidence commits in arrival order. Live
 * wraps wait in memory within a byte budget; overflow schedules a drained relay re-read.
 */
export class PrivateWriterQueue {
  private work: Promise<void> = Promise.resolve();
  private gap?: Promise<void>;
  private readonly pending = new Set<string>();
  private pendingBytes = 0;
  private gaps = 0;

  /** @param options What the queue tracks work through and recovers with. */
  constructor(private readonly options: PrivateWriterQueueOptions) {}

  /** Run `task` after every earlier task; skipped once the engine is disposed. */
  queue(task: () => Promise<void>): Promise<void> {
    const run = this.work.then(async () => {
      if (!this.options.state.disposed) await task();
    });
    this.work = run.catch(() => {});
    return this.options.jobs.track(run);
  }

  /** Queue the admission of one live wrap, once per wrap id, within the ingress budget. */
  enqueue(wrap: NostrEvent, task: () => Promise<void>): void {
    const { jobs, failed } = this.options;
    if (this.pending.has(wrap.id)) return;
    const bytes = new TextEncoder().encode(JSON.stringify(wrap)).length;
    if (this.pendingBytes + bytes > (this.options.maxPendingBytes ?? MAX_PENDING_BYTES)) {
      failed(new Error("Private writer ingress overflow; history reconciliation required"));
      if (wrap.kind !== EPHEMERAL_GIFT_WRAP_KIND) {
        this.gaps++;
      }
      if (wrap.kind !== EPHEMERAL_GIFT_WRAP_KIND && !this.gap) {
        const job = jobs.track(this.recover());
        this.gap = job;
        void job.catch((error) => failed(error)).finally(() => {
          if (this.gap === job) this.gap = undefined;
        });
      }
      return;
    }
    this.pending.add(wrap.id);
    this.pendingBytes += bytes;
    void this.queue(task).catch((cause) => failed(cause)).finally(() => {
      this.pending.delete(wrap.id);
      this.pendingBytes -= bytes;
    });
  }

  private async recover(): Promise<void> {
    let observed: number;
    do {
      observed = this.gaps;
      await this.work;
      if (this.options.state.disposed) return;
      await this.options.resync();
    } while (observed !== this.gaps);
  }
}
