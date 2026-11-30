import type { Observable } from "rxjs";
import {
  type ConcordEnvelopeDatabase,
  type EnvelopeScope,
  type PartitionLease,
  StalePartitionLeaseError,
} from "./database.ts";
import type { PendingWriteOverlay } from "./pending-overlay.ts";
import { valueBytes } from "./query.ts";
import {
  type EnvelopeDrain,
  type EnvelopeLane,
  EnvelopeOperationError,
  EnvelopeScheduler,
  type EnvelopeSchedulerOptions,
  type Ticket,
  type Work,
} from "./scheduler.ts";

/** Optional caller deadline and work priority. */
export interface EnvelopeWorkOptions {
  priority?: EnvelopeLane | "live" | "history";
  signal?: AbortSignal;
  timeoutMs?: number;
  /**
   * Start this read only after every earlier-submitted write to its own partition has physically settled. It does not
   * wait for community-wide work (generation binding, partition reset or lifecycle writes); lease and generation
   * fencing cover those. A write whose outcome went unknown keeps its partition blocked until it physically settles,
   * so such a read waits until its own timeout or until the store is replaced.
   */
  afterWrites?: boolean;
}

/** One scheduled database call; a `writeKey` makes it a mutation tracked for unknown outcomes. */
export interface ScheduledWork<T> {
  run: () => Promise<T>;
  /** Snapshot whose serialized size is charged when `bytes` is omitted. */
  input?: unknown;
  bytes?: number;
  options?: EnvelopeWorkOptions;
  lane: EnvelopeLane;
  writeKey?: string;
  after?: string;
  id?: string;
}

/** Map caller priority aliases onto a scheduler lane. */
export function workLane(options: EnvelopeWorkOptions, fallback: EnvelopeLane): EnvelopeLane {
  if (options.priority === "live") return "ingest";
  if (options.priority === "history") return "background";
  return options.priority ?? fallback;
}

/** Durability uncertainty of a failed operation. */
export function errorStatus(error: unknown): "rejected" | "unknown" {
  return error instanceof EnvelopeOperationError ? error.status : "rejected";
}

/** Community-generation-bound facade submitting every database call through the concurrency-limited scheduler. */
export class ScheduledEnvelopeReader {
  /** Settles with the community generation the store bound at construction. */
  private initialGeneration: Promise<string>;
  private boundGeneration?: string;
  get generation(): Promise<string> {
    return this.boundGeneration === undefined ? this.initialGeneration : Promise.resolve(this.boundGeneration);
  }
  /** Emits when released capacity lets work refused for capacity be retried. */
  readonly capacity$: Observable<void>;
  private readonly scheduler: EnvelopeScheduler;
  private readonly knownLeases = new WeakSet<PartitionLease>();

  /** Bind immediately to the current community generation, including when no partitions have been requested. */
  constructor(
    private readonly database: ConcordEnvelopeDatabase,
    private readonly overlay: PendingWriteOverlay,
    options: EnvelopeSchedulerOptions,
  ) {
    this.scheduler = new EnvelopeScheduler(options);
    this.capacity$ = this.scheduler.capacity$;
    this.initialGeneration = this.scheduler.submit({
      id: crypto.randomUUID(),
      lane: "authority",
      bytes: 0,
      // The adapter may create the durable root record in this transaction.
      writeKey: "\0community",
      immediate: true,
      // The single generation bind does not consume caller admission capacity.
      bootstrap: true,
      run: async () => {
        const state = await database.communityState();
        if (state.state !== "open") throw new StalePartitionLeaseError();
        // A caller deadline cannot invalidate the original binding. Accept its
        // late success, never issue a fresh bind that could cross an erase fence.
        this.boundGeneration = state.generation;
        return state.generation;
      },
    }).result;
    // Construction may outlive an adapter failure without any caller ever opening a partition.
    void this.generation.catch(() => {});
  }

  /** Submit raw scheduler work whose admission the caller tracks itself. */
  submit<T>(work: Work<T>): Ticket<T> {
    return this.scheduler.submit(work);
  }

  /** Remember a lease allocated by this store so later writes skip the generation recheck. */
  own(lease: PartitionLease): void {
    this.knownLeases.add(lease);
  }

  /** Reuse an owned lease or confirm that a foreign one is still the open generation. */
  async boundLease(lease: PartitionLease, generation: string = lease.generation): Promise<PartitionLease> {
    if (this.knownLeases.has(lease)) return lease;
    const snapshot = { partition: lease.partition, generation };
    const current = await this.database.partitionState(snapshot.partition, await this.generation);
    if (current?.generation !== snapshot.generation || current?.state !== "open") throw new StalePartitionLeaseError();
    return snapshot;
  }

  /** Schedule a call; a mutation with an unknown outcome marks its partition uncertain until it settles. */
  work<T>(work: ScheduledWork<T>): Promise<T> {
    const { run, writeKey, options = {} } = work;
    const id = work.id ?? crypto.randomUUID();
    let finished = false;
    const result = this.scheduler.submit({
      id,
      lane: workLane(options, work.lane),
      bytes: work.bytes ?? valueBytes(work.input),
      run,
      writeKey,
      after: work.after,
      signal: options.signal,
      timeoutMs: options.timeoutMs,
      settled: writeKey
        ? () => {
          finished = true;
          this.overlay.writeSettled(id);
        }
        : undefined,
    }).result;
    if (!writeKey) return result;
    return result.catch((error: unknown) => {
      if (!finished && errorStatus(error) === "unknown") this.overlay.writeUnknown(id, writeKey);
      throw error;
    });
  }

  /** Schedule a read on cloned arguments, bound to the store's community generation. */
  read<A, T>(
    scope: EnvelopeScope,
    read: (scope: EnvelopeScope, input: A) => Promise<T>,
    input: A,
    options: EnvelopeWorkOptions,
    lane: EnvelopeLane,
  ): Promise<T> {
    const snapshot = structuredClone(scope);
    const args = structuredClone(input);
    return this.work({
      run: async () => read({ ...snapshot, communityGeneration: await this.generation }, args),
      input: [snapshot, args],
      options,
      lane,
      after: options.afterWrites ? snapshot.partition : undefined,
    });
  }

  /** Close admission and cancel reads; already accepted mutations stay owned. */
  dispose(): void {
    this.scheduler.dispose();
  }

  /** Wait for owned work until an absolute epoch-millisecond deadline. */
  drain(deadline?: number): Promise<EnvelopeDrain> {
    return this.scheduler.drain(deadline);
  }
}
