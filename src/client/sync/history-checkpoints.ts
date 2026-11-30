import { sha256 } from "@noble/hashes/sha2.js";
import { bytesToHex } from "@noble/hashes/utils.js";
import type { PlaneInfo } from "../../helpers/keys.ts";
import type { ConcordEnvelopePartition } from "../storage/envelopes/store.ts";
import { type StreamBatch, SyncStreamError } from "./sync-stream.ts";

/** Internal scheduling receipt; coverage is deliberately separate from retry eligibility. */
interface HistoryCheckpoint {
  version: 1;
  attempt: string;
  startedAt: number;
  finishedAt: number | null;
  outcome: "running" | "partial" | "complete" | "failed";
}

/** No network coverage was observed in this session; a scheduling receipt is not relay evidence. */
export function unobservedHistoryBatch(): StreamBatch {
  return {
    arrivals: 0,
    decoded: 0,
    rejected: 0,
    duplicate: 0,
    retained: 0,
    confirmedRetained: 0,
    routeRejected: 0,
    unclassified: 0,
    persistenceFailed: 0,
    cancelled: false,
    complete: false,
    relays: {},
  };
}

/** Stable read identity, independent of relay availability and relay-set changes. */
export function historyReadScope(author: string, info: PlaneInfo): string {
  return bytesToHex(sha256(new TextEncoder().encode(JSON.stringify([
    author,
    info.type,
    info.communityId,
    info.owner,
    info.channelId,
    info.epoch,
    info.retiredAt,
    info.beforeMs,
    info.writerEpoch,
    info.readAddress,
    bytesToHex(info.convKey),
  ]))));
}

/**
 * Durable optional-history scheduling. Required authority reads never use this owner.
 * A deadline ends transport only; the operation must drain admitted writes before resolving.
 */
export class HistoryCheckpoints {
  private readonly running = new Map<string, Promise<StreamBatch | undefined>>();
  private readonly retried = new Set<string>();
  private retryRequested = false;

  constructor(
    private readonly partition: () => Promise<ConcordEnvelopePartition>,
    private readonly timeout = 30_000,
    private readonly now: () => number = Date.now,
  ) {}

  /** Bypass each known or subsequently discovered receipt once for this explicit retry. */
  retry(): void {
    this.retryRequested = true;
    this.retried.clear();
  }

  /** Deduplicate a read, remembering partial and failed finished attempts as well as complete ones. */
  run(
    scope: string,
    signal: AbortSignal,
    read: (signal: AbortSignal) => Promise<StreamBatch>,
  ): Promise<StreamBatch | undefined> {
    const existing = this.running.get(scope);
    if (existing) return existing;
    const work = this.execute(scope, signal, read).finally(() => this.running.delete(scope));
    this.running.set(scope, work);
    return work;
  }

  private async execute(
    scope: string,
    signal: AbortSignal,
    read: (signal: AbortSignal) => Promise<StreamBatch>,
  ): Promise<StreamBatch | undefined> {
    const partition = await this.partition();
    signal.throwIfAborted();
    const name = `history-sync:v1:${bytesToHex(sha256(new TextEncoder().encode(scope)))}`;
    const previous = await partition.checkpoint<HistoryCheckpoint>(name);
    signal.throwIfAborted();
    const force = this.retryRequested && !this.retried.has(scope);
    if (
      !force && previous?.version === 1 && Number.isFinite(previous.finishedAt) &&
      previous.finishedAt !== null && ["partial", "complete", "failed"].includes(previous.outcome)
    ) return undefined;
    const started: HistoryCheckpoint = {
      version: 1,
      attempt: crypto.randomUUID(),
      startedAt: this.now(),
      finishedAt: null,
      outcome: "running",
    };
    await partition.setCheckpoint(name, started, { compare: { expected: previous } });
    if (force) this.retried.add(scope);
    signal.throwIfAborted();
    const deadline = new AbortController();
    const timer = setTimeout(() => deadline.abort(), this.timeout);
    let batch: StreamBatch | undefined;
    let failure: unknown;
    try {
      batch = await read(AbortSignal.any([signal, deadline.signal]));
    } catch (error) {
      failure = error;
      if (error instanceof SyncStreamError) batch = error.batch;
    } finally {
      clearTimeout(timer);
    }
    // Shutdown/access changes leave a resumable receipt, even if transport was already done.
    if (!signal.aborted && (!batch?.cancelled || deadline.signal.aborted)) {
      const usable = batch && !batch.persistenceFailed && !batch.unclassified;
      const partial = batch && usable && (batch.confirmedRetained > 0 ||
        Object.values(batch.relays).some(({ state }) => state === "complete" || state === "incomplete"));
      await partition.setCheckpoint(
        name,
        {
          ...started,
          finishedAt: this.now(),
          outcome: usable && batch?.complete ? "complete" : partial ? "partial" : "failed",
        } satisfies HistoryCheckpoint,
        { compare: { expected: started } },
      );
    }
    if (failure) throw failure;
    return batch;
  }
}
