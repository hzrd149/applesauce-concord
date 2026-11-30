import type { Observable } from "rxjs";
import { canonicalJson } from "../../helpers/community-list.ts";
import type { ControlPendingEvidence, DecodedEvent } from "../../types.ts";

/** Per-wave acquisition ownership shared by incremental and final exact-pin recovery. */
export interface ControlRecoveryScope {
  /** Stop fetching, but drain any evidence write already admitted. */
  signal: AbortSignal;
  /** Claim only previously unrequested exact (request, author) pairs. */
  claim(author: string, pending: readonly ControlPendingEvidence[]): readonly ControlPendingEvidence[];
  /** Release this job's unresolved claims after a physically settled failed/incomplete read; never refund budget. */
  release(author: string, pending: readonly ControlPendingEvidence[]): void;
  /** Retain successfully persisted exact-source evidence in the bounded epoch attempt. */
  retain(event: DecodedEvent): void;
}

/** One coalesced latest snapshot and one physically drainable recovery job; no queue of pending snapshots. */
export interface PendingControlRecovery {
  /** Await the running job and any coalesced successor; propagate acquisition failure. */
  drain(): Promise<void>;
  /** Unsubscribe and cancel acquisition before draining admitted writes. */
  stop(): Promise<void>;
}

/** Observe computed exact dependencies without refolding Control or interpreting an absent result as proof. */
export function observePendingControl(
  pending$: Observable<readonly ControlPendingEvidence[]>,
  recover: (pending: readonly ControlPendingEvidence[], signal: AbortSignal) => Promise<unknown>,
  signal: AbortSignal,
): PendingControlRecovery {
  let latest: readonly ControlPendingEvidence[] = [];
  let identity = "";
  let dirty = false;
  let stopped = signal.aborted;
  let running: Promise<void> | undefined;
  let active: AbortController | undefined;
  let activeKeys: ReadonlySet<string> | undefined;
  let failure: { cause: unknown } | undefined;
  const eligible = (request: ControlPendingEvidence): boolean =>
    (request.reason === "missing-pin" || request.reason === "pin-mismatch" || request.reason === "chain-gap") &&
    (request.version !== undefined || request.hash !== undefined);
  // Only these fields select decoded proof. Actor/reason describe the blocked action, not the acquisition.
  const requestKey = (request: ControlPendingEvidence): string =>
    canonicalJson([request.eid, request.version, request.hash]);
  const pump = (): void => {
    if (running || stopped || failure) return;
    running = Promise.resolve().then(async () => {
      while (dirty && !stopped && !failure) {
        dirty = false;
        const snapshot = latest;
        if (!snapshot.length) continue;
        const job = active = new AbortController();
        activeKeys = new Set(snapshot.map(requestKey));
        try {
          await recover(snapshot, AbortSignal.any([signal, job.signal]));
        } catch (cause) {
          if (!job.signal.aborted && !signal.aborted) failure = { cause };
        } finally {
          active = undefined;
          activeKeys = undefined;
        }
      }
    }).finally(() => {
      running = undefined;
      if (dirty) pump();
    });
  };
  const subscription = pending$.subscribe({
    next: (pending) => {
      if (stopped || failure) return;
      // Inspect the full eligible input before capping the queued snapshot: additions must not evict a
      // still-needed active selector. Keep the running read's selectors fixed, even across partial removals.
      if (active && !pending.some((request) => eligible(request) && activeKeys?.has(requestKey(request)))) {
        active.abort();
      }
      // Same existing batch bound as authorityDependencyRequests; even EMPTY replaces stale queued work.
      const requests = [
        ...new Map(
          pending.filter(eligible).map((request) => [requestKey(request), request]),
        ).entries(),
      ].sort(([a], [b]) => a.localeCompare(b))
        .slice(0, 64);
      const next = canonicalJson(requests.map(([key]) => key));
      if (next === identity) return;
      identity = next;
      latest = requests.map(([, request]) => request);
      dirty = true;
      pump();
    },
    error: (cause: unknown) => {
      failure = { cause };
      active?.abort();
    },
  });
  const stop = (): void => {
    stopped = true;
    latest = [];
    dirty = false;
    active?.abort();
    subscription.unsubscribe();
    signal.removeEventListener("abort", stop);
  };
  signal.addEventListener("abort", stop, { once: true });
  if (signal.aborted) stop();
  const drain = async (): Promise<void> => {
    while (running) await running;
    if (failure) throw failure.cause;
  };
  return {
    drain,
    stop: async () => {
      stop();
      await drain();
    },
  };
}
