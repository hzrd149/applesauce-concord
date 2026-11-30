import { type Observable, type Observer, Subject } from "rxjs";
import type { RekeyCandidateDiagnostic } from "../../helpers/keys.ts";
import { shouldAdoptRotation } from "../../helpers/rekey.ts";
import type { RotationDiagnostic } from "../runtime/rotation-diagnostic.ts";

export type RotationOutcome<T> =
  | { kind: "adopt"; next: T; epoch: number; diagnostics?: RekeyCandidateDiagnostic[] }
  | { kind: "removed"; epoch: number; diagnostics?: RekeyCandidateDiagnostic[] }
  | { kind: "none"; diagnostics?: RekeyCandidateDiagnostic[] };

export interface RotationCoordinatorOptions<T> {
  scopeId: string;
  read: () => Promise<RotationOutcome<T>>;
  keyOf: (next: T) => Uint8Array;
  /** False cancels an obsolete completion without settling its candidate. */
  adopt: (next: T) => void | boolean | Promise<void | boolean>;
  remove: () => void | Promise<void>;
  fetch?: () => void | Promise<void>;
  onFatal: (cause: unknown) => void;
  /** Also receives each decision, so a parent can surface several coordinators on one stream it owns. */
  diagnostics?: Pick<Observer<RotationDiagnostic>, "next">;
  maxAttempts?: number;
  lifetimeMs?: number;
  now?: () => number;
}

const RECONCILABLE = new Set<RekeyCandidateDiagnostic["reason"]>([
  "incomplete",
  "inconsistent",
  "continuity-gap",
  "citation-missing",
  "citation-mismatch",
  "decrypt-failed",
]);

/** Serializes rotation folds while keeping bounded candidate fetches independent. */
export class RotationCoordinator<T> {
  private serial = Promise.resolve();
  private readonly latches = new Map<number, Uint8Array>();
  private readonly fetches = new Map<string, { attempts: number; started: number; running: boolean }>();
  private readonly exhausted = new Set<string>();
  private readonly reportedConflicts = new Set<string>();
  private queued = false;
  private disposed = false;
  private replacementRevision = 0;
  private readonly diagnostics = new Subject<RotationDiagnostic>();
  /** This coordinator's decisions; completes on {@link dispose}. */
  readonly diagnostics$: Observable<RotationDiagnostic> = this.diagnostics.asObservable();

  constructor(private readonly opts: RotationCoordinatorOptions<T>) {}

  private report(diagnostic: RotationDiagnostic): void {
    this.diagnostics.next(diagnostic);
    this.opts.diagnostics?.next(diagnostic);
  }

  notify(): void {
    if (this.disposed || this.queued) return;
    this.queued = true;
    this.serial = this.serial.then(() => {
      this.queued = false;
      return this.evaluate();
    }).catch((cause) => this.opts.onFatal(cause));
  }

  /** Resolves after all evaluations currently queued on the serialized fold lane. */
  async idle(): Promise<void> {
    let pending: Promise<void>;
    do {
      pending = this.serial;
      await pending;
    } while (pending !== this.serial);
  }

  latch(epoch: number, key: Uint8Array): void {
    if (shouldAdoptRotation(this.latches.get(epoch), key)) this.latches.set(epoch, key);
  }

  /** @internal Re-anchor same-epoch comparison after a guarded correction changed its authenticated parent. */
  replaceLatch(epoch: number, key: Uint8Array): void {
    this.replacementRevision++;
    this.latches.set(epoch, key);
  }

  dispose(): void {
    this.disposed = true;
    this.diagnostics.complete();
  }

  /** Calls {@link dispose} so `using` declarations release this at scope exit. */
  [Symbol.dispose](): void {
    this.dispose();
  }

  private async evaluate(): Promise<void> {
    if (this.disposed) return;
    const revision = this.replacementRevision;
    const outcome = await this.opts.read();
    if (this.disposed || revision !== this.replacementRevision) return;
    for (const diagnostic of outcome.diagnostics ?? []) {
      // Accepted D-13: parked pair conflicts keep evidence and held reads without
      // flooding diagnostics on every store/authority notification.
      if (diagnostic.reason === "paired-control-conflict") {
        if (this.reportedConflicts.has(diagnostic.candidateId)) continue;
        if (this.reportedConflicts.size >= 128) continue;
        this.reportedConflicts.add(diagnostic.candidateId);
      }
      this.report({ scopeId: this.opts.scopeId, ...diagnostic });
      if (diagnostic.status === "parked" && RECONCILABLE.has(diagnostic.reason)) this.reconcile(diagnostic);
    }
    if (this.disposed || outcome.kind === "none") return;
    if (outcome.kind === "removed") return void (await this.opts.remove());
    const candidate = this.opts.keyOf(outcome.next);
    const latched = this.latches.get(outcome.epoch);
    if (!shouldAdoptRotation(latched, candidate)) return;
    const committed = await this.opts.adopt(outcome.next);
    if (this.disposed || committed === false || revision !== this.replacementRevision) return;
    // A failed transition did not settle the candidate. Keep the prior latch so
    // the exact same lower sibling remains retryable after local recovery.
    this.latch(outcome.epoch, candidate);
  }

  private reconcile(diagnostic: RekeyCandidateDiagnostic): void {
    if (!this.opts.fetch) return;
    const pin = diagnostic.reason === "citation-missing" || diagnostic.reason === "citation-mismatch"
      ? diagnostic.reason
      : "set";
    const id = `${diagnostic.candidateId}:${pin}`;
    if (this.exhausted.has(id)) return;
    const now = (this.opts.now ?? Date.now)();
    const state = this.fetches.get(id) ?? { attempts: 0, started: now, running: false };
    if (state.running) return;
    const maxAttempts = this.opts.maxAttempts ?? 3;
    const lifetimeMs = this.opts.lifetimeMs ?? 8_000;
    if (state.attempts >= maxAttempts || now - state.started >= lifetimeMs) {
      this.report({
        scopeId: this.opts.scopeId,
        candidateId: diagnostic.candidateId,
        status: "rejected",
        reason: "reconciliation-exhausted",
        attempt: state.attempts,
      });
      this.fetches.delete(id);
      this.exhausted.add(id);
      return;
    }
    state.running = true;
    state.attempts++;
    this.fetches.set(id, state);
    void Promise.resolve(this.opts.fetch())
      .then(() => {
        if (!this.disposed) this.notify();
      })
      .catch((cause) => {
        if (this.disposed) return;
        this.report({
          scopeId: this.opts.scopeId,
          candidateId: diagnostic.candidateId,
          status: "parked",
          reason: diagnostic.reason,
          attempt: state.attempts,
          cause,
        });
      })
      .finally(() => {
        state.running = false;
      });
  }
}
