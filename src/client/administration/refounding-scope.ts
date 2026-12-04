// The lifecycle and verified-view reads shared by Refounding preparation, publication and losing-root recovery
// (CORD-06 §3); preparation-only proof reads stay with the initiator. It owns the admission signal: aborting it abandons reads, never an accepted durable effect.
import { type ConcordKeys, deriveConcordKeys } from "../../helpers/keys.ts";
import type { CommunityState, JoinMaterial } from "../../types.ts";
import type { CommunityRuntime } from "../runtime/community-runtime.ts";
import { explicitAncestors } from "../sync/historical.ts";
import type { RefoundingProof } from "./refounding-proof.ts";
import type { Vac } from "./refounding-planner.ts";
import type { PendingRefoundingRecord } from "./refounding.ts";

/** A verified view's material, projections, and matching key capabilities. */
export interface RefoundingView {
  readonly keys: ConcordKeys;
  readonly state: CommunityState;
}

/** What Refounding reads of the community beyond the runtime's gates; `material` is optional for tests. */
export type RefoundingAuthority =
  & Pick<CommunityRuntime, "ready" | "assertActive">
  & Partial<Pick<CommunityRuntime, "material">>
  & {
    waitHydrated?(signal: AbortSignal): Promise<void>;
    current(): RefoundingView;
    /** Verify/cache just these two Control coordinates and route authenticated Dissolution first. `signal` aborts
     *  with the proof's reason, or with a coordinate-change reason once the preparation no longer matches. */
    restoreControl(current: ConcordKeys, prior: ConcordKeys, signal: AbortSignal): Promise<void>;
    vacFor(actor: string): Promise<Vac | undefined>;
    assertPrivateWrite(channelId: string): void;
  };

/** The admission lifecycle and verified-view reads of one community's Refounding owner. */
export class RefoundingScope {
  private readonly stop = new AbortController();
  private readonly preparation = new Set<Promise<unknown>>();

  /** Retain an actual uncancellable signer/build promise, not the race returned by {@link wait}. */
  ownPreparation<T>(value: Promise<T>): Promise<T> {
    this.preparation.add(value);
    // Install both handlers synchronously; even an abandoned late rejection remains observed.
    void value.then(
      () => this.preparation.delete(value),
      () => this.preparation.delete(value),
    );
    return value;
  }

  /** Keep the serialized admission slot until abandoned external preparation and any registered children settle. */
  async settlePreparation(): Promise<void> {
    while (this.preparation.size) await Promise.allSettled([...this.preparation]);
  }

  /** @param authority The community's gates, verified view and Control restoration. */
  constructor(private readonly authority: RefoundingAuthority) {}

  /** Aborts when admission closes. */
  get signal(): AbortSignal {
    return this.stop.signal;
  }

  /** Close admission and abort reads; returns false when it was already closed. */
  close(): boolean {
    if (this.stop.signal.aborted) return false;
    this.stop.abort();
    return true;
  }

  /** The error a closed scope rejects with. */
  closedError(): Error {
    // Preserve the owning Authority's distinction between dissolution and disposal.
    try {
      this.authority.assertActive();
    } catch (error) {
      if (error instanceof Error) return error;
    }
    return new Error("community disposed");
  }

  /** Throw when admission is closed or the community is no longer active. */
  assertActive(): void {
    if (this.stop.signal.aborted) throw this.closedError();
    this.authority.assertActive();
  }

  // Abandon only read/preparation work. This deliberately never races an accepted save,
  // ledger proposal, publish or removal; those effects may complete after cancellation.
  /** Wait for `value`, rejecting early when admission closes or `signal` aborts. */
  async wait<T>(value: Promise<T>, signal: AbortSignal = this.stop.signal): Promise<T> {
    let onAbort!: () => void;
    const abort = new Promise<never>((_resolve, reject) => {
      onAbort = () => reject(this.stop.signal.aborted ? this.closedError() : signal.reason);
      signal.addEventListener("abort", onAbort, { once: true });
      if (signal.aborted) onAbort();
    });
    try {
      return await Promise.race([value, abort]);
    } finally {
      signal.removeEventListener("abort", onAbort);
    }
  }

  /** The current verified view. */
  get view(): RefoundingView {
    return this.authority.current();
  }

  /** The installed material. */
  get material(): JoinMaterial {
    return this.view.keys.material;
  }

  /** Watch the installed Control route and its explicit ancestors for changes during preparation. */
  async watchControl(proof: RefoundingProof, stored?: PendingRefoundingRecord): Promise<void> {
    const { keys } = this.view;
    const routes = [keys, ...explicitAncestors(keys.material).map((material) => deriveConcordKeys(material, []))];
    await this.wait(
      proof.watchControl(routes, new Set(stored?.plan.compactionWraps.map(({ id }) => id))),
      proof.signal,
    );
  }

  /** Wait until the community is hydrated, when the authority can tell. */
  async waitHydrated(proof: RefoundingProof): Promise<void> {
    const wait = this.authority.waitHydrated;
    if (wait) await this.wait(wait(proof.signal), proof.signal);
    this.assertActive();
    proof.assertCurrent();
  }
}
