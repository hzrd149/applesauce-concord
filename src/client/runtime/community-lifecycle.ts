import { BehaviorSubject } from "rxjs";
import { asValueStream, type ValueStream } from "./value-stream.ts";

/** Where a community is in its one-way lifecycle: dissolution seals it, disposal ends it. */
export type CommunityLifecycleState = "active" | "sealed" | "disposed";

/** A teardown phase: sealing stops active transports and keeps held stores readable; disposal releases everything. */
export type CommunityTeardownPhase = "seal" | "dispose";

/**
 * The order sealing tears services down in (CORD-02 §9: keep held stores readable while stopping every active
 * transport). `"abort"` marks where {@link CommunityLifecycle.signal} aborts.
 */
export const COMMUNITY_SEAL_ORDER = [
  "rebroadcast",
  "signals",
  "writers",
  "refounding",
  "rekey-decryptions",
  "duties",
  "current-sync",
  "abort",
  "history",
  "data-sync",
  "live-receive",
  "rotation",
  "private-channels",
  "authority",
] as const;

/** The order disposal tears services down in; `"abort"` marks where {@link CommunityLifecycle.signal} aborts. */
export const COMMUNITY_DISPOSE_ORDER = [
  "guestbook-retention",
  "rebroadcast",
  "publisher",
  "ledger",
  "ingress",
  "signals",
  "writers",
  "authority",
  "terminal-proof",
  "envelopes",
  "channel-access",
  "membership",
  "rekey-decryptions",
  "media",
  "disposed",
  "channel-handles",
  "refounding",
  "history",
  "data-sync",
  "live-receive",
  "pins",
  "expiration",
  "source-retirements",
  "banlist",
  "duties",
  "abort",
  "current-sync",
  "transport",
  "extras",
  "rotation",
  "diagnostics",
  "private-channels",
  "channel-admissions",
] as const;

/** A named service slot in {@link COMMUNITY_SEAL_ORDER} or {@link COMMUNITY_DISPOSE_ORDER}. */
export type CommunityTeardownStep = Exclude<
  typeof COMMUNITY_SEAL_ORDER[number] | typeof COMMUNITY_DISPOSE_ORDER[number],
  "abort"
>;

/** What one service does when the community seals and when it is disposed. */
export interface CommunityTeardown {
  seal?(): void;
  dispose?(): void;
}

/** Construction options for {@link CommunityLifecycle}. */
export interface CommunityLifecycleOptions {
  /** Observes each teardown step as it runs, `"abort"` included; tests record the order with it. */
  trace?(phase: CommunityTeardownPhase, step: CommunityTeardownStep | "abort"): void;
}

const ORDERS: Record<CommunityTeardownPhase, readonly (CommunityTeardownStep | "abort")[]> = {
  seal: COMMUNITY_SEAL_ORDER,
  dispose: COMMUNITY_DISPOSE_ORDER,
};

/**
 * Owns a community's active/sealed/disposed state, the abort signal its background work runs under, and the teardown
 * every service registers once. Teardown runs in the fixed {@link COMMUNITY_SEAL_ORDER} / {@link
 * COMMUNITY_DISPOSE_ORDER}, independent of the order services were built in.
 */
export class CommunityLifecycle {
  /** The current lifecycle state; it only moves forward. */
  readonly state: ValueStream<CommunityLifecycleState>;
  private readonly current = new BehaviorSubject<CommunityLifecycleState>("active");
  private readonly controller = new AbortController();
  private readonly teardowns = new Map<CommunityTeardownStep, CommunityTeardown>();
  private wasSealed = false;

  constructor(private readonly options: CommunityLifecycleOptions = {}) {
    this.state = asValueStream(this.current);
  }

  /** Aborted once, on seal or dispose: every sync job the community runs is cancelled by it. */
  get signal(): AbortSignal {
    return this.controller.signal;
  }

  /** Neither sealed nor disposed. */
  get active(): boolean {
    return !this.wasSealed && this.current.value !== "disposed";
  }

  /** Sealed by dissolution; stays true after a later dispose. */
  get sealed(): boolean {
    return this.wasSealed;
  }

  /** Disposed; terminal. */
  get disposed(): boolean {
    return this.current.value === "disposed";
  }

  /** Throws once the community is dissolved or disposed. */
  assertActive(): void {
    if (!this.active) throw new Error(this.wasSealed ? "community dissolved" : "community disposed");
  }

  /**
   * Register one service's teardown, once per step.
   *
   * @param step The service's slot in the teardown orders.
   * @param teardown What it does on seal and on dispose.
   */
  own(step: CommunityTeardownStep, teardown: CommunityTeardown): void {
    if (this.teardowns.has(step)) throw new Error(`community teardown ${step} is already registered`);
    for (const phase of ["seal", "dispose"] as const) {
      if (teardown[phase] && !ORDERS[phase].includes(step)) {
        throw new Error(`community teardown ${step} has no ${phase} slot`);
      }
    }
    this.teardowns.set(step, teardown);
  }

  /** Steps in either order that no service has registered. */
  unregistered(): CommunityTeardownStep[] {
    const steps = new Set<CommunityTeardownStep | "abort">([...COMMUNITY_SEAL_ORDER, ...COMMUNITY_DISPOSE_ORDER]);
    steps.delete("abort");
    return [...steps].filter((step): step is CommunityTeardownStep => step !== "abort" && !this.teardowns.has(step));
  }

  /**
   * Seal once (dissolution): stop active transports while held stores stay readable. Runs even after a dispose, as a
   * late-verified dissolution still records the seal.
   *
   * @returns False when already sealed.
   */
  seal(): boolean {
    if (this.wasSealed) return false;
    this.wasSealed = true;
    if (this.current.value === "active") this.current.next("sealed");
    this.run("seal");
    return true;
  }

  /**
   * Dispose once; terminal.
   *
   * @returns False when already disposed.
   */
  dispose(): boolean {
    if (this.current.value === "disposed") return false;
    this.current.next("disposed");
    this.run("dispose");
    return true;
  }

  /**
   * Dispose after a failed construction: every registered step runs even when an earlier one throws, as the services
   * behind later steps may never have been created.
   *
   * @param report Receives each step that threw.
   * @returns False when already disposed.
   */
  abandon(report: (step: CommunityTeardownStep, error: unknown) => void): boolean {
    if (this.current.value === "disposed") return false;
    this.current.next("disposed");
    this.run("dispose", report);
    return true;
  }

  private run(phase: CommunityTeardownPhase, report?: (step: CommunityTeardownStep, error: unknown) => void): void {
    for (const step of ORDERS[phase]) {
      if (step === "abort") {
        this.options.trace?.(phase, step);
        this.controller.abort();
        continue;
      }
      const teardown = this.teardowns.get(step)?.[phase];
      if (!teardown) continue;
      this.options.trace?.(phase, step);
      if (!report) {
        teardown();
        continue;
      }
      try {
        teardown();
      } catch (error) {
        report(step, error);
      }
    }
  }
}
