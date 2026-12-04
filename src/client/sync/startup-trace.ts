import type { Debugger } from "applesauce-core";

/** Internal diagnostic vocabulary, not a readiness or protocol-completeness contract. */
export type StartupPhase =
  | "startup"
  | "authority"
  | "terminal-restore"
  | "membership-replay"
  | "dependency-recovery"
  | "replay"
  | "capability"
  | "auth-handler"
  | "request"
  | "relay"
  | "dependencies"
  | "drain"
  | "preflight"
  | "commit"
  | "usable"
  | "authoritative";

type Outcome =
  | "started"
  | "finished"
  | "complete"
  | "incomplete"
  | "error"
  | "cancelled"
  | "skipped"
  | "pending"
  | "checking"
  | "loading"
  | "accepted"
  | "rejected"
  | "limited";

type Failure = "auth" | "timeout" | "other";
const AUTH_ERRORS = new Set([
  "AuthRequiredError",
  "AuthHandlerError",
  "AuthTimeoutError",
  "RelayAuthChallengeTimeoutError",
  "RelayAuthChallengeChangedError",
  "RelayAuthChallengeStaleError",
]);

/** Recognize installed SDK categories without retaining or logging an error's payload. */
export function startupFailure(error: unknown): Failure {
  try {
    if (!(error instanceof Error)) return "other";
    if (AUTH_ERRORS.has(error.name)) return "auth";
    if (
      error.name === "TimeoutError" || error.name === "RelayFirstResponseTimeoutError" ||
      error.message.startsWith("Sync loader timed out waiting for progress from ")
    ) return "timeout";
  } catch {
    // Even an unusual error accessor cannot affect the protocol path.
  }
  return "other";
}

/** Only scalar, non-secret categories may cross this diagnostic boundary. */
export interface StartupRecord {
  run: number;
  scope: "startup" | "authority" | "stream" | "material";
  atMs: number;
  elapsedMs: number;
  phase: StartupPhase;
  outcome: Outcome;
  relay?: number;
  count?: number;
  reason?: "chain-gap" | "missing-pin" | "pin-mismatch";
  failure?: Failure;
}

let nextRun = 0;
const RECORD_LIMIT = 256;
const COUNT_LIMIT = 65_535;
const quiet: Debugger = Object.assign(() => {}, {
  enabled: false,
  namespace: "",
  extend: (): Debugger => quiet,
});

/**
 * Bounded, best-effort records through the existing debug logger. No event, error, URL or key is serialized.
 * Each instance is one owned attempt; elapsed time is monotonic and independent of the protocol fold clock.
 * Span completion describes local work only, never EOSE, successful AUTH, or complete authority.
 */
export class StartupTrace {
  private readonly run = ++nextRun;
  private readonly started: number;
  private emitted = 0;
  private readonly log: Debugger;
  private readonly wall: () => number;
  private readonly monotonic: () => number;
  private readonly scope: StartupRecord["scope"];

  constructor(
    log: Debugger,
    options: {
      scope?: StartupRecord["scope"];
      wall?: () => number;
      monotonic?: () => number;
    } = {},
  ) {
    try {
      this.log = log.extend("startup");
    } catch {
      this.log = quiet;
    }
    this.wall = options.wall ?? Date.now;
    this.monotonic = options.monotonic ?? (() => performance.now());
    this.scope = options.scope ?? "stream";
    this.started = this.monotonic();
  }

  private get enabled(): boolean {
    try {
      return this.log.enabled;
    } catch {
      return false;
    }
  }

  mark(
    phase: StartupPhase,
    outcome: Outcome,
    fields: Pick<StartupRecord, "relay" | "count" | "reason" | "failure"> = {},
  ): void {
    if (!this.enabled || this.emitted > RECORD_LIMIT) return;
    try {
      const limited = this.emitted++ === RECORD_LIMIT;
      // Deliberately copy an allowlist, not a caller object that might acquire sensitive fields.
      const record: StartupRecord = {
        run: this.run,
        scope: this.scope,
        atMs: this.wall(),
        elapsedMs: Math.max(0, this.monotonic() - this.started),
        phase,
        outcome: limited ? "limited" : outcome,
        ...(fields.relay === undefined || fields.relay < 0 ? {} : { relay: this.count(fields.relay) }),
        ...(fields.count === undefined ? {} : { count: this.count(fields.count) }),
        ...(
          fields.reason === "chain-gap" || fields.reason === "missing-pin" || fields.reason === "pin-mismatch"
            ? { reason: fields.reason }
            : {}
        ),
      };
      if (fields.failure === "auth" || fields.failure === "timeout" || fields.failure === "other") {
        record.failure = fields.failure;
      }
      this.log("startup %j", record);
    } catch {
      // A logger must never change routing, readiness, cancellation or publication.
    }
  }

  private count(value: number): number {
    return Number.isFinite(value) ? Math.min(COUNT_LIMIT, Math.max(0, Math.floor(value))) : COUNT_LIMIT;
  }

  /** Observe an existing synchronous/Promise operation without replacing its return value or exception. */
  watch<T>(phase: StartupPhase, run: () => T, fields: Pick<StartupRecord, "relay" | "count"> = {}): T {
    if (!this.enabled) return run();
    this.mark(phase, "started", fields);
    try {
      const value = run();
      void Promise.resolve(value).then(
        () => this.mark(phase, "finished", fields),
        (error) => this.mark(phase, "error", { ...fields, failure: startupFailure(error) }),
      );
      return value;
    } catch (error) {
      this.mark(phase, "error", { ...fields, failure: startupFailure(error) });
      throw error;
    }
  }
}
