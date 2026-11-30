// The parts a sync job runs against, split so each reader depends only on what it uses.
import type { CommunityClock } from "../runtime/clock.ts";
import type { Debugger, EventStore } from "applesauce-core";
import type { NostrEvent } from "applesauce-core/helpers/event";
import type { RelayPool } from "applesauce-relay";
import type { ISigner } from "applesauce-signers";

import type { PlaneInfo } from "../../helpers/keys.ts";
import type { ControlVerification, DecodedEvent } from "../../types.ts";
import type { StreamSigners } from "../runtime/auth.ts";
import type { SyncInventory } from "./inventory.ts";

/** The stream-key holder a sync job registers keys into and answers relay AUTH with.
 *  {@link StreamSigners} satisfies it; a scope with transient AUTH keys may wrap one. */
export type SyncSigners = Pick<StreamSigners, "get" | "register" | "onAuthRequired">;

/** Per-route reporting of a routed plane event's commit outcome. */
export type SyncRouteOutcome = "retained" | "rejected" | "unclassified";

/**
 * The long-lived transport one scope syncs over. A community builds it once and holds it;
 * relay AUTH is answered by `signers.onAuthRequired`.
 */
export interface SyncTransport {
  /** Relay pool every plane fetch and live subscription runs on. */
  pool: RelayPool;
  /** This scope's own pubkey→signer holder (D-02/D-06) — never shared across
   *  engines, so two scopes on the same relay never cross-authenticate. Its
   *  `onAuthRequired` is invoked by the relay when it refuses THIS operation. */
  signers: SyncSigners;
  /** Wrap-level store: dedups kind-1059 wraps and doubles as the NIP-77 local store. */
  eventStore: EventStore;
  /** Durable wrap inventory and local evidence replay, when backed by scoped envelope storage. */
  inventory?: SyncInventory;
  /** The relays to sync, already merged with any transport-only extras. A held transport
   *  exposes this as a live getter; each job reads it once, and spreading copies a snapshot. */
  relays: string[];
  /** The sync-scoped debug logger. */
  logger: Debugger;
  /** The `:sync:decode` child logger for per-dropped-wrap detail (D-07), derived once
   *  alongside `logger` — never re-`.extend()`d inside a decode loop. */
  decodeLogger: Debugger;
}

/** Cancellation inputs a public sync call accepts. */
export interface SyncCancellation {
  /** Aborts the job: in-flight relay reads stop and the walk ends at its next step. */
  signal?: AbortSignal;
  /** @deprecated Pass `signal`. Still honoured: returning false aborts the job. It is checked when the job starts,
   *  between epochs, before each routed event and after each read; without `onCancel`, the public sync functions
   *  also poll it every 50ms while the job runs, so a read in flight against a silent relay still stops. */
  alive?: () => boolean;
  /** @deprecated Pass `signal`. Still honoured: the registered callback aborts the job. */
  onCancel?: (cancel: () => void) => () => void;
}

/** Where decoded plane events go. */
export interface PlaneIngress {
  /** Route one decoded plane event into its plane's RumorStore (the community applies
   *  the CORD-03 channel binding). */
  route: (
    info: PlaneInfo,
    decoded: DecodedEvent,
    report?: (outcome: SyncRouteOutcome) => void,
    wrap?: NostrEvent,
  ) => void | Promise<void>;
}

/** Authority inputs only an epoch walk reads; build them lazily, at the walk, since
 *  `controlHistory` is the decoded Control history. */
export interface EpochWalkInputs {
  /** Same-community verified continuity restored after cache truncation. */
  controlVerification?: ControlVerification;
  /** Already authenticated control history belonging to this community. */
  controlHistory?: DecodedEvent[];
  /** The user's signer. NIP-44 support decides whether the walk can follow a rotation at
   *  all — without it the walk stops at `"cannot-follow"` rather than failing. */
  signer: ISigner;
  /** The logged-in user's hex pubkey. */
  self: string;
  /** The community clock Control folds judge time-bounded evidence against; the wall clock when omitted. */
  now?: CommunityClock;
}

/** A finite read over a transport, cancelled by its `signal`: what author-batch fetches need. */
export interface SyncRead extends SyncTransport {
  /** Aborts the read: in-flight relay reads stop and pending work is skipped. */
  signal: AbortSignal;
}

/** A public context with its deprecated cancellation callbacks adapted to one `signal`. */
export interface AdaptedSyncCancellation {
  /** Aborted by the caller's `signal`, its `onCancel` registration, or a failed `alive()` poll. */
  readonly signal: AbortSignal;
  /** Consult the deprecated `alive()` poll, aborting {@link signal} when it reports false.
   *  @returns Whether the job is cancelled. */
  poll(): boolean;
  /** Release the `onCancel` registration and stop any `alive()` polling. */
  dispose(): void;
}

/**
 * Adapt a public context's cancellation inputs to one signal at the API boundary.
 * @param input The caller's `signal` and deprecated `alive`/`onCancel` callbacks.
 * @returns The adapted signal, a poll for `alive`, and the registration release.
 */
export function adaptSyncCancellation(input: SyncCancellation): AdaptedSyncCancellation {
  const { alive, onCancel } = input;
  if (!alive && !onCancel) {
    const signal = input.signal ?? new AbortController().signal;
    return { signal, poll: () => signal.aborted, dispose: () => {} };
  }
  const controller = new AbortController();
  const signal = input.signal ? AbortSignal.any([input.signal, controller.signal]) : controller.signal;
  const poll = () => {
    if (!signal.aborted && alive?.() === false) controller.abort();
    return signal.aborted;
  };
  const release = onCancel?.(() => controller.abort());
  poll();
  // A bare `alive()` has no push notification: poll it at the boundary so in-flight reads still stop.
  let timer: ReturnType<typeof setInterval> | undefined;
  const stopPolling = () => {
    if (timer !== undefined) clearInterval(timer);
    timer = undefined;
    signal.removeEventListener("abort", stopPolling);
  };
  if (alive && !onCancel && !signal.aborted) {
    timer = setInterval(poll, 50);
    signal.addEventListener("abort", stopPolling, { once: true });
  }
  return {
    signal,
    poll,
    dispose: () => {
      stopPolling();
      release?.();
    },
  };
}
