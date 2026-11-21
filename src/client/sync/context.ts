// The parts a sync job runs against, split so each reader depends only on what it uses.
import type { Debugger, EventStore } from "applesauce-core";
import type { NostrEvent } from "applesauce-core/helpers/event";
import type { RelayPool } from "applesauce-relay";
import type { ISigner } from "applesauce-signers";

import type { PlaneInfo } from "../../helpers/keys.ts";
import type { ControlVerification, DecodedEvent } from "../../types.ts";
import type { StreamSigners } from "../runtime/auth.ts";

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
  /** The relays to sync, already merged with any transport-only extras. A held transport
   *  exposes this as a live getter; each job reads it once, and spreading copies a snapshot. */
  relays: string[];
  /** The sync-scoped debug logger. */
  logger: Debugger;
  /** The `:sync:decode` child logger for per-dropped-wrap detail (D-07), derived once
   *  alongside `logger` — never re-`.extend()`d inside a decode loop. */
  decodeLogger: Debugger;
}

/** Cooperative cancellation for one sync job. */
export interface SyncCancellation {
  /** Cooperative cancellation: return false to abort the walk between epochs. */
  alive?: () => boolean;
  /** Registers immediate transport cancellation and returns listener cleanup.
   * Manual contexts without this callback retain cooperative `alive` polling. */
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
}

/** A finite read over a transport: what author-batch fetches need. */
export type SyncRead = SyncTransport & SyncCancellation;
