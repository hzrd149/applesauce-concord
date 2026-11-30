// CORD-05 §1 root authentication: before a join is persisted, the owner's genesis metadata edition must open under
// the delivered keys, so a bundle cannot pair a real Community's identity with an attacker-chosen root.

import type { Debugger, EventStore } from "applesauce-core";
import type { RelayPool } from "applesauce-relay";
import type { ISigner } from "applesauce-signers";

import { StreamSigners } from "../runtime/auth.ts";
import { syncAuthorBatch } from "../sync/sync-batch.ts";
import { decodeReceivedWrap } from "../sync/receive.ts";
import { createGenesisAnchorTracker } from "../../helpers/control.ts";
import { GIFT_WRAP_KIND } from "../../helpers/gift-wrap.ts";
import { deriveConcordKeys, type PlaneInfo } from "../../helpers/keys.ts";
import type { DecodedEvent, JoinMaterial } from "../../types.ts";

/**
 * Thrown when a join cannot authenticate the delivered `community_root` (CORD-05 §1). `reason` is `"unreachable"` when
 * no relay completed the Control Plane read, `"empty"` when it held nothing under the delivered keys, and
 * `"no-anchor"` when it held editions but none proving the owner's genesis. Nothing was persisted or published, so
 * the join can be retried later.
 */
export class CommunityRootUnverifiedError extends Error {
  /** Why the root could not be authenticated. */
  readonly reason: "unreachable" | "empty" | "no-anchor";

  /** Create the error for one failed root authentication. */
  constructor(reason: "unreachable" | "empty" | "no-anchor", options?: ErrorOptions) {
    super(
      reason === "unreachable"
        ? "could not authenticate the community root: no relay completed the Control Plane read"
        : reason === "empty"
        ? "could not authenticate the community root: the Control Plane is empty under the delivered keys"
        : "could not authenticate the community root: no genesis anchor opens under the delivered keys",
      options,
    );
    this.name = "CommunityRootUnverifiedError";
    this.reason = reason;
  }
}

/** Thrown when a bundle for a Community already held names a different base (CORD-05 §1). */
export class HeldCommunityMismatchError extends Error {
  /** Create the error for one refused bundle. */
  constructor() {
    super("invite bundle refused: its community_root, control_pk or root_epoch differs from the held community");
    this.name = "HeldCommunityMismatchError";
  }
}

/**
 * Whether a bundle for a Community already held keeps its base: `community_root`, `control_pk` and `root_epoch` must
 * all match the held material (CORD-05 §1). The base advances only through a verified rekey, never a bundle.
 */
export function bundleMatchesHeld(
  held: Pick<JoinMaterial, "community_root" | "control_pk" | "root_epoch">,
  bundle: Pick<JoinMaterial, "community_root" | "control_pk" | "root_epoch">,
): boolean {
  return held.community_root === bundle.community_root && held.control_pk === bundle.control_pk &&
    held.root_epoch === bundle.root_epoch;
}

/** Throw {@link HeldCommunityMismatchError} unless {@link bundleMatchesHeld}. */
export function assertBundleMatchesHeld(
  held: Pick<JoinMaterial, "community_root" | "control_pk" | "root_epoch">,
  bundle: Pick<JoinMaterial, "community_root" | "control_pk" | "root_epoch">,
): void {
  if (!bundleMatchesHeld(held, bundle)) throw new HeldCommunityMismatchError();
}

/** What {@link authenticateCommunityRoot} needs to read the Control Plane. */
export interface RootAuthenticationContext {
  /** Relay pool for the read. */
  pool: RelayPool;
  /** Relays to read, already merged with any transport-only extras. */
  relays: string[];
  /** The user's signer, for relays that require the user to authenticate. */
  signer: ISigner;
  /** The user's hex pubkey. */
  self: string;
  /** Debug logger for the read. */
  logger: Debugger;
  /** The client's wrap store: authenticated local history counts toward the read, and wraps it accepts are kept. */
  eventStore: EventStore;
}

/**
 * Read the Control Plane at `material`'s epoch under the delivered keys and require its genesis anchor (CORD-05 §1).
 * An anchor already in the local store settles it without a read. Returns the authenticated wraps' decoded events. Only wraps that open under the delivered keys at the control
 * address are retained. Rejects with {@link CommunityRootUnverifiedError} when the read is incomplete, empty or unanchored.
 */
export async function authenticateCommunityRoot(
  ctx: RootAuthenticationContext,
  material: JoinMaterial,
): Promise<DecodedEvent[]> {
  const keys = deriveConcordKeys(material, []);
  const info: PlaneInfo = { type: "control", convKey: keys.control.convKey };
  // Wraps already held were authenticated when they arrived: an anchor among them needs no network read.
  const local = ctx.eventStore.getByFilters({ kinds: [GIFT_WRAP_KIND], authors: [keys.control.pk] })
    .flatMap((event) => decodeReceivedWrap(event, info) ?? []);
  const anchored = createGenesisAnchorTracker(material);
  if (local.reduce((found, event) => anchored(event) || found, false)) return local;
  const signers = new StreamSigners({
    logger: ctx.logger.extend("community").extend(material.community_id).extend("auth"),
  });
  let batch;
  try {
    batch = await syncAuthorBatch(
      {
        pool: ctx.pool,
        signers,
        eventStore: ctx.eventStore,
        relays: ctx.relays,
        logger: ctx.logger,
        decodeLogger: ctx.logger,
        // A join's root authentication is not cancelled; the read ends on completion or the first anchor.
        signal: new AbortController().signal,
      },
      [keys.control.pk],
      new Map([[keys.control.pk, info]]),
      undefined,
      // An anchor never reverts, so the first one settles the join without waiting on slower relays.
      {
        until: (event, decode) => {
          const decoded = decode(event, info);
          return !!decoded && anchored(decoded);
        },
      },
    );
  } catch (cause) {
    throw new CommunityRootUnverifiedError("unreachable", { cause });
  }
  const decoded = batch.events.flatMap((event) => batch.decode(event, info) ?? []);
  if (decoded.length === 0) throw new CommunityRootUnverifiedError("empty");
  // The tracker has seen every local and accepted arrival; reaching here means the whole batch held no anchor.
  if (!decoded.reduce((found, event) => anchored(event) || found, false)) {
    throw new CommunityRootUnverifiedError("no-anchor");
  }
  return decoded;
}
