import type { CommunityState, ConcordSyncPhase, JoinMaterial } from "../../types.ts";
import type { Authority } from "../state/authority.ts";
import type { CommunityLifecycle } from "./community-lifecycle.ts";
import type { ValueStream } from "./value-stream.ts";

/** Read access to a community's lifecycle; only the community seals or disposes it. */
export type CommunityLifecycleView = Pick<CommunityLifecycle, "state" | "signal" | "active" | "sealed" | "disposed">;

/**
 * The community-wide facts its services read: who acts, whether the community is still active, how far sync and
 * authority have settled, and the gates actions pass before they disclose or mutate capabilities. Every member is a
 * stable stream, object or function, so a service takes the `Pick` it needs and reads it live.
 */
export interface CommunityRuntime {
  /** The acting account's hex pubkey. */
  readonly self: string;
  /** Active/sealed/disposed state and the signal aborted on seal or dispose. */
  readonly lifecycle: CommunityLifecycleView;
  /** The public sync phase. */
  readonly phase: ValueStream<ConcordSyncPhase>;
  /** {@link phase} held at `"syncing"` until the startup authority barrier settles. */
  readonly authorityPhase: ValueStream<ConcordSyncPhase>;
  /** {@link authorityPhase}, re-announced whenever accepted authority readiness moves, so gated duties re-check. */
  readonly authorityGate: ValueStream<ConcordSyncPhase>;
  /** Committed material. */
  readonly material: ValueStream<JoinMaterial>;
  /** The accepted Control projection and its local durability. */
  readonly authority: Pick<Authority, "current" | "view$" | "state$" | "hydrated" | "authority$">;
  /** Whether the stored terminal evidence (dissolution, private write proofs) has been checked. */
  readonly terminalProved: ValueStream<boolean>;
  /** Whether the current sync attempt is still reconciling incoming authority. */
  authorityPending(): boolean;
  /** Resolves once startup cleanup and the terminal evidence check have run. */
  ready(): Promise<void>;
  /** The accepted Control state. */
  current(): CommunityState;
  /** Throws once the community is dissolved or disposed, or while authority is still synchronizing. */
  assertActive(): void;
  /** Throws unless a local authority effect may run now. */
  assertEffect(): void;
}

/** Current Control projection and lifecycle gates for actions that disclose or mutate capabilities. */
export type ActionAuthority = Pick<CommunityRuntime, "ready" | "current" | "assertActive" | "assertEffect">;

/** Local key enrichment does not move the accepted root/Control coordinate. */
export function sameActionCoordinate(a: JoinMaterial, b: JoinMaterial): boolean {
  return a.community_id === b.community_id && a.owner === b.owner && a.owner_salt === b.owner_salt &&
    a.community_root === b.community_root && a.root_epoch === b.root_epoch && a.control_pk === b.control_pk;
}
