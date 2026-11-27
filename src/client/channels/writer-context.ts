import type { Debugger } from "applesauce-core";
import type { Observable } from "rxjs";
import type { ConcordKeys } from "../../helpers/keys.ts";
import type { JoinMaterial } from "../../types.ts";
import type { MembershipProjections } from "../state/membership-projections.ts";
import type { HistorySync } from "../sync/history-sync.ts";
import type { ChannelAccess } from "./channel-access.ts";
import type { WriterCapabilityStore } from "./writer-capabilities.ts";
import type { WriterLedgerOutbox } from "./writer-ledger.ts";
import type { WriterPolicy } from "./writer-policy.ts";
import type { WriterRuntime, WriterWork } from "./writer-work.ts";

/**
 * The context the community writer services share, built once where they are wired. Each service declares the `Pick`
 * of it that it reads (narrowing a field further where it uses less) plus its own sibling-service dependencies, so no
 * service sees more of the community than it uses.
 */
export interface WriterContext {
  /** Who acts, the lifecycle, committed material, the accepted authority view and the effect gates. */
  readonly runtime: WriterRuntime;
  /** The current composed keys: Control, Guestbook and every held plane. */
  keys(): ConcordKeys;
  /** The writers' shared lifecycle, budget and cancellation. */
  readonly work: WriterWork;
  /** Channel posting policy at the accepted coordinate. */
  readonly policy: WriterPolicy;
  /** Held posting material, certifiers and read history. */
  readonly capabilities: WriterCapabilityStore;
  /** Posting members and departures from the Guestbook projection. */
  readonly membership: MembershipProjections;
  /** Fires whenever sync phase, authority readiness or coverage moves. */
  readonly changes$: Observable<unknown>;
  /** Resolves once the accepted authority view matches `material`. */
  waitForAuthorityView(material: JoinMaterial): Promise<void>;
  /** Signs, sends and echoes writer deliveries over the community transport. */
  readonly outbox: WriterLedgerOutbox;
  /** Public-plane retirement cutoffs and held and retired roots. */
  readonly history: HistorySync;
  /** Durable channel access: delivery collection and Chat write routing. */
  readonly channelAccess: ChannelAccess;
  /** Logs background writer failures. */
  readonly log: Debugger;
}
