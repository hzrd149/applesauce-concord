import type { EventStore } from "applesauce-core";
import type { ISigner } from "applesauce-signers";
import type { StreamSigners } from "../../runtime/auth.ts";
import type { ValueStream } from "../../runtime/value-stream.ts";
import type { ConcordEnvelopePartition } from "../../storage/envelopes/store.ts";
import type { PrivateChannelAuthority, PrivateChannelWriterChat } from "../private-channel.ts";
import type { PrivateChannelBans } from "./bans.ts";
import type { PrivateHistoryActivity } from "./history-activity.ts";
import type { PrivateChannelJobs } from "./jobs.ts";
import type { PrivateChannelState } from "./state.ts";
import type { PrivateSyncReads } from "./sync-workers.ts";

/**
 * The context every part of one private channel shares, built once by the channel facade. Each part declares the
 * `Pick` of it that it reads (narrowing a field further where it uses less) plus its own sibling-part dependencies, so
 * no part sees more of the channel than it uses.
 */
export interface PrivateChannelScope {
  /** The channel's stable id. */
  readonly channelId: string;
  /** The logged-in account. */
  readonly pubkey: string;
  /** The account signer, for NIP-42 AUTH and opening Rekey blobs. */
  readonly signer: ISigner;
  /** The community authority; `.value` is read at every decision. */
  readonly authority: ValueStream<PrivateChannelAuthority>;
  /** The exact generation partition the channel's durable evidence lives in. */
  readonly partition: ConcordEnvelopePartition;
  /** The shared wrap store. */
  readonly eventStore: EventStore;
  /** Roles v2 restricted Chat policy; absent for a plain channel. */
  readonly writerChat?: PrivateChannelWriterChat;
  /** `"off"` limits held and archived reads to this session's capabilities. */
  readonly historySync?: "background" | "off";
  readonly sync?: import("../sync-policy.ts").ChannelSyncPolicies;
  /** The community clock time-bounded evidence is judged against; defaults to the wall clock. */
  readonly now?: () => number;
  /** The engine's read-only lifecycle view and accepted key; only the facade and key adoption write them. */
  readonly state: PrivateChannelState;
  /** Tracked jobs, the shared scheduler and the renewable cancellation. */
  readonly jobs: PrivateChannelJobs;
  /** Plain-channel ban snapshots. */
  readonly bans: PrivateChannelBans;
  /** Keeps `historySyncing$` true while a history read runs. */
  readonly activity: PrivateHistoryActivity;
  /** Sync contexts, the merged transport and the plane an author currently opens under. */
  readonly reads: PrivateSyncReads;
  /** The engine's live signer registry; renewed when the engine converts to history. */
  signers(): StreamSigners;
  /** Report a non-fatal background failure. */
  failed(cause: unknown): void;
}
