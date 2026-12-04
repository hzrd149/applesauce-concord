/** Channel operation whose shared publication dependencies are observed. */
export type ConcordChannelWriteAction = "send" | "reply" | "react" | "edit" | "delete";

/** A bounded explanation of unavailable channel publication dependencies. */
export type ConcordChannelWriteReason = "loading" | "authority" | "read-key" | "writer-key" | "denied" | "unavailable";

/**
 * Advisory publication readiness, not target-specific edit/delete authorization or relay coverage.
 * Operations always check the current dependencies again before dispatch.
 */
export type ConcordChannelWriteReadiness =
  | { readonly ready: true }
  | { readonly ready: false; readonly reason: ConcordChannelWriteReason };

/**
 * A transient readiness refusal before any publication effect. It is safe to wait for readiness and retry the draft.
 * Never infer this guarantee from a nested cause of a publication failure.
 */
export class ConcordChannelNotReadyError extends Error {
  constructor(
    readonly channelId: string,
    readonly reason: Exclude<ConcordChannelWriteReason, "denied" | "unavailable">,
  ) {
    super(`channel write is not ready: ${reason}`);
    this.name = "ConcordChannelNotReadyError";
  }
}

/** Internal guard failure; only the operation's effect boundary may classify it as safe to retry. */
export class ChannelReadinessPending extends Error {
  constructor(
    readonly channelId: string,
    readonly reason: ConcordChannelNotReadyError["reason"],
  ) {
    super(`channel write is not ready: ${reason}`);
    this.name = "ChannelReadinessPending";
  }
}

/** @internal The protocol kind used to check an action's shared dependencies. */
export const CHANNEL_WRITE_KINDS: Readonly<Record<ConcordChannelWriteAction, number>> = {
  send: 9,
  reply: 1111,
  react: 7,
  edit: 3302,
  delete: 5,
};
