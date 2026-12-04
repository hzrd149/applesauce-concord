import { rumorMs } from "../../helpers/stream.ts";
import type { ConcordChannelMessage } from "./messages.ts";

/** Local identity of a channel's read state. */
export interface ReadScope {
  readonly account: string;
  readonly community: string;
  readonly channel: string;
}

/** IDs captured from an observed page, including gaps in protocol-time order. */
export interface ReadBoundary extends ReadScope {
  readonly ids: ReadonlySet<string>;
}

/** The join baseline and acknowledged messages in one local channel. */
export interface ChannelReadState extends ReadBoundary {
  readonly joinedMs: number;
}

/** Capture the rows actually displayed before a later asynchronous acknowledgement. */
export function observedBoundary(scope: ReadScope, rows: readonly ConcordChannelMessage[]): ReadBoundary {
  return {
    account: scope.account,
    community: scope.community,
    channel: scope.channel,
    ids: new Set(rows.map(({ rumor }) => rumor.id)),
  };
}

/** Merge an observed page with the latest state. Duplicate or overlapping marks are idempotent. */
export function acknowledgeBoundary(state: ChannelReadState, boundary: ReadBoundary): ChannelReadState {
  if (
    state.account !== boundary.account || state.community !== boundary.community || state.channel !== boundary.channel
  ) {
    throw new Error("Read boundary belongs to another channel or account");
  }
  let ids: Set<string> | undefined;
  for (const id of boundary.ids) {
    if (state.ids.has(id)) continue;
    ids ??= new Set(state.ids);
    ids.add(id);
  }
  return ids ? { ...state, ids } : state;
}

/** Distinguish acknowledged messages and pre-join history from unseen arrivals. */
export function isUnread(state: ChannelReadState, message: ConcordChannelMessage): boolean {
  return rumorMs(message.rumor) > state.joinedMs && !state.ids.has(message.rumor.id);
}

declare const observedRead: unique symbol;
/** Opaque local acknowledgement token returned by a channel read. Pass it back to markRead. */
export interface ObservedReadBoundary {
  readonly [observedRead]: true;
}
const observed = new WeakMap<ObservedReadBoundary, ReadBoundary>();

/** Keep observed identities private while applications hold a page or badge snapshot. */
export function sealBoundary(boundary: ReadBoundary): ObservedReadBoundary {
  const token = Object.freeze({}) as ObservedReadBoundary;
  observed.set(token, boundary);
  return token;
}

/** Require a boundary issued by a local read. */
export function openBoundary(token: ObservedReadBoundary): ReadBoundary {
  const boundary = observed.get(token);
  if (!boundary) throw new Error("Expected a boundary from a local read");
  return boundary;
}
