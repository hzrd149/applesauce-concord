import type { Observable } from "rxjs";

/** A certified content-irrelevant commit in the same partition generation. */
export interface ChannelContinuity {
  readonly previousRevision: number;
  readonly revision: number;
}

const continuityFeeds = new WeakMap<Observable<unknown>, Observable<ChannelContinuity>>();

/** Attach an optional internal feed without changing scoped invalidation emissions or their consumers. */
export function withChannelContinuity(
  changes: Observable<unknown>,
  continuity: Observable<ChannelContinuity>,
): Observable<unknown> {
  continuityFeeds.set(changes, continuity);
  return changes;
}

/** Only timeline residents consume continuity; ordinary visibility observers remain channel-scoped. */
export function channelContinuity(changes: Observable<unknown>): Observable<ChannelContinuity> | undefined {
  return continuityFeeds.get(changes);
}

/** Internal channel hints; storage content changes retain their own exact commit hints. */
export interface ChannelInvalidation {
  readonly type: "channel";
  readonly key: string;
  readonly reason: "readiness" | "policy" | "expiry" | "clock";
}

/** Only an explicit readiness hint is safe to ignore on the content/withdrawal path. */
export function readinessOnly(value: unknown): value is ChannelInvalidation {
  return !!value && typeof value === "object" && "type" in value && value.type === "channel" &&
    "reason" in value && value.reason === "readiness" && "key" in value && typeof value.key === "string";
}

/** Unknown notifications remain potentially destructive, including legacy identity-only hints. */
export function additiveContent(value: unknown): boolean {
  return !!value && typeof value === "object" && "additive" in value && value.additive === true;
}
