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
