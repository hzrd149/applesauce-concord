import { PERM, type Role } from "../types.ts";
import { hasPerm } from "./permissions.ts";

/** Author context not encoded in the message or its permission mask. */
export interface EffectiveRoleMentionsOptions {
  /** A banned author never pings anyone, including through mentionable Roles. */
  authorBanned: boolean;
}

/**
 * Role ids eligible to notify their holders under CORD-04 §8, in tag order.
 *
 * Supply an authenticated original message (kind 9 or threaded reply 1111), only currently standing Roles, and the
 * author's current server-wide permissions (including the owner's bits). Obtain standing Roles with
 * `standingRoles(state)`, not raw display `roles$`. This helper does not verify signatures or
 * resolve authority. Supply the author's ban state explicitly.
 *
 * For edited display text, pass `{ tags: original.tags, content: currentText }`: only the original message supplies
 * Role tags. This computes current eligibility, not notification delivery; an Edit must not ping anew. An explicitly
 * supplied event kind other than 9 or 1111 is refused, so passing an Edit event directly never uses its tags.
 *
 * Only the first 16 distinct lowercase-hex Role tags are considered, including ids that do not resolve to a Role.
 * Text must contain `@` followed by the current name byte for byte; no case folding, normalization or word-boundary
 * rule is applied. Malformed inputs and tags confer no notification eligibility.
 */
export function effectiveRoleMentions(
  rumor: { kind?: unknown; content?: unknown; tags?: unknown },
  roles: readonly Role[],
  authorPermissions: bigint,
  options: EffectiveRoleMentionsOptions,
): string[] {
  if (
    !rumor || (rumor.kind !== undefined && rumor.kind !== 9 && rumor.kind !== 1111) ||
    typeof rumor.content !== "string" ||
    !Array.isArray(rumor.tags) || !Array.isArray(roles) ||
    typeof authorPermissions !== "bigint" || authorPermissions < 0n || authorPermissions > (1n << 64n) - 1n ||
    !options || options.authorBanned !== false
  ) return [];

  const result: string[] = [];
  const seen = new Set<string>();
  for (const tag of rumor.tags) {
    if (
      !Array.isArray(tag) || !tag.every((value) => typeof value === "string") ||
      tag[0] !== "role" || typeof tag[1] !== "string" ||
      !/^[0-9a-f]{64}$/.test(tag[1]) || seen.has(tag[1])
    ) continue;
    if (seen.size === 16) break;
    const id = tag[1];
    seen.add(id);
    const role = roles.find((role) => role?.role_id === id);
    if (
      !role || (role.deleted !== undefined && role.deleted !== false) ||
      (role.mentionable !== undefined && typeof role.mentionable !== "boolean") ||
      typeof role.name !== "string" || !role.name || !rumor.content.includes(`@${role.name}`)
    ) continue;
    if (role.mentionable === true || hasPerm(authorPermissions, PERM.MENTION_EVERYONE)) result.push(id);
  }
  return result;
}
