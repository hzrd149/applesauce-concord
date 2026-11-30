import { PERM, type PermName } from "../types.ts";
import { aclLocator, everyoneLocator } from "./crypto.ts";
import type { EditionWire } from "./edition-wire.ts";

/** Bits that a CORD-04 §8 overwrite can carry, before authorizing or applying it. */
export const CHANNEL_OVERWRITE_MASK: bigint = 134209568n;

const VIEW_CHANNEL = 1n << 13n;
const SEND_MESSAGES = 1n << 14n;
// §8 assigns bits 23–26 to server-wide voice moderation and timeouts despite allowing them on the wire.
const CHANNEL_DECISION_MASK = CHANNEL_OVERWRITE_MASK & ~(15n << 23n);
/**
 * The permissions a CORD-04 §8 overwrite decides per Channel, in bit order. Build a per-channel permission grid from
 * these; other bits on an overwrite are server-wide and resolve from Roles alone.
 */
export const CHANNEL_PERMISSIONS: readonly PermName[] = (Object.keys(PERM) as PermName[])
  .filter((name) => (PERM[name] & CHANNEL_DECISION_MASK) !== 0n)
  .sort((a, b) => (PERM[a] < PERM[b] ? -1 : 1));
const U64_MAX = (1n << 64n) - 1n;
const HEX32 = /^[0-9a-f]{64}$/i;

/** The target named by a CORD-04 §8 overwrite. */
export type ChannelOverwriteTarget = { kind: "everyone" } | { kind: "role" | "member"; id: string };

/** A Channel or Category overwrite, with normalized coordinates and masked permissions. */
export interface ChannelOverwrite {
  scope: string;
  target: ChannelOverwriteTarget;
  allow: bigint;
  deny: bigint;
}

function object(value: unknown): Record<string, unknown> | undefined {
  return value !== null && typeof value === "object" && !Array.isArray(value)
    ? value as Record<string, unknown>
    : undefined;
}

function id(value: unknown): string | undefined {
  return typeof value === "string" && HEX32.test(value) ? value.toLowerCase() : undefined;
}

function decimal(value: string): bigint | undefined {
  if (!/^[0-9]+$/.test(value)) return;
  const significant = value.replace(/^0+/, "");
  if (significant.length > 20) return;
  const result = BigInt(significant);
  return result <= U64_MAX ? result : undefined;
}

function permissionNumber(value: number, source?: string): bigint | undefined {
  if (source === undefined) {
    return Number.isSafeInteger(value) && value >= 0 ? BigInt(value) : undefined;
  }
  // Read the exact integer rather than trusting the rounded JS number, including for legacy numeric masks.
  const match = /^(-?)(\d+)(?:\.(\d+))?(?:[eE]([+-]?\d+))?$/.exec(source);
  if (!match) return;
  const fraction = match[3] ?? "";
  const digits = (match[2] + fraction).replace(/^0+/, "");
  if (!digits) return 0n;
  if (match[1]) return;
  const shift = Number(match[4] ?? 0) - fraction.length;
  if (digits.length + shift > 20 || digits.length + shift < 1) return;
  if (shift >= 0) return decimal(digits + "0".repeat(shift));
  if (!/^0+$/.test(digits.slice(shift))) return;
  return decimal(digits.slice(0, shift));
}

/**
 * Read a structurally valid CORD-04 §§1, 8 overwrite after the caller has authenticated the edition
 * and checked its community binding. Target standing and authority are separate from wire validity.
 */
export function parseChannelOverwrite(
  edition: Pick<EditionWire, "vsk" | "eid" | "marked">,
  content: string,
  communityId: Uint8Array,
): ChannelOverwrite | undefined {
  if (edition.vsk !== 14 || !edition.marked) return;
  let doc: Record<string, unknown> | undefined;
  try {
    doc = object(JSON.parse(content, (key: string, value: unknown, context?: { source?: string }): unknown => {
      if ((key === "allow" || key === "deny") && typeof value === "number") {
        return permissionNumber(value, context?.source);
      }
      return value;
    }));
  } catch {
    return;
  }
  if (!doc) return;
  const scope = id(doc.scope);
  const rawTarget = object(doc.target);
  const kind = rawTarget?.kind;
  if (!scope || !rawTarget || (kind !== "everyone" && kind !== "role" && kind !== "member")) return;
  if (kind === "everyone" && Object.hasOwn(rawTarget, "id")) return;
  const targetId = kind === "everyone" ? everyoneLocator(communityId) : id(rawTarget.id);
  if (targetId === undefined || edition.eid !== aclLocator(communityId, scope, kind, targetId)) return;
  const allow = typeof doc.allow === "string" ? decimal(doc.allow) : doc.allow;
  const deny = typeof doc.deny === "string" ? decimal(doc.deny) : doc.deny;
  if (typeof allow !== "bigint" || typeof deny !== "bigint") return;
  return {
    scope,
    target: kind === "everyone" ? { kind } : { kind, id: targetId },
    allow: allow & CHANNEL_OVERWRITE_MASK,
    deny: deny & CHANNEL_OVERWRITE_MASK,
  };
}

/** One ranked contribution from the owner-rooted Roster. The `@everyone` bits are not a ranked contribution. */
export interface ChannelRankedPermissions {
  rank: string;
  permissions: bigint;
}

/** One admitted Tenure standing for the signer, listing the exact editions it covers. */
export interface ChannelTenureStanding extends ChannelRankedPermissions {
  heads: readonly string[];
}

/** Authenticated signer, edition hash, and settled Roster/Tenure evidence for that signer. */
export interface ChannelAuthorityEvidence {
  signer: string;
  hash: string;
  roles: readonly ChannelRankedPermissions[];
  tenure?: readonly ChannelTenureStanding[];
}

/** Target lookups in the settled Roster. `null` is a roleless member; `undefined` means unavailable. */
export interface ChannelAuthorityRoster {
  owner: string;
  banned: ReadonlySet<string>;
  roleRank(id: string): string | undefined;
  memberRank(id: string): string | null | undefined;
}

/** CORD-04 §§3, 8–9: only Roles and exact sealed standings strictly above the target lend authority. */
export function hasDownwardChannelPermissions(
  actor: ChannelAuthorityEvidence,
  roster: ChannelAuthorityRoster,
  targetRank: string | null,
  required: bigint,
): boolean {
  if (actor.signer === roster.owner) return true;
  let supported = 0n;
  if (!roster.banned.has(actor.signer)) {
    for (const role of actor.roles) {
      if (targetRank === null || role.rank < targetRank) supported |= role.permissions;
    }
  }
  for (const sealed of actor.tenure ?? []) {
    if ((targetRank === null || sealed.rank < targetRank) && sealed.heads.includes(actor.hash)) {
      supported |= sealed.permissions;
    }
  }
  return (supported & required) === required;
}

/** CORD-04 §8: the overwrite alone determines touched bits and its target, never its `vac` or predecessor. */
export function authorizeChannelOverwrite(
  overwrite: ChannelOverwrite,
  actor: ChannelAuthorityEvidence,
  roster: ChannelAuthorityRoster,
): boolean {
  const target = overwrite.target;
  if (target.kind === "member" && (target.id === roster.owner || roster.banned.has(target.id))) return false;
  const rank = target.kind === "everyone"
    ? null
    : target.kind === "role"
    ? roster.roleRank(target.id)
    : roster.memberRank(target.id);
  if (rank === undefined) return false;
  const touched = (overwrite.allow | overwrite.deny) & CHANNEL_OVERWRITE_MASK;
  return hasDownwardChannelPermissions(actor, roster, rank, PERM.MANAGE_ROLES | touched);
}

/** CORD-04 §8 projection of settled Channel permissions. IDs use normalized lowercase hex. */
export interface ChannelPermissionInput {
  member: string;
  owner: string;
  /** Undefined means the Channel's current visibility cannot be verified. */
  private: boolean | undefined;
  /** Only a creator recovered from the standing Private Channel's authenticated metadata seal. */
  creator?: string;
  /** Union of `@everyone` and all settled Roles, or undefined while the Roster is unavailable. */
  serverPermissions: bigint | undefined;
  /** IDs of the member's live, settled Roles (not merely the raw Grant's list). */
  roleIds: readonly string[];
  /** Effective scope: the settled sync target or, if known unsynced, the Channel itself. */
  scope: string | undefined;
  /** Settled overwrites; an empty list is known empty, undefined is not yet verified. */
  overwrites: readonly ChannelOverwrite[] | undefined;
}

function applyOverwrite(permissions: bigint, allow: bigint, deny: bigint): bigint {
  return (permissions & ~(deny & CHANNEL_OVERWRITE_MASK)) | (allow & CHANNEL_OVERWRITE_MASK);
}

/**
 * Resolve CORD-04 §8 permission bits, preserving server-only bits and returning undefined for unknown policy.
 * Permission says nothing about possessing a read or writer key or the member's departure/ban status.
 */
export function resolveChannelPermissions(input: ChannelPermissionInput): bigint | undefined {
  const { member, owner, private: isPrivate, creator, serverPermissions, scope, overwrites } = input;
  if (isPrivate === undefined || scope === undefined || overwrites === undefined) return;
  if (member === owner) return U64_MAX;
  if (serverPermissions === undefined) return;
  let channel = serverPermissions;
  let roleAllow = 0n;
  let roleDeny = 0n;
  let personal: ChannelOverwrite | undefined;
  const roles = new Set(input.roleIds);
  for (const overwrite of overwrites) {
    if (overwrite.scope !== scope) continue;
    const { target, allow, deny } = overwrite;
    if (target.kind === "everyone") channel = applyOverwrite(channel, allow, deny);
    else if (target.kind === "role" && roles.has(target.id)) {
      roleAllow |= allow;
      roleDeny |= deny;
    } else if (target.kind === "member" && target.id === member) personal = overwrite;
  }
  if (isPrivate) channel &= ~VIEW_CHANNEL;
  channel = applyOverwrite(channel, roleAllow, roleDeny);
  if (isPrivate && creator === member && (serverPermissions & PERM.MANAGE_CHANNELS) !== 0n) channel |= VIEW_CHANNEL;
  if (personal) channel = applyOverwrite(channel, personal.allow, personal.deny);
  if ((channel & VIEW_CHANNEL) === 0n) channel = 0n;
  return (serverPermissions & ~CHANNEL_DECISION_MASK) | (channel & CHANNEL_DECISION_MASK);
}

/**
 * CORD-03 §1: determine whether policy requires restricting posts, not where the Writers ledger currently routes them.
 * Undefined means policy is unavailable, not that posting is open. Visibility and key possession are separate.
 */
export function channelRestrictionRequired(
  everyonePermissions: bigint | undefined,
  scope: string | undefined,
  overwrites: readonly ChannelOverwrite[] | undefined,
): boolean | undefined {
  if (everyonePermissions === undefined || scope === undefined || overwrites === undefined) return;
  const everyone = overwrites.find((entry) => entry.scope === scope && entry.target.kind === "everyone");
  const permissions = everyone
    ? applyOverwrite(everyonePermissions, everyone.allow, everyone.deny)
    : everyonePermissions;
  return (permissions & SEND_MESSAGES) === 0n;
}
