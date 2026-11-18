import type { EveryoneRole, RankedRole } from "../types.ts";

const MAX_U64 = (1n << 64n) - 1n;
const HEX = /^[0-9a-f]{64}$/i;

/** CORD-04 §3: rank keys are compared using ASCII byte order, not locale sorting. */
export function isRankKey(value: unknown): value is string {
  return typeof value === "string" && /^[0-9A-Za-z]{0,31}[1-9A-Za-z]$/.test(value);
}

/** Normalize a document id without changing the bytes used by edition hashing. */
export function readRosterId(value: unknown): string | undefined {
  return typeof value === "string" && HEX.test(value) ? value.toLowerCase() : undefined;
}

/** Parse CORD-04 §3's decimal mask; older JSON numeric masks are accepted. */
export function readRolePermissions(value: unknown): string | undefined {
  if (
    !(typeof value === "string" && /^[0-9]+$/.test(value)) &&
    !(typeof value === "number" && Number.isInteger(value) && value >= 0)
  ) return;
  const normalized = typeof value === "string" ? value.replace(/^0+(?=[0-9])/, "") : value;
  if (typeof normalized === "string" && normalized.length > 20) return;
  const bits = BigInt(normalized);
  return bits <= MAX_U64 ? bits.toString() : undefined;
}

/** Preserve exact older numeric masks without changing any signed body bytes. */
export function parseRosterJson(content: string): unknown {
  return JSON.parse(content, (key: string, value: unknown, context?: { source?: string }) => {
    if (key !== "permissions" || typeof value !== "number" || !Number.isInteger(value)) return value;
    const source = context?.source;
    if (source && /^[0-9]+$/.test(source)) return source;
    return Number.isSafeInteger(value) ? value : null;
  });
}

/** Read a Role while retaining unknown fields for read-modify-write. */
export function readRankedRole(document: Record<string, unknown>, eid: string): RankedRole | undefined {
  if (readRosterId(document.role_id) !== eid) return;
  if (document.deleted === true) {
    return { role_id: eid, deleted: true, name: "", permissions: "0", color: 0, display: false, mentionable: false };
  }
  const {
    name = "",
    rank,
    permissions = "0",
    color = 0,
    display = false,
    mentionable = false,
    deleted = false,
  } = document;
  const bits = readRolePermissions(permissions);
  if (
    !isRankKey(rank) || typeof name !== "string" || bits === undefined ||
    typeof color !== "number" || !Number.isInteger(color) || color < 0 || color > 0xffffffff ||
    typeof display !== "boolean" || typeof mentionable !== "boolean" || typeof deleted !== "boolean"
  ) return;
  // Encode whole scalars to avoid displaying a sliced multibyte character (CORD-04 §2).
  const bytes = new TextEncoder().encode(name);
  const capped = bytes.length <= 64 ? name : new TextDecoder().decode(bytes.slice(0, 64), { stream: true });
  return { ...document, role_id: eid, name: capped, rank, permissions: bits, color, display, mentionable, deleted };
}

/** Read @everyone, distinguishing omission of the legacy channel list from an empty list. */
export function readEveryoneRole(document: Record<string, unknown>): EveryoneRole | undefined {
  if ("role_id" in document || document.deleted === true) return;
  const permissions = readRolePermissions(document.permissions);
  if (permissions === undefined || (document.legacy !== undefined && !Array.isArray(document.legacy))) return;
  const legacy = Array.isArray(document.legacy)
    ? document.legacy.map(readRosterId).filter((id): id is string => id !== undefined).slice(0, 256)
    : undefined;
  return { permissions, ...(legacy ? { legacy } : {}) };
}

/** One previously held standing, confined to named signed editions. */
export interface TenureEntry {
  rank: string;
  permissions: bigint;
  heads: readonly string[];
}

/** Read bounded seal entries under CORD-04 §9. The owning fold validates the sealer coordinate. */
export function readTenureEntries(value: unknown): TenureEntry[] | undefined {
  if (!Array.isArray(value)) return;
  const entries: TenureEntry[] = [];
  for (const raw of value) {
    if (entries.length === 16) break;
    if (typeof raw !== "object" || raw === null || !isRankKey(raw.rank) || !Array.isArray(raw.heads)) continue;
    const permissions = readRolePermissions(raw.permissions);
    if (permissions === undefined) continue;
    const heads: string[] = [];
    for (const value of raw.heads) {
      if (heads.length === 512) break;
      const id = readRosterId(value);
      if (id) heads.push(id);
    }
    entries.push({ rank: raw.rank, permissions: BigInt(permissions), heads });
  }
  return entries;
}
