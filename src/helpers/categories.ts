import type { EditionWire } from "./edition-wire.ts";

const HEX32 = /^[0-9a-f]{64}$/i;
const RANK = /^[0-9A-Za-z]{1,32}$/;
const encoder = new TextEncoder();
const decoder = new TextDecoder("utf-8", { ignoreBOM: true });

/** A parsed CORD-03 §4 Category body. Keep `fields` when editing an existing Category. */
export interface CategoryDocument {
  id: string;
  name?: string;
  position?: string;
  deleted: boolean;
  fields: Readonly<Record<string, unknown>>;
}

function readName(value: unknown): string | undefined {
  if (typeof value !== "string") return;
  const bytes = encoder.encode(value);
  if (bytes.length <= 64) return value;
  let end = 64;
  while ((bytes[end] & 0xc0) === 0x80) end--;
  return decoder.decode(bytes.subarray(0, end));
}

/**
 * Read the body of an authenticated and Community-bound CORD-03 §4 Category edition.
 * A malformed body applies nothing but is still structurally part of the edition chain (CORD-04 §1).
 */
export function parseCategory(
  edition: Pick<EditionWire, "vsk" | "eid" | "marked">,
  content: string,
): CategoryDocument | undefined {
  if (edition.vsk !== 15 || !edition.marked || !HEX32.test(edition.eid)) return;
  let fields: Record<string, unknown>;
  try {
    const value: unknown = JSON.parse(content);
    if (value === null || typeof value !== "object" || Array.isArray(value)) return;
    fields = value as Record<string, unknown>;
  } catch {
    return;
  }
  if (fields.deleted !== undefined && typeof fields.deleted !== "boolean") return;
  const id = edition.eid.toLowerCase();
  if (fields.deleted === true) return { id, deleted: true, fields };
  const position = typeof fields.position === "string" && RANK.test(fields.position) && !fields.position.endsWith("0")
    ? fields.position
    : undefined;
  return { id, name: readName(fields.name), position, deleted: false, fields };
}

/**
 * CORD-03 §§2, 4: Categories use random coordinates and cannot stand at a reserved coordinate or one
 * claimed by a different subkind. The caller supplies claims verified by the current Roster's minimum
 * bit for that subkind (CORD-02 Appendix B), including `@everyone` but not Tenure.
 */
export function isCategoryCoordinateAvailable(
  id: string,
  reserved: ReadonlySet<string>,
  otherClaims: ReadonlySet<string>,
): boolean {
  return !reserved.has(id) && !otherClaims.has(id);
}

/** A verified edition selected or considered by the Control fold for a single Category coordinate. */
export interface CategoryEdition<T extends number | bigint = number | bigint> {
  version: T;
  rumorId: string;
  document?: CategoryDocument;
}

/**
 * CORD-03 §§2, 4: any authorized tombstone on the Category's chain beats a live head, including
 * on another branch. With several tombstones, keep the highest version then the lowest rumor ID.
 */
export function selectCategoryHead<T extends CategoryEdition>(
  head: T | undefined,
  admitted: Iterable<T>,
): T | undefined {
  let tombstone = head?.document?.deleted ? head : undefined;
  for (const candidate of admitted) {
    if (!candidate.document?.deleted) continue;
    const currentVersion = BigInt(tombstone?.version ?? 0);
    const candidateVersion = BigInt(candidate.version);
    if (
      !tombstone || candidateVersion > currentVersion ||
      (candidateVersion === currentVersion && candidate.rumorId < tombstone.rumorId)
    ) tombstone = candidate;
  }
  return tombstone ?? head;
}

function compareBytes(a: Uint8Array, b: Uint8Array): number {
  for (let i = 0; i < Math.min(a.length, b.length); i++) {
    if (a[i] !== b[i]) return a[i] - b[i];
  }
  return a.length - b.length;
}

function compareText(a: string, b: string): number {
  return a < b ? -1 : a > b ? 1 : 0;
}

function compareCategoryOrder(a: CategoryDocument, b: CategoryDocument): number {
  if (a.position !== b.position) {
    if (a.position === undefined) return 1;
    if (b.position === undefined) return -1;
    return compareText(a.position, b.position);
  }
  return compareBytes(encoder.encode(a.name ?? ""), encoder.encode(b.name ?? "")) || compareText(a.id, b.id);
}

/** CORD-03 §4: cap live Categories by ID first, then return them in sidebar order. No ACL state is changed. */
export function projectCategories(categories: Iterable<CategoryDocument>): CategoryDocument[] {
  return Array.from(categories).filter((category) => !category.deleted)
    .sort((a, b) => compareText(a.id, b.id)).slice(0, 100).sort(compareCategoryOrder);
}
