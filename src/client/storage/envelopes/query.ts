import type { Rumor } from "applesauce-core/helpers/event";
import type { Filter } from "applesauce-core/helpers/filter";
import type { Key, RumorRange } from "./backend.ts";
import {
  type EnvelopeFilters,
  EnvelopePageBudgetError,
  type EnvelopeQuery,
  type EnvelopeScope,
  type EnvelopeSource,
  type Page,
  type PageResult,
  StaleEnvelopeCursorError,
  type StoredEnvelope,
} from "./database.ts";
import { sourceKey } from "./evidence.ts";

/** Adapter-owned hard bounds, in addition to any smaller store limits. */
export const MAX_PAGE_ROWS = 512;
export const MAX_LOOKUP_IDS = 512;
export const MAX_VALUE_BYTES: number = 8 * 1024 * 1024;
/** Rows one scan may inspect before it yields a resumable cursor. */
export let SCAN_BUDGET: number = 2048;

/**
 * Replace the scan budget and return the previous one. Test infrastructure only (lets suites exceed one scan with a
 * small dataset); internal module, not re-exported from any barrel.
 */
export function setScanBudget(rows: number): number {
  const previous = SCAN_BUDGET;
  SCAN_BUDGET = rows;
  return previous;
}

/** Measure UTF-8 serialization, including metadata and non-ASCII content. */
export function valueBytes(value: unknown): number {
  return new TextEncoder().encode(JSON.stringify(value)).byteLength;
}

/** Approximate serialized envelope/index material for scheduler admission and bounded batches. */
export function envelopeWriteBytes(
  envelope: {
    sources: readonly unknown[];
    wrapId: string;
    rumorId: string;
    partition: string;
    rumor: { tags: string[][] };
  },
): number {
  const keys = envelope.sources.length + 1;
  const keyBytes = envelope.wrapId.length + envelope.rumorId.length + envelope.partition.length + 100;
  const tagIndexBytes = valueBytes(envelope.rumor.tags) +
    envelope.rumor.tags.length * (envelope.partition.length + envelope.rumorId.length + 32);
  return valueBytes(envelope) + 32 * (keys * keyBytes + valueBytes(envelope.sources)) + tagIndexBytes * 2;
}

/** Check count and byte limits at database entry, even when the store scheduler is bypassed. */
export function checkIds(ids: readonly string[]): void {
  if (ids.length > MAX_LOOKUP_IDS || valueBytes(ids) > 64 * 1024) throw new RangeError("Too many lookup IDs");
}

/** Bound lists and mutation input before opening transactions. */
export function checkBatch(value: readonly unknown[]): void {
  if (value.length > MAX_LOOKUP_IDS || valueBytes(value) > MAX_VALUE_BYTES) {
    throw new RangeError("Envelope database batch exceeds its limits");
  }
}

interface Cursor {
  binding: string;
  revision: number;
  key: Key;
  state?: unknown;
}

function canonical(value: unknown): unknown {
  if (!value || typeof value !== "object") return value;
  if (Array.isArray(value)) return value.map(canonical);
  const record = value as Record<string, unknown>;
  return Object.fromEntries(Object.keys(record).sort().map((key) => [key, canonical(record[key])]));
}

/** Version of cursor keys; a cursor minted under another layout of keys no longer belongs to its query. */
const CURSOR_FORMAT = 2;

/** Canonical, size-bounded query binding for opaque cursors. */
export function binding(...args: unknown[]): string {
  const result = JSON.stringify(canonical([CURSOR_FORMAT, ...args]));
  if (valueBytes(result) > 128 * 1024) throw new RangeError("Envelope query exceeds its byte limit");
  return result;
}

/** Decode and validate an exclusive cursor before scanning. */
export function pageStart(page: Page, query: string, revision: number): Cursor | undefined {
  if (!Number.isSafeInteger(page.limit) || page.limit < 1 || page.limit > MAX_PAGE_ROWS) {
    throw new RangeError(`Envelope page limit must be between 1 and ${MAX_PAGE_ROWS}`);
  }
  if (
    page.maxBytes !== undefined && (!Number.isSafeInteger(page.maxBytes) || page.maxBytes < 1 ||
      page.maxBytes > MAX_VALUE_BYTES)
  ) throw new RangeError("Invalid envelope page byte budget");
  if (page.cursor === undefined) return undefined;
  if (page.cursor.length > 300_000) throw new TypeError("Invalid envelope cursor");
  const cursor = JSON.parse(page.cursor) as Cursor;
  if (
    !cursor || cursor.binding !== query || !Array.isArray(cursor.key) ||
    cursor.key.some((part) => typeof part !== "string" && (typeof part !== "number" || !Number.isFinite(part)))
  ) {
    throw new TypeError("Envelope cursor does not belong to this query");
  }
  if (cursor.revision !== revision && page.consistency !== "reconcile") throw new StaleEnvelopeCursorError();
  return cursor;
}

/** Encode a query-bound exclusive continuation; not a portable serialized offset. */
export function cursor(binding: string, revision: number, key: Key, state?: unknown): string {
  return JSON.stringify({ binding, revision, key, state });
}

function hasAcceptedSource(envelope: StoredEnvelope, sources: readonly EnvelopeSource[]): boolean {
  const keys = new Set(sources.map(sourceKey));
  return envelope.sources.some((source) => keys.has(sourceKey(source)));
}

/** Match verified envelope metadata, not mutable or inferred plane authority. */
export function matchesScope(envelope: StoredEnvelope, scope: EnvelopeScope): boolean {
  return envelope.partition === scope.partition &&
    (scope.planeType === undefined || envelope.plane.type === scope.planeType) &&
    (scope.channelId === undefined || envelope.plane.channelId === scope.channelId) &&
    (scope.epoch === undefined || envelope.plane.epoch === scope.epoch) &&
    (scope.disposition === undefined || envelope.projection.disposition === scope.disposition) &&
    (scope.hasHeldSource === undefined || scope.hasHeldSource === hasHeldSource(envelope)) &&
    (!scope.source || envelope.sources.some((source) => sourceKey(source) === sourceKey(scope.source!))) &&
    (!scope.sources || hasAcceptedSource(envelope, scope.sources));
}

/** Scope an envelope for per-source repair independently of actual retained-hold accounting. */
export function hasHeldSource(envelope: StoredEnvelope): boolean {
  return envelope.projection.disposition === "held" ||
    envelope.projection.sourceAdmissions?.some((source) => source.disposition === "held") === true;
}

/** Envelope-only selectors; all supplied constraints intersect. */
export function matchesEnvelope(
  envelope: StoredEnvelope,
  query: EnvelopeQuery,
  ids?: ReadonlySet<string>,
): boolean {
  return (!ids || ids.has(envelope.wrapId)) &&
    (query.rumorId === undefined || query.rumorId === envelope.rumorId) &&
    (query.rumorIds === undefined || query.rumorIds.includes(envelope.rumorId)) &&
    (query.wrapAddress === undefined || query.wrapAddress === envelope.wrapAddress) &&
    (query.author === undefined || query.author === envelope.author) &&
    (query.minMs === undefined || query.minMs <= envelope.ms) &&
    (query.maxMs === undefined || query.maxMs >= envelope.ms) &&
    (query.expiresBy === undefined || (envelope.expiresAt !== undefined && envelope.expiresAt <= query.expiresBy)) &&
    (query.beforeRevision === undefined || envelope.projection.judgmentRevision < query.beforeRevision);
}

/** Normalize bounded filter count without changing the AND-within / OR-across semantics. */
export function filterList(filters: EnvelopeFilters): readonly Filter[] {
  const result = Array.isArray(filters) ? filters as readonly Filter[] : [filters as Filter];
  if (result.length > 32 || valueBytes(result) > 64 * 1024) throw new RangeError("Envelope filters exceed limits");
  for (const filter of result) {
    if (filter.limit !== undefined && (!Number.isSafeInteger(filter.limit) || filter.limit < 0)) {
      throw new RangeError("Invalid envelope filter limit");
    }
    if (filter.ids) checkIds(filter.ids);
    if (filter.authors) checkIds(filter.authors);
    if (
      (filter.since !== undefined && !Number.isSafeInteger(filter.since)) ||
      (filter.until !== undefined && !Number.isSafeInteger(filter.until))
    ) throw new RangeError("Invalid envelope filter time bound");
  }
  return result;
}

/** Whether the indexed predicates alone prove a filter; limits apply to the count separately. */
export function coversFilter(range: Partial<RumorRange>, filter: Filter): boolean {
  return Object.entries(filter).every(([key, values]) => {
    if (values === undefined || key === "limit") return true;
    if (key === "since" || key === "until") return values === range[key];
    if (!Array.isArray(values) || values.length !== 1) return false;
    if (key === "authors") return values[0] === range.author;
    if (key === "kinds") return values[0] === range.kind;
    return (key.startsWith("#") || key.startsWith("&")) && range.tag?.[0] === key.slice(1) &&
      range.tag[1] === values[0];
  });
}

/** Match exact IDs, authors, inclusive seconds and arbitrary tag names, including Applesauce `&` conjunctions. */
export function matchesRumor(filter: Filter, rumor: Rumor): boolean {
  if (
    filter.limit === 0 || filter.search ||
    (filter.ids && !filter.ids.includes(rumor.id)) ||
    (filter.authors && !filter.authors.includes(rumor.pubkey)) ||
    (filter.kinds && !filter.kinds.includes(rumor.kind)) ||
    (filter.since !== undefined && rumor.created_at < filter.since) ||
    (filter.until !== undefined && rumor.created_at > filter.until)
  ) return false;
  for (const [key, input] of Object.entries(filter)) {
    if ((key[0] !== "#" && key[0] !== "&") || key.length < 2) continue;
    const values = input as readonly string[] | undefined;
    if (!values?.length) continue;
    const has = (value: string) => rumor.tags.some((tag) => tag[0] === key.slice(1) && tag[1] === value);
    if (key[0] === "&") {
      if (!values.every(has)) return false;
    } else {
      const required = Reflect.get(filter, `&${key.slice(1)}`) as readonly string[] | undefined;
      const alternatives = values.filter((value) => !required?.includes(value));
      if (alternatives.length && !alternatives.some(has)) return false;
    }
  }
  return true;
}

/** Collect one bounded page from a range walk, projecting rows and minting a continuation cursor. */
export async function collect<T, R>(
  input: AsyncIterable<{ key: Key; row?: T; cost?: number }>,
  project: (row: T, key: Key) => R | undefined | Promise<R | undefined>,
  page: Page,
  query: string,
  revision: number,
  state?: unknown,
  baseline: number = revision,
  finished?: () => boolean,
  after?: Key,
): Promise<PageResult<R>> {
  const rows: R[] = [];
  let steps = 0;
  let bytes = 0;
  let last = after;
  const max = page.maxBytes ?? MAX_VALUE_BYTES;
  for await (const { key, row, cost } of input) {
    // An inspected entry outside the range costs a step but no bytes, and the cursor still moves past it.
    if (row === undefined) {
      steps += cost ?? 0;
      last = key;
      if (++steps >= SCAN_BUDGET) {
        return { rows, revision, cursor: cursor(query, baseline, key, state), changed: revision !== baseline };
      }
      continue;
    }
    const size = valueBytes(row);
    if (bytes + size > max) {
      if (steps === 0) throw new EnvelopePageBudgetError();
      return { rows, revision, cursor: cursor(query, baseline, last!, state), changed: revision !== baseline };
    }
    bytes += size;
    steps += cost ?? 0;
    const value = await project(row, key);
    if (value !== undefined) {
      rows.push(value);
    }
    last = key;
    if (finished?.()) return { rows, revision, changed: revision !== baseline };
    if (++steps >= SCAN_BUDGET || rows.length >= page.limit || bytes >= max) {
      return { rows, revision, cursor: cursor(query, baseline, key, state), changed: revision !== baseline };
    }
  }
  return { rows, revision, changed: revision !== baseline };
}
