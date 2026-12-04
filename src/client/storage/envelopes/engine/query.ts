/**
 * Bounded, revision-pinned reads: exact lookups, envelope and rumor pages, counts, group winners and held totals.
 * @module
 */
import type { Rumor } from "applesauce-core/helpers/event";
import type { Filter } from "applesauce-core/helpers/filter";
import {
  compareKey,
  type EnvelopeRange,
  type EnvelopeRow,
  type Key,
  type RangeEntry,
  type Rows,
  type RumorRange,
  type RumorRow,
  type Transaction,
} from "../backend.ts";
import { envelopeInRange, envelopeKey, rumorInRange, rumorKeys, rumorScope } from "../derive.ts";
import { inScope } from "../indexed.ts";
import {
  type EnvelopeFilters,
  type EnvelopeGroup,
  EnvelopePageBudgetError,
  type EnvelopeQuery,
  type EnvelopeScope,
  type EnvelopeSyncPair,
  type HeldTotals,
  type LatestRumor,
  type Page,
  type PageResult,
  type StoredEnvelope,
  type TakeBackRecord,
} from "../database.ts";
import { sourceKey } from "../evidence.ts";
import {
  binding,
  checkIds,
  collect,
  cursor,
  filterList,
  matchesEnvelope,
  matchesRumor,
  matchesScope,
  MAX_VALUE_BYTES,
  pageStart,
  SCAN_BUDGET,
  valueBytes,
} from "../query.ts";
import { checked, type EngineContext } from "./lifecycle.ts";

// Keep the sorting prepass small even when many OR branches each contain a valid bounded ID list.
const MAX_EXACT_IDS = 32;

/**
 * Sort only coordinates, not payloads. The transaction pins both passes; collect still enforces page byte/row
 * budgets on the reread. At most 32 primary reads precede the first yield, independent of partition size.
 */
async function* exactRows<K extends "rumors" | "envelopes">(
  tx: Transaction,
  table: K,
  partition: string,
  ids: Iterable<string>,
  select: (row: Rows[K]) => Key | undefined,
  after?: Key,
): AsyncGenerator<{ key: Key; row: Rows[K] }> {
  const entries: { id: string; key: Key }[] = [];
  for (const id of ids) {
    const row = await tx.get(table, [partition, id]);
    const key = row && select(row);
    if (key && (!after || compareKey(key, after) > 0)) entries.push({ id, key });
  }
  entries.sort((a, b) => compareKey(a.key, b.key));
  for (const { id, key } of entries) {
    const row = await tx.get(table, [partition, id]);
    if (row) yield { key, row };
  }
}

/** A seek is safe only if the tag pair is necessary in every active OR branch. */
function commonTagSeek(filters: ReturnType<typeof filterList>): [string, string] | undefined {
  const candidates = filters.map((filter) => {
    const pairs = new Map<string, [string, string]>();
    for (const [key, values] of Object.entries(filter)) {
      if ((key[0] !== "#" && key[0] !== "&") || key.length < 2 || !Array.isArray(values)) continue;
      const name = key.slice(1);
      const strings = values.filter((value): value is string => typeof value === "string");
      if (key[0] === "&") {
        for (const value of strings) pairs.set(JSON.stringify([name, value]), [name, value]);
      } else {
        const required = Reflect.get(filter, `&${name}`) as string[] | undefined;
        const alternatives = [...new Set(strings)].filter((value) => !required?.includes(value));
        const [value] = alternatives;
        if (alternatives.length === 1) pairs.set(JSON.stringify([name, value]), [name, value]);
      }
    }
    return pairs;
  });
  const common = [...candidates[0]].filter(([key]) => candidates.every((pairs) => pairs.has(key))).map(([, pair]) =>
    pair
  );
  // Exact targets are typically more selective than their channel.
  return common.find(([name]) => name === "e") ?? common.find(([name]) => name !== "channel") ?? common[0];
}

function protocolBoundary(scope: EnvelopeScope): Key | undefined {
  if (!scope.beforeProtocol) return undefined;
  const { ms, id } = scope.beforeProtocol;
  if (scope.order !== "protocol" || !Number.isSafeInteger(ms) || !id || id.length > 512) {
    throw new TypeError("A protocol boundary requires protocol order, an integer millisecond, and a rumor ID");
  }
  return [-ms, id];
}

/** Bounded partition-local exact wrap lookups. */
export function has(
  ctx: EngineContext,
  wrapIds: readonly string[],
  scope: EnvelopeScope,
): Promise<ReadonlySet<string>> {
  checkIds(wrapIds);
  const ids = [...new Set(wrapIds)];
  return ctx.backend.run(false, async (tx) => {
    const hits = new Set<string>();
    if (!await checked(tx, scope)) return hits;
    const onlyPartition = scope.planeType === undefined && scope.channelId === undefined &&
      scope.epoch === undefined &&
      scope.disposition === undefined && scope.source === undefined && scope.sources === undefined &&
      scope.hasHeldSource === undefined;
    for (const id of ids) {
      const key = [scope.partition, id];
      if (onlyPartition && tx.exists) {
        if (await tx.exists("envelopes", "", key)) hits.add(id);
      } else {
        const row = await tx.get("envelopes", key);
        if (row && matchesScope(row.value, scope)) hits.add(id);
      }
    }
    return hits;
  });
}

/** Project outer wrap coordinates in wrap order, with strict revision-pinned pages. */
export function inventory(
  ctx: EngineContext,
  filter: Filter,
  scope: EnvelopeScope,
  page: Page,
): Promise<PageResult<EnvelopeSyncPair>> {
  filterList(filter);
  if (filter.search !== undefined) throw new TypeError("Reconciliation inventory does not support search");
  const name = binding("inventory", ctx.identity, scope, filter);
  return ctx.backend.run(false, async (tx) => {
    const state = await checked(tx, scope);
    const revision = state?.revision ?? 0;
    const start = pageStart({ ...page, consistency: "strict" }, name, revision);
    if (!state || filter.limit === 0) return { rows: [], revision };
    const counts = (start?.state ?? [0]) as number[];
    if (!Array.isArray(counts) || counts.length !== 1 || !Number.isSafeInteger(counts[0]) || counts[0] < 0) {
      throw new TypeError("Invalid inventory cursor");
    }
    const range: EnvelopeRange = {
      partition: scope.partition,
      order: "wrap",
      ...(filter.authors?.length === 1 ? { wrapAddress: filter.authors[0] } : {}),
      ...(filter.since === undefined ? {} : { since: filter.since }),
      ...(filter.until === undefined ? {} : { until: filter.until }),
    };
    // Use strict revision-pinned pages: a changed partition must restart its inventory.
    return collect(
      tx.envelopeRange(range, start?.key),
      ({ value }) => {
        if (!matchesScope(value, scope) || !matchesRumor(filter, value.wrap)) return;
        if (counts[0] >= (filter.limit ?? Infinity)) return;
        counts[0]++;
        return { id: value.wrapId, created_at: value.wrapCreatedAt };
      },
      page,
      name,
      revision,
      counts,
      start?.revision,
      () => counts[0] >= (filter.limit ?? Infinity),
    );
  });
}

/** Page exact envelope evidence in wrap order unless an insertion or expiry order is selected. */
export function envelopes(
  ctx: EngineContext,
  query: EnvelopeQuery,
  scope: EnvelopeScope,
  page: Page,
): Promise<PageResult<StoredEnvelope>> {
  if (query.wrapIds) checkIds(query.wrapIds);
  const rumorIds = query.rumorIds && [...new Set(query.rumorIds)].sort();
  if (rumorIds && (rumorIds.length > MAX_EXACT_IDS || query.rumorId !== undefined)) {
    return Promise.reject(new RangeError("Expected at most 32 rumor IDs and no single rumorId"));
  }
  const afterRevision = query.addedAfterRevision;
  const throughRevision = query.addedThroughRevision;
  const byExpiry = query.order === "expiry";
  for (const revision of [afterRevision, throughRevision]) {
    if (
      revision !== undefined &&
      (!Number.isSafeInteger(revision) || revision < 0 || revision === Number.MAX_SAFE_INTEGER)
    ) {
      throw new RangeError("Invalid insertion revision boundary");
    }
  }
  const byInsertion = !byExpiry && (afterRevision !== undefined || throughRevision !== undefined);
  if (rumorIds && (byExpiry || byInsertion)) {
    return Promise.reject(new TypeError("Rumor ID batches are read only in wrap order"));
  }
  const order = byExpiry ? "expiry" : byInsertion ? "added" : "wrap";
  const ids = query.wrapIds && new Set(query.wrapIds);
  const acceptedSources = scope.sources && [...new Set(scope.sources.map(sourceKey))].sort();
  const acceptedKeys = acceptedSources && new Set(acceptedSources);
  const exactWrap = !byInsertion && ids && ids.size <= 1;
  const indexedUnion = !exactWrap && !!acceptedSources && !byExpiry && !byInsertion && query.rumorId === undefined &&
    !rumorIds;
  const name = binding("envelopes", ctx.identity, scope, query);
  return ctx.backend.run(false, async (tx) => {
    const state = await checked(tx, scope);
    const revision = state?.revision ?? 0;
    const start = pageStart(page, name, revision);
    if (!state) return { rows: [], revision };
    const baseline = start?.revision ?? revision;
    const upper = Math.min(throughRevision ?? baseline, baseline);
    const range: EnvelopeRange = {
      partition: scope.partition,
      order,
      ...(scope.channelId === undefined ? {} : { channelId: scope.channelId }),
      ...(scope.disposition === undefined ? {} : { disposition: scope.disposition }),
      ...(scope.planeType === undefined ? {} : { planeType: scope.planeType }),
      ...(scope.epoch === undefined ? {} : { epoch: scope.epoch }),
      ...(scope.hasHeldSource === undefined ? {} : { held: scope.hasHeldSource }),
      ...(scope.source === undefined ? {} : { source: sourceKey(scope.source) }),
      ...(query.author === undefined ? {} : { author: query.author }),
      ...(query.rumorId === undefined ? {} : { rumorId: query.rumorId }),
      ...(query.wrapAddress === undefined ? {} : { wrapAddress: query.wrapAddress }),
      ...(byInsertion ? { addedThrough: upper } : {}),
      ...(byInsertion && afterRevision !== undefined ? { addedAfter: afterRevision } : {}),
      ...(byExpiry && query.expiresBy !== undefined ? { expiresBy: query.expiresBy } : {}),
    };
    async function* exact(): AsyncGenerator<RangeEntry<EnvelopeRow>> {
      if (ids?.size !== 1) return;
      const row = await tx.get("envelopes", [scope.partition, ids.values().next().value!]);
      const key = row && envelopeKey(row, order);
      if (row && key && (!start || compareKey(key, start.key) > 0)) yield { key, row };
    }
    async function* walked(): AsyncGenerator<RangeEntry<EnvelopeRow>> {
      if (rumorIds && !(ids && ids.size <= MAX_EXACT_IDS)) {
        // One rumor range at a time, in rumor-ID order; the continuation leads with the rumor ID.
        for (const rumorId of rumorIds) {
          if (start && compareKey([rumorId], [start.key[0]!]) < 0) continue;
          const after = start?.key[0] === rumorId ? start.key.slice(1) : undefined;
          for await (const entry of tx.envelopeRange({ ...range, rumorId }, after)) {
            yield { ...entry, key: [rumorId, ...entry.key] };
          }
        }
        return;
      }
      if (ids && ids.size <= MAX_EXACT_IDS && !indexedUnion && !byInsertion) {
        yield* exactRows(
          tx,
          "envelopes",
          scope.partition,
          ids,
          (row) => envelopeInRange(row, range) ? envelopeKey(row, order) : undefined,
          start?.key,
        );
        return;
      }
      if (indexedUnion && acceptedSources) {
        // One source at a time, in source-key order; emit duplicate wraps only under their first matching source.
        // The continuation leads with that source and cannot cross scopes.
        for (const source of acceptedSources) {
          if (start && compareKey([source], [start.key[0]!]) < 0) continue;
          const after = start?.key[0] === source ? start.key.slice(1) : undefined;
          for await (const { key, row } of tx.envelopeRange({ ...range, source }, after)) {
            yield { key: [source, ...key], row };
          }
        }
        return;
      }
      yield* tx.envelopeRange(range, start?.key);
    }
    const result = await collect(
      exactWrap ? exact() : walked(),
      ({ value, addedRevision }, key) =>
        addedRevision <= upper && (afterRevision === undefined || addedRevision > afterRevision) &&
          (!indexedUnion || !value.sources.some((source) => {
            const other = sourceKey(source);
            return acceptedKeys!.has(other) && other < (key[0] as string);
          })) &&
          matchesScope(value, scope) &&
          matchesEnvelope(value, query, ids)
          ? value
          : undefined,
      page,
      name,
      revision,
      undefined,
      start?.revision,
    );
    return { ...result, boundaryRevision: baseline, insertionRevision: state.insertionRevision ?? 0 };
  });
}

async function* matchingRumors(
  tx: Transaction,
  scope: EnvelopeScope,
  filters: ReturnType<typeof filterList>,
  after?: Key,
): AsyncGenerator<RangeEntry<RumorRow>> {
  const active = filters.filter((filter) => filter.limit !== 0 && !filter.search);
  if (!active.length) return;
  const p = scope.partition;
  const only = active.length === 1 ? active[0] : undefined;
  const until = filters.every((filter) => filter.until !== undefined)
    ? Math.max(...filters.map((filter) => filter.until!))
    : undefined;
  const since = filters.every((filter) => filter.since !== undefined)
    ? Math.min(...filters.map((filter) => filter.since!))
    : undefined;
  const boundary = protocolBoundary(scope);
  const tag = commonTagSeek(active);
  const range: RumorRange = {
    partition: p,
    order: scope.order === "protocol" ? "protocol" : "nip01",
    ...(tag ? { tag } : {}),
    ...(only?.authors?.length === 1 ? { author: only.authors[0] } : {}),
    ...(only?.kinds?.length === 1 ? { kind: only.kinds[0] } : {}),
    ...(since === undefined ? {} : { since }),
    ...(until === undefined ? {} : { until }),
    ...(boundary ? { beforeProtocol: boundary } : {}),
  };
  const joined = rumorScope(scope);
  if (filters.length && filters.every((filter) => filter.ids)) {
    const ids = [...new Set(filters.flatMap((filter) => filter.ids!))];
    if (!ids.length || ids.length > MAX_EXACT_IDS) {
      if (!ids.length) return;
    } else {
      const select = (row: RumorRow) => rumorInRange(row, range) ? rumorKeys(row, range.order)[0] : undefined;
      for await (const entry of exactRows(tx, "rumors", p, ids, select, after)) {
        const { match, cost } = await inScope(tx, p, entry.row!.id, joined);
        yield match ? { ...entry, cost } : { key: entry.key, cost };
      }
      return;
    }
  }
  yield* tx.rumorRange(joined ? { ...range, scope: joined } : range, after);
}

/** Read deduplicated rumors in NIP-01 order, or the requested CORD millisecond order. */
export function rumors(
  ctx: EngineContext,
  filters: EnvelopeFilters,
  scope: EnvelopeScope,
  page: Page,
): Promise<PageResult<Rumor>> {
  const list = filterList(filters);
  protocolBoundary(scope);
  const query = binding("rumors", ctx.identity, scope, list);
  return ctx.backend.run(false, async (tx) => {
    const state = await checked(tx, scope);
    const revision = state?.revision ?? 0;
    const start = pageStart(page, query, revision);
    if (!state) return { rows: [], revision };
    const counts = (start?.state ?? list.map(() => 0)) as number[];
    if (!Array.isArray(counts) || counts.length !== list.length || !counts.every(Number.isSafeInteger)) {
      throw new TypeError("Invalid rumor cursor");
    }
    return await collect(
      matchingRumors(tx, scope, list, start?.key),
      ({ value, addedRevision }) => {
        if (addedRevision > (start?.revision ?? revision)) return;
        const matched = list.map((filter, index) =>
          counts[index] < (filter.limit ?? Infinity) && matchesRumor(filter, value)
        );
        if (!matched.includes(true)) return;
        for (let index = 0; index < matched.length; index++) if (matched[index]) counts[index]++;
        return value;
      },
      page,
      query,
      revision,
      counts,
      start?.revision,
      () => list.every((filter, index) => counts[index] >= (filter.limit ?? Infinity)),
    );
  });
}

/** Count the union of filtered rumors; selective native counts skip payloads, and fallback yields between batches. */
export async function count(ctx: EngineContext, filters: EnvelopeFilters, scope: EnvelopeScope): Promise<number> {
  const list = filterList(filters);
  protocolBoundary(scope);
  const filter = list.length === 1 ? list[0] : undefined;
  if (filter && scope.beforeProtocol === undefined) {
    const restrictions = Object.entries(filter).filter(([key, value]) => key !== "limit" && value !== undefined);
    let range: RumorRange | undefined;
    // Adapters that cannot join the scope in a native count decline it, and the count pages instead.
    const joined = rumorScope(scope);
    const base = { partition: scope.partition, order: "nip01" as const, ...(joined ? { scope: joined } : {}) };
    if (!restrictions.length) range = base;
    else if (restrictions.length === 1) {
      const [key, values] = restrictions[0];
      if (Array.isArray(values) && values.length === 1) {
        if (key === "authors" && typeof values[0] === "string") range = { ...base, author: values[0] };
        else if (key === "kinds" && typeof values[0] === "number") range = { ...base, kind: values[0] };
        else if ((key.startsWith("#") || key.startsWith("&")) && key.length > 1 && typeof values[0] === "string") {
          range = { ...base, tag: [key.slice(1), values[0]] };
        }
      }
    }
    if (range) {
      const fast = await ctx.backend.run(false, async (tx) => {
        if (!await checked(tx, scope)) return 0;
        return await tx.countRumors(range);
      });
      if (fast !== undefined) return Math.min(fast, filter.limit ?? Infinity);
    }
  }
  let total = 0;
  let after: string | undefined;
  do {
    const page = await rumors(ctx, list, scope, { limit: 128, cursor: after });
    total += page.rows.length;
    after = page.cursor;
  } while (after);
  return total;
}

/** Page raw group winners; groups are sorted by key, winners by NIP-01 time and tie-break. */
export function latest(
  ctx: EngineContext,
  filters: EnvelopeFilters,
  scope: EnvelopeScope,
  group: EnvelopeGroup,
  page: Page,
): Promise<PageResult<LatestRumor>> {
  const list = filterList(filters);
  const query = binding("latest", ctx.identity, scope, group, list);
  return ctx.backend.run(false, async (tx) => {
    const state = await checked(tx, scope);
    const revision = state?.revision ?? 0;
    const start = pageStart(page, query, revision);
    if (!state) return { rows: [], revision };
    const joined = rumorScope(scope);
    const range: RumorRange = {
      partition: scope.partition,
      ...(group === "author" ? { order: "author" as const } : { order: "tag" as const, groupTag: group.slice(1) }),
      ...(joined ? { scope: joined } : {}),
    };
    const tracker = { winner: (start?.state as { winner?: string } | undefined)?.winner };
    const rows: LatestRumor[] = [];
    let steps = 0;
    let bytes = 0;
    let last = start?.key;
    const max = page.maxBytes ?? MAX_VALUE_BYTES;
    const baseline = start?.revision ?? revision;
    for await (const { key, row, cost } of tx.rumorRange(range, start?.key)) {
      if (row) {
        const size = valueBytes(row);
        if (bytes + size > max) {
          if (!steps) throw new EnvelopePageBudgetError();
          return { rows, revision, cursor: cursor(query, baseline, last!, tracker), changed: baseline !== revision };
        }
        bytes += size;
        const value = key[0] as string;
        if (
          row.addedRevision <= baseline && tracker.winner !== value &&
          list.some((filter) => matchesRumor(filter, row.value))
        ) {
          rows.push({ group: value, rumor: row.value });
          tracker.winner = value;
        }
      }
      last = key;
      steps += cost ?? 0;
      if (++steps >= SCAN_BUDGET || rows.length >= page.limit || bytes >= max) {
        return { rows, revision, cursor: cursor(query, baseline, key, tracker), changed: baseline !== revision };
      }
    }
    return { rows, revision, changed: baseline !== revision };
  });
}

/** Page held accounting without materializing a whole partition. */
export function held(
  ctx: EngineContext,
  scope: EnvelopeScope,
  page: Page,
  byAuthor = false,
): Promise<PageResult<HeldTotals>> {
  const query = binding("held", ctx.identity, scope, byAuthor);
  return ctx.backend.run(false, async (tx) => {
    const state = await checked(tx, scope);
    const revision = state?.revision ?? 0;
    const start = pageStart(page, query, revision);
    if (!state) return { rows: [], revision };
    const rows: HeldTotals[] = [];
    let group = start?.state as HeldTotals | undefined;
    let last = start?.key;
    let steps = 0;
    let bytes = 0;
    const max = page.maxBytes ?? MAX_VALUE_BYTES;
    const baseline = start?.revision ?? revision;
    const range: EnvelopeRange = {
      partition: scope.partition,
      order: "held",
      ...(scope.channelId === undefined ? {} : { channelId: scope.channelId }),
    };
    for await (const { key, row } of tx.envelopeRange(range, last)) {
      if (row) {
        const size = valueBytes(row);
        if (bytes + size > max) {
          if (!steps) throw new EnvelopePageBudgetError();
          return { rows, revision, cursor: cursor(query, baseline, last!, group), changed: baseline !== revision };
        }
        bytes += size;
        const { value, addedRevision } = row;
        if (addedRevision <= baseline && matchesScope(value, scope)) {
          const channelId = value.plane.channelId!;
          const author = byAuthor ? value.author : undefined;
          if (!group || group.channelId !== channelId || group.author !== author) {
            if (group) rows.push(group);
            if (rows.length >= page.limit) {
              return { rows, revision, cursor: cursor(query, baseline, last!), changed: baseline !== revision };
            }
            group = { channelId, author, count: 0, bytes: 0 };
          }
          group.count++;
          group.bytes += value.size;
        }
      }
      last = key;
      if (++steps >= SCAN_BUDGET || bytes >= max) {
        return { rows, revision, cursor: cursor(query, baseline, key, group), changed: baseline !== revision };
      }
    }
    if (group) rows.push(group);
    return { rows, revision, changed: baseline !== revision };
  });
}

/** Page durable take-back scans and obligations. */
export function takeBack(
  ctx: EngineContext,
  scope: EnvelopeScope,
  page: Page,
  selector: { id?: string; prefix?: string } = {},
): Promise<PageResult<TakeBackRecord>> {
  const query = binding("takeBack", ctx.identity, scope, selector);
  return ctx.backend.run(false, async (tx) => {
    const state = await checked(tx, scope);
    const revision = state?.obligationRevision ?? 0;
    const start = pageStart(page, query, revision);
    if (!state) return { rows: [], revision };
    if (selector.id !== undefined) {
      const row = await tx.get("takeBack", [scope.partition, selector.id]);
      if (row && valueBytes(row) > (page.maxBytes ?? MAX_VALUE_BYTES)) throw new EnvelopePageBudgetError();
      return { rows: row && row.id.startsWith(selector.prefix ?? "") ? [row.value] : [], revision };
    }
    async function* selected() {
      const prefix = selector.prefix;
      const after = start?.key ?? (prefix ? [scope.partition, prefix] : undefined);
      if (prefix && !start) {
        const first = await tx.get("takeBack", [scope.partition, prefix]);
        if (first) yield { key: [scope.partition, first.id], row: first };
      }
      for await (const row of tx.scan("takeBack", "", [scope.partition], after)) {
        if (prefix && !row.row.id.startsWith(prefix)) break;
        yield row;
      }
    }
    return await collect(
      selected(),
      ({ value }) => value,
      page,
      query,
      revision,
      undefined,
      start?.revision,
    );
  });
}
