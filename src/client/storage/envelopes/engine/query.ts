/**
 * Bounded, revision-pinned reads: exact lookups, envelope and rumor pages, counts, group winners and held totals.
 * @module
 */
import type { Rumor } from "applesauce-core/helpers/event";
import type { Filter } from "applesauce-core/helpers/filter";
import { compareKey, type EnvelopeRow, type Key, type Transaction } from "../backend.ts";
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
import { hasScopedRumor } from "./rows.ts";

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

/** Project outer wrap coordinates using the existing author/time indexes and strict revision-pinned pages. */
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
    const prefix: Key = [scope.partition];
    const singleAuthor = filter.authors?.length === 1;
    if (singleAuthor) prefix.push(filter.authors![0]);
    const lower = filter.until !== undefined ? [...prefix, -filter.until] : undefined;
    const after = lower && (!start || compareKey(start.key, lower) < 0) ? lower : start?.key;
    async function* scan() {
      for await (const entry of tx.scan("envelopes", singleAuthor ? "address" : "order", prefix, after)) {
        if (filter.since !== undefined && entry.row.value.wrapCreatedAt < filter.since) break;
        yield entry;
      }
    }
    // Use strict revision-pinned pages: a changed partition must restart its inventory.
    return collect(
      scan(),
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

/** Page exact envelope evidence in wrap order unless an indexed sweep order is selected. */
export function envelopes(
  ctx: EngineContext,
  query: EnvelopeQuery,
  scope: EnvelopeScope,
  page: Page,
): Promise<PageResult<StoredEnvelope>> {
  if (query.wrapIds) checkIds(query.wrapIds);
  const afterRevision = query.addedAfterRevision;
  const throughRevision = query.addedThroughRevision;
  const expiresBy = query.expiresBy;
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
  const ids = query.wrapIds && new Set(query.wrapIds);
  const acceptedSources = scope.sources && [...new Set(scope.sources.map(sourceKey))].sort();
  const acceptedKeys = acceptedSources && new Set(acceptedSources);
  const exactWrap = !byInsertion && ids && ids.size <= 1;
  const indexedUnion = !exactWrap && !!acceptedSources && !byExpiry && !byInsertion && query.rumorId === undefined;
  const name = binding("envelopes", ctx.identity, scope, query);
  return ctx.backend.run(false, async (tx) => {
    const state = await checked(tx, scope);
    const revision = state?.revision ?? 0;
    const start = pageStart(page, name, revision);
    if (!state) return { rows: [], revision };
    const p = scope.partition;
    const [index, prefix]: [string, Key] = byExpiry
      ? ["expiry", [p]]
      : byInsertion
      ? scope.channelId === undefined ? ["added", [p]] : ["addedChannel", [p, scope.channelId]]
      : query.rumorId !== undefined
      ? ["relation", [p, query.rumorId]]
      : query.wrapAddress !== undefined
      ? ["address", [p, query.wrapAddress]]
      : scope.hasHeldSource !== undefined
      ? scope.channelId === undefined
        ? ["heldSourceOrder", [p, Number(scope.hasHeldSource)]]
        : ["heldSourceChannelOrder", [p, Number(scope.hasHeldSource), scope.channelId]]
      : scope.channelId !== undefined && scope.disposition !== undefined
      ? query.author === undefined
        ? ["channel", [p, scope.channelId, scope.disposition]]
        : ["author", [p, scope.channelId, scope.disposition, query.author]]
      : scope.source !== undefined
      ? ["sources", [p, sourceKey(scope.source)]]
      : scope.planeType !== undefined && scope.channelId !== undefined && scope.epoch !== undefined
      ? ["plane", [p, scope.planeType, scope.channelId, scope.epoch]]
      : scope.disposition !== undefined
      ? ["disposition", [p, scope.disposition]]
      : scope.channelId !== undefined
      ? ["channelOrder", [p, scope.channelId]]
      : scope.planeType !== undefined
      ? ["planeOrder", [p, scope.planeType]]
      : ["order", [p]];
    async function* exact(): AsyncGenerator<{ key: Key; row: EnvelopeRow }> {
      if (ids?.size !== 1) return;
      const row = await tx.get("envelopes", [p, ids.values().next().value!]);
      const key = row && (byExpiry ? row.expiry : row.order);
      if (row && key && (!start || compareKey(key, start.key) > 0)) yield { key, row };
    }
    const baseline = start?.revision ?? revision;
    const upper = Math.min(throughRevision ?? baseline, baseline);
    async function* scanned(): AsyncGenerator<{ key: Key; row: EnvelopeRow }> {
      if (indexedUnion && acceptedSources) {
        // One indexed cursor prefix at a time, in source-key order; emit duplicate wraps only under their
        // first matching source. The continuation includes that source prefix and cannot cross scopes.
        for (const key of acceptedSources) {
          if (start && compareKey([key], [start.key[1]!]) < 0) continue;
          const after = start?.key[1] === key ? start.key : undefined;
          yield* tx.scan("envelopes", "sources", [p, key], after);
        }
        return;
      }
      const after = start?.key ??
        (byInsertion && afterRevision !== undefined ? [...prefix, afterRevision + 1] : undefined);
      for await (const candidate of tx.scan("envelopes", index, prefix, after)) {
        if (byInsertion && candidate.row.addedRevision > upper) break;
        if (byExpiry && expiresBy !== undefined && (candidate.key[1] as number) > expiresBy) break;
        yield candidate;
      }
    }
    const result = await collect(
      exactWrap ? exact() : scanned(),
      ({ value, addedRevision }, key) =>
        addedRevision <= upper && (afterRevision === undefined || addedRevision > afterRevision) &&
          (!indexedUnion || !value.sources.some((source) => {
            const other = sourceKey(source);
            return acceptedKeys!.has(other) && other < (key[1] as string);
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
) {
  const active = filters.filter((filter) => filter.limit !== 0 && !filter.search);
  if (!active.length) return;
  const p = scope.partition;
  const only = active.length === 1 ? active[0] : undefined;
  const chosen = commonTagSeek(active);
  const protocol = scope.order === "protocol";
  const boundary = protocolBoundary(scope);
  const [index, prefix]: [string, Key] = chosen
    ? [protocol ? "chronologicalTags" : "tags", [p, ...chosen]]
    : protocol
    ? ["chronological", [p]]
    : only?.authors?.length === 1
    ? ["author", [p, only.authors[0]]]
    : only?.kinds?.length === 1
    ? ["kind", [p, only.kinds[0]]]
    : ["order", [p]];
  if (filters.length && filters.every((filter) => filter.ids)) {
    const ids = [...new Set(filters.flatMap((filter) => filter.ids!))];
    if (!ids.length) return;
    if (ids.length === 1) {
      const row = await tx.get("rumors", [p, ids[0]]);
      if (!row) return;
      const key = protocol ? row.chronological : row.order;
      if (
        (!after || compareKey(key, after) > 0) &&
        (!boundary || compareKey(key, [p, ...boundary]) > 0)
      ) yield { key, row };
      return;
    }
  }
  const until = filters.every((filter) => filter.until !== undefined)
    ? Math.max(...filters.map((filter) => filter.until!))
    : undefined;
  const since = filters.every((filter) => filter.since !== undefined)
    ? Math.min(...filters.map((filter) => filter.since!))
    : undefined;
  const bounded = !protocol;
  const lower = boundary ? [...prefix, ...boundary] : bounded && until !== undefined ? [...prefix, -until] : undefined;
  const start = lower && (!after || compareKey(after, lower) < 0) ? lower : after;
  for await (const entry of tx.scan("rumors", index, prefix, start)) {
    if (bounded && since !== undefined && entry.row.value.created_at < since) break;
    yield entry;
  }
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
      async ({ value, addedRevision }) => {
        if (addedRevision > (start?.revision ?? revision)) return;
        const matched = list.map((filter, index) =>
          counts[index] < (filter.limit ?? Infinity) && matchesRumor(filter, value)
        );
        if (!matched.includes(true) || !await hasScopedRumor(tx, scope, value.id)) return;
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
  if (
    filter && !scope.source && !scope.sources && scope.planeType === undefined && scope.channelId === undefined &&
    scope.epoch === undefined && scope.disposition === undefined && scope.hasHeldSource === undefined &&
    scope.beforeProtocol === undefined
  ) {
    const p = scope.partition;
    const restrictions = Object.entries(filter).filter(([key, value]) => key !== "limit" && value !== undefined);
    let selector: [string, Key] | undefined;
    if (!restrictions.length) selector = ["", [p]];
    else if (restrictions.length === 1) {
      const [key, values] = restrictions[0];
      if (Array.isArray(values) && values.length === 1) {
        if (key === "authors" && typeof values[0] === "string") selector = ["author", [p, values[0]]];
        else if (key === "kinds" && typeof values[0] === "number") selector = ["kind", [p, values[0]]];
        else if ((key.startsWith("#") || key.startsWith("&")) && key.length > 1 && typeof values[0] === "string") {
          selector = ["tags", [p, key.slice(1), values[0]]];
        }
      }
    }
    if (selector) {
      const [index, prefix] = selector;
      const fast = await ctx.backend.run(false, async (tx) => {
        if (!await checked(tx, scope)) return 0;
        return await tx.count?.("rumors", index, prefix);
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
    const author = group === "author";
    const prefix = author ? [scope.partition] : [scope.partition, group.slice(1)];
    const tracker = { winner: (start?.state as { winner?: string } | undefined)?.winner };
    const rows: LatestRumor[] = [];
    let steps = 0;
    let bytes = 0;
    let last = start?.key;
    const max = page.maxBytes ?? MAX_VALUE_BYTES;
    const baseline = start?.revision ?? revision;
    for await (const { key, row } of tx.scan("rumors", author ? "author" : "tags", prefix, start?.key)) {
      const size = valueBytes(row);
      if (bytes + size > max) {
        if (!steps) throw new EnvelopePageBudgetError();
        return { rows, revision, cursor: cursor(query, baseline, last!, tracker), changed: baseline !== revision };
      }
      bytes += size;
      last = key;
      const value = key[prefix.length] as string;
      if (
        row.addedRevision <= baseline && tracker.winner !== value && list.some((filter) =>
          matchesRumor(filter, row.value)
        ) &&
        await hasScopedRumor(tx, scope, row.id)
      ) {
        rows.push({ group: value, rumor: row.value });
        tracker.winner = value;
      }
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
    for await (
      const { key, row } of tx.scan(
        "envelopes",
        "held",
        scope.channelId === undefined ? [scope.partition] : [scope.partition, scope.channelId],
        last,
      )
    ) {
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
