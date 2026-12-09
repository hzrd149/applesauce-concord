import type { Filter } from "applesauce-core/helpers/filter";
import { requestResult } from "../../helpers/indexeddb.ts";
import type { Key, RumorRange, RumorRow, Transaction } from "../backend.ts";
import { inScope, rumorIndex } from "../indexed.ts";
import { coversFilter, matchesRumor } from "../query.ts";

/** Traverse distinct rumor keys in result order. Never collect all candidate IDs or load a page of bodies. */
export async function countFiltered(
  store: IDBObjectStore,
  tx: Transaction,
  range: RumorRange,
  filters: readonly Filter[],
): Promise<number> {
  const [name, prefix] = rumorIndex(range);
  const index = store.index(name);
  if (range.since !== undefined && range.until !== undefined && range.since > range.until) return 0;
  const protocol = range.order === "protocol";
  const lower: Key = [...prefix];
  const upper: IDBValidKey[] = [...prefix];
  if (protocol && range.beforeProtocol) lower.push(...range.beforeProtocol);
  if (!protocol && range.until !== undefined) lower.push(-range.until);
  if (!protocol && range.since !== undefined) upper.push(-range.since);
  upper.push([]);
  const bounds = IDBKeyRange.bound(lower, upper, protocol && !!range.beforeProtocol, true);
  const indexed = {
    since: protocol ? undefined : range.since,
    until: protocol ? undefined : range.until,
    author: name === "author" ? range.author : undefined,
    kind: name === "kind" ? range.kind : undefined,
    tag: range.tag,
  };
  const branches = filters.filter((f) => !f.search && f.limit !== 0).map((filter) => ({
    filter,
    covered: coversFilter(indexed, filter),
    remaining: filter.limit ?? Infinity,
  }));
  if (branches.length === 1 && branches[0].covered && !range.scope) {
    return Math.min(await requestResult(index.count(bounds)), branches[0].remaining);
  }
  let total = 0;
  const request = index.openKeyCursor(bounds);
  let cursor = await requestResult(request);
  while (cursor) {
    const key = cursor.primaryKey as Key;
    const { match } = await inScope(tx, range.partition, key[1] as string, range.scope);
    if (match) {
      let row: RumorRow | undefined;
      let included = false;
      for (const branch of branches) {
        if (!branch.remaining) continue;
        if (!branch.covered) {
          row ??= await requestResult<RumorRow>(store.get(key));
          if (!matchesRumor(branch.filter, row.value)) continue;
        }
        branch.remaining--;
        included = true;
      }
      if (included) total++;
      if (branches.every((b) => !b.remaining)) break;
    }
    const next = requestResult(request);
    cursor.continue();
    cursor = await next;
  }
  return total;
}
