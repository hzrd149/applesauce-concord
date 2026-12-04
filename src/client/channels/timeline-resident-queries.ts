import type { Filter } from "applesauce-core/helpers/filter";
import { rumorMs } from "../../helpers/stream.ts";
import { type EnvelopeChange, StaleEnvelopeCursorError } from "../storage/envelopes/database.ts";
import { binding, matchesRumor, valueBytes } from "../storage/envelopes/query.ts";
import type { ChannelTimelineSource } from "./envelope-timeline.ts";
import type { ChannelVisibilityQuery, ChannelVisibilityWindow, ChannelVisibleRow } from "./channel-visibility.ts";
import type { ChannelContinuity } from "./channel-invalidation.ts";

const MAX_QUERIES = 256;
const MAX_ROWS = 256;
const MAX_BYTES = 1024 * 1024;
const MAX_CHANGES = 192;
const rowBytes = new WeakMap<ChannelVisibleRow, number>();

function bytesFor(row: ChannelVisibleRow): number {
  let bytes = rowBytes.get(row);
  if (bytes === undefined) {
    bytes = valueBytes(row);
    rowBytes.set(row, bytes);
  }
  return bytes;
}

function bytesForRows(rows: readonly ChannelVisibleRow[]): number {
  return rows.reduce((bytes, row) => bytes + bytesFor(row) + 1, 2);
}

type Coordinate = NonNullable<ChannelVisibilityQuery["before"]>;
type ResidentQuery = {
  query: ChannelVisibilityQuery;
  rows: ChannelVisibleRow[];
  complete: boolean;
  through?: Coordinate;
  cursor?: string;
  cursorBefore?: Coordinate;
  pending: Set<string>;
  window: ChannelVisibilityWindow;
  bytes: number;
  revision?: number;
  capacity: number;
};

function coordinate(row: ChannelVisibleRow): Coordinate {
  return { ms: rumorMs(row.envelope.rumor), id: row.envelope.rumorId };
}

function older(a: Coordinate, b: Coordinate): boolean {
  return a.ms < b.ms || a.ms === b.ms && a.id > b.id;
}

function filters(query: ChannelVisibilityQuery): readonly Filter[] {
  return query.filters ? Array.isArray(query.filters) ? query.filters : [query.filters as Filter] : [{}];
}

/**
 * Subscription-owned bounded query prefixes. Native rumor indexes acquire the initial prefix and missing edges;
 * exact rumor lookups recover all qualifying wraps after a commit, rather than inferring absence from one wrap.
 */
export class TimelineResidentQueries {
  private readonly queries = new Map<string, ResidentQuery>();
  private version = 0;
  private continuityVersion = 0;

  constructor(private readonly channelId: string, private readonly source: ChannelTimelineSource) {}

  clear(): void {
    this.version++;
    this.queries.clear();
  }

  /** No content invalidation is scheduled. Overlapping hydration remains conservatively version-fenced. */
  continued(receipt: ChannelContinuity): boolean {
    this.continuityVersion++;
    for (const resident of this.queries.values()) {
      if (resident.revision !== undefined && receipt.revision <= resident.revision) continue;
      if (resident.revision !== receipt.previousRevision) {
        this.clear();
        return false;
      }
    }
    this.changed({ receipt: { ...receipt, rows: [], complete: true } });
    return true;
  }

  changed(value: unknown): void {
    const receipt = value && typeof value === "object" ? (value as EnvelopeChange).receipt : undefined;
    if (!receipt || receipt.complete === false) {
      this.clear();
      return;
    }
    this.version++;
    for (const resident of this.queries.values()) {
      if (resident.revision !== undefined && receipt.revision <= resident.revision) continue;
      if (resident.revision === undefined || resident.revision !== receipt.previousRevision) {
        this.clear();
        return;
      }
      resident.revision = receipt.revision;
      for (const row of receipt.rows) {
        if (
          row.plane.channelId === this.channelId &&
          (filters(resident.query).some((filter) => matchesRumor(filter, row.rumor)) ||
            resident.rows.some((held) => held.envelope.rumorId === row.rumorId))
        ) resident.pending.add(row.rumorId);
      }
      for (const row of receipt.removed ?? []) {
        if (resident.rows.some((held) => held.envelope.rumorId === row.rumorId)) {
          resident.pending.add(row.rumorId);
        }
      }
      if (resident.pending.size > MAX_CHANGES) {
        this.clear();
        return;
      }
      // Database cursors are revision-bound; a protocol coordinate survives a committed change.
      resident.cursor = undefined;
    }
  }

  async read(
    query: ChannelVisibilityQuery,
    current: () => boolean,
  ): Promise<ChannelVisibilityWindow | undefined> {
    const { cursor, ...base } = query;
    const key = binding(base);
    let offset = 0;
    if (cursor?.startsWith("resident:")) {
      offset = Number(cursor.slice(9).split(":")[0]);
      if (!Number.isSafeInteger(offset) || offset < 0) return;
    } else if (cursor) return this.source.read(query, current);
    const version = this.version;
    const continuityVersion = this.continuityVersion;
    const valid = () => current() && this.version === version;
    let resident = this.queries.get(key);
    if (resident) {
      this.queries.delete(key);
      this.queries.set(key, resident);
    }
    try {
      if (!resident) {
        // A lost prefix cannot interpret an offset from an earlier read.
        if (offset) throw new StaleEnvelopeCursorError();
        const window = await this.source.read(base, current);
        // With no resident revision yet, continuity cannot prove that an earlier content notification wasn't
        // missed. Retry instead of publishing a captured pre-revocation window. Ordinary additive arrivals
        // still use the observer's progress/withdrawal fence, so sustained ingest can publish usable snapshots.
        if (continuityVersion !== this.continuityVersion) {
          if (current()) throw new StaleEnvelopeCursorError();
          return;
        }
        if (!window || !valid() || window.storageRevision === undefined) return window;
        resident = {
          query: base,
          rows: [...window.rows],
          complete: window.complete,
          through: window.scannedThrough,
          cursor: window.cursor,
          cursorBefore: base.before,
          pending: new Set(),
          window: { ...window, rows: [] },
          bytes: bytesForRows(window.rows),
          revision: window.storageRevision,
          capacity: base.limit,
        };
        // Sparse/incomplete evidence without a safe continuation is not cache coverage.
        if (!window.complete && !window.cursor) return window;
        if (this.queries.size >= MAX_QUERIES) {
          // Reuse old effect slots, but never evict a prefix that may still own an outstanding page cursor.
          const reusable = [...this.queries].find(([, entry]) =>
            entry.complete && entry.rows.length <= entry.query.limit
          );
          if (!reusable) return window;
          this.queries.delete(reusable[0]);
        }
        this.queries.set(key, resident);
      } else if (resident.pending.size) {
        for (const id of resident.pending) {
          const selected = filters(base).map((filter) => ({
            ...filter,
            ids: filter.ids && !filter.ids.includes(id) ? [] : [id],
          }));
          const result = await this.source.read({ ...base, filters: selected, limit: 2 }, current);
          if (!valid()) {
            if (current()) throw new StaleEnvelopeCursorError();
            return;
          }
          if (!result?.complete) {
            this.queries.delete(key);
            throw new StaleEnvelopeCursorError();
          }
          if (result.storageRevision !== resident.revision) throw new StaleEnvelopeCursorError();
          resident.rows = resident.rows.filter((row) => row.envelope.rumorId !== id);
          for (const row of result.rows) {
            const at = coordinate(row);
            if (
              (!base.before || older(at, base.before)) &&
              (resident.complete || resident.through && !older(at, resident.through))
            ) resident.rows.push(row);
          }
        }
        resident.pending.clear();
        resident.rows.sort((a, b) => {
          const left = coordinate(a), right = coordinate(b);
          return right.ms - left.ms || left.id.localeCompare(right.id);
        });
        if (resident.rows.length > resident.capacity) {
          resident.rows.length = resident.capacity;
          resident.through = coordinate(resident.rows.at(-1)!);
          resident.complete = false;
        }
        resident.bytes = bytesForRows(resident.rows);
      }
      resident.capacity = Math.max(resident.capacity, offset + base.limit);
      // Refill only the missing edge. Never seek from the last *visible* row: a sparse scan may have checked farther.
      if (resident.rows.length < offset + base.limit && !resident.complete && (resident.through || resident.cursor)) {
        const before = resident.cursor ? resident.cursorBefore : resident.through;
        const result = await this.source.read({
          ...base,
          limit: offset + base.limit - resident.rows.length,
          before,
          cursor: resident.cursor,
        }, current);
        if (!valid()) {
          if (current()) throw new StaleEnvelopeCursorError();
          return;
        }
        if (!result) return;
        if (!result.complete && !result.cursor) {
          this.queries.delete(key);
          return result;
        }
        const ids = new Set(resident.rows.map((row) => row.envelope.rumorId));
        resident.rows.push(...result.rows.filter((row) => !ids.has(row.envelope.rumorId)));
        resident.complete = result.complete;
        resident.through = result.scannedThrough ?? resident.through;
        resident.cursor = result.cursor;
        resident.cursorBefore = before;
        resident.window = { ...result, rows: [] };
        resident.revision = result.storageRevision;
        resident.bytes = bytesForRows(resident.rows);
      }
      const rows: ChannelVisibleRow[] = [];
      let bytes = 0;
      for (const row of resident.rows.slice(offset, offset + base.limit)) {
        bytes += bytesFor(row);
        if (bytes > (base.maxBytes ?? MAX_BYTES)) break;
        rows.push(row);
      }
      const end = offset + rows.length;
      const complete = resident.complete && end >= resident.rows.length;
      const result: ChannelVisibilityWindow = {
        ...resident.window,
        storageRevision: resident.revision,
        rows,
        complete,
        cursor: complete || !rows.length && offset < resident.rows.length
          ? undefined
          : `resident:${end}:${resident.through?.ms}:${resident.through?.id}`,
        scannedThrough: end < resident.rows.length && rows.length ? coordinate(rows.at(-1)!) : resident.through,
      };
      if (
        resident.rows.length > MAX_ROWS ||
        [...this.queries.values()].reduce((bytes, entry) => bytes + entry.bytes, 0) > MAX_BYTES
      ) {
        this.queries.delete(key);
        // Fall back to indexed acquisition at the same edge, not after the rows we have yet to return.
        return this.source.read({
          ...base,
          ...(offset ? { before: coordinate(resident.rows[offset - 1]) } : {}),
        }, current);
      }
      return result;
    } catch (error) {
      this.queries.delete(key);
      throw error;
    }
  }
}
