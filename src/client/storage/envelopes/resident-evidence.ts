import type { Envelope, StoredEnvelope } from "./database.ts";
import { valueBytes } from "./query.ts";

/** Bounded exact-wrap provenance behind a deduplicated evidence view. */
export class ResidentEvidence {
  private readonly entries = new Map<string, { row: Envelope; bytes: number }>();
  private bytes = 0;

  constructor(private readonly maxRows: number, private readonly maxBytes: number) {}

  /** Apply final replacements/removals atomically; false leaves the previous bounded set intact. */
  apply(rows: Iterable<StoredEnvelope>, removed: Iterable<string> = []): boolean {
    const updates = new Map<string, { row: Envelope; bytes: number } | undefined>();
    for (const id of removed) updates.set(id, undefined);
    for (const row of rows) {
      const { projection: _projection, sourceRevision: _sourceRevision, ...projected } = row;
      updates.set(row.wrapId, { row: projected, bytes: valueBytes(row) });
    }
    let count = this.entries.size;
    let bytes = this.bytes;
    for (const [id, entry] of updates) {
      const previous = this.entries.get(id);
      count += Number(!!entry) - Number(!!previous);
      bytes += (entry?.bytes ?? 0) - (previous?.bytes ?? 0);
    }
    if (count > this.maxRows || bytes + Math.max(0, count - 1) + 2 > this.maxBytes) return false;
    for (const [id, entry] of updates) {
      if (entry) this.entries.set(id, entry);
      else this.entries.delete(id);
    }
    this.bytes = bytes;
    return true;
  }

  /** Stable projected identities preserve read-key and byte caches for untouched wraps. */
  *rows(): IterableIterator<Envelope> {
    for (const { row } of this.entries.values()) yield row;
  }
}
