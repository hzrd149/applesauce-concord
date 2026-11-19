import type { IAsyncEventDatabase } from "applesauce-core";
import { isAddressableKind, isReplaceable, type Rumor } from "applesauce-core/helpers/event";
import { type Filter, matchFilter } from "applesauce-core/helpers/filter";
import type { NostrIDBDatabase } from "nostr-idb/database";

/** Newest first, breaking equal-second ties deterministically across reloads. */
function newest(a: Rumor, b: Rumor): number {
  return b.created_at - a.created_at || a.id.localeCompare(b.id);
}

/** Persist and return wire fields only, without library-specific cached symbols. */
function wireRumor(rumor: Rumor): Rumor {
  return {
    id: rumor.id,
    pubkey: rumor.pubkey,
    kind: rumor.kind,
    created_at: rumor.created_at,
    content: rumor.content,
    tags: rumor.tags,
  };
}

/** Match long tag names that neither upstream library indexes, such as `channel`. */
function matchesUnindexed(filter: Filter, keys: string[], rumor: Rumor): boolean {
  return keys.every((key) => {
    const values = Reflect.get(filter, key) as string[] | undefined;
    if (!values?.length) return true;
    const present = (value: string) => rumor.tags.some((tag) => tag[0] === key.slice(1) && tag[1] === value);
    if (key[0] === "&") return values.every(present);
    const required = Reflect.get(filter, `&${key.slice(1)}`) as string[] | undefined;
    const alternatives = values.filter((value) => !required?.includes(value));
    return !alternatives.length || alternatives.some(present);
  });
}

/** Delete one IndexedDB database by name, waiting while other connections are asked to close. */
export function deleteIndexedDB(name: string): Promise<void> {
  return new Promise((resolve, reject) => {
    const request = indexedDB.deleteDatabase(name);
    request.onsuccess = () => resolve();
    request.onerror = () => reject(request.error);
  });
}

/** One lazy, history-preserving rumor partition; owned by the account's database factory. */
export class IndexedDBRumorDatabase implements IAsyncEventDatabase<Rumor> {
  private opening?: Promise<NostrIDBDatabase>;
  private connection?: NostrIDBDatabase;
  private closing?: Promise<void>;
  private readonly pending = new Set<Promise<unknown>>();

  /** Construct an adapter without opening its named database. `ready` delays the first open, so a partition
   *  requested while its old copy is being deleted opens the fresh, empty database afterward. */
  constructor(private readonly name: string, private readonly ready: Promise<unknown> = Promise.resolve()) {}

  /** Persist a rumor by id, retaining older replaceable versions and deletion requests. */
  add(rumor: Rumor): Promise<Rumor> {
    return this.run(async () => {
      const db = await this.open();
      const { getEventTags } = await import("nostr-idb/database");
      const tx = db.transaction("events", "readwrite");
      // Observe aborts even if an individual request rejects before we await transaction completion.
      void tx.done.catch(() => {});
      const existing = await tx.store.get(rumor.id);
      if (!existing) {
        const event = wireRumor(rumor);
        await tx.store.put({ event, tags: getEventTags(event) }, event.id);
      }
      await tx.done;
      return existing ? existing.event as Rumor : rumor;
    });
  }

  /** Remove exactly one version by rumor id, resolving after commit. */
  remove(event: string | Rumor): Promise<boolean> {
    return this.run(async () => {
      const db = await this.open();
      const id = typeof event === "string" ? event : event.id;
      const tx = db.transaction("events", "readwrite");
      void tx.done.catch(() => {});
      const exists = (await tx.store.count(id)) > 0;
      await tx.store.delete(id);
      await tx.done;
      return exists;
    });
  }

  /** Remove the union of matching rumors, respecting each filter's limit. */
  removeByFilters(filters: Filter | Filter[]): Promise<number> {
    return this.run(async () => {
      const events = await this.query(filters);
      const db = await this.open();
      const tx = db.transaction("events", "readwrite");
      void tx.done.catch(() => {});
      let removed = 0;
      for (const event of events) {
        if (await tx.store.count(event.id)) {
          await tx.store.delete(event.id);
          removed++;
        }
      }
      await tx.done;
      return removed;
    });
  }

  /** Check for an exact rumor id. */
  hasEvent(id: string): Promise<boolean> {
    return this.run(async () => (await (await this.open()).count("events", id)) > 0);
  }

  /** Read one retained version by rumor id. */
  getEvent(id: string): Promise<Rumor | undefined> {
    return this.run(async () => (await (await this.open()).get("events", id))?.event as Rumor | undefined);
  }

  /** Check whether any version of a replaceable coordinate is retained. */
  hasReplaceable(kind: number, pubkey: string, identifier?: string): Promise<boolean> {
    return this.run(async () => !!await this.history(kind, pubkey, identifier));
  }

  /** Read the newest retained version of a replaceable coordinate. */
  getReplaceable(kind: number, pubkey: string, identifier?: string): Promise<Rumor | undefined> {
    return this.run(async () => (await this.history(kind, pubkey, identifier))?.[0]);
  }

  /** Read every retained version of a replaceable coordinate, newest first. */
  getReplaceableHistory(kind: number, pubkey: string, identifier?: string): Promise<Rumor[] | undefined> {
    return this.run(() => this.history(kind, pubkey, identifier));
  }

  /** Read the deduplicated union of matching rumors. */
  getByFilters(filters: Filter | Filter[]): Promise<Rumor[]> {
    return this.run(() => this.query(filters));
  }

  /** Read matching rumors newest first. */
  getTimeline(filters: Filter | Filter[]): Promise<Rumor[]> {
    return this.run(() => this.query(filters));
  }

  /** Drain pending operations and release the connection without deleting data. */
  close(): Promise<void> {
    this.closing ??= Promise.allSettled([...this.pending]).then(() => {
      this.connection?.close();
      this.connection = undefined;
      this.opening = undefined;
    });
    return this.closing;
  }

  /** Calls {@link close} so `await using` declarations release the connection at scope exit. */
  [Symbol.asyncDispose](): Promise<void> {
    return this.close();
  }

  private run<T>(operation: () => Promise<T>): Promise<T> {
    if (this.closing) return Promise.reject(new Error("IndexedDB rumor database is closed"));
    const result = Promise.resolve().then(operation);
    this.pending.add(result);
    void result.then(() => this.pending.delete(result), () => this.pending.delete(result));
    return result;
  }

  private open(): Promise<NostrIDBDatabase> {
    if (!this.opening) {
      this.opening = this.ready.then(() => import("nostr-idb/database")).then(({ openDB }) =>
        openDB(this.name, {
          blocking: () => {
            this.connection?.close();
            this.connection = undefined;
            this.opening = undefined;
          },
          terminated: () => {
            this.connection = undefined;
            this.opening = undefined;
          },
        })
      ).then((db) => {
        this.connection = db;
        return db;
      }, (error: unknown) => {
        this.opening = undefined;
        throw error;
      });
    }
    return this.opening;
  }

  private async history(kind: number, pubkey: string, identifier?: string): Promise<Rumor[] | undefined> {
    if (!isReplaceable(kind)) return undefined;
    const d = identifier ?? "";
    // `d` is indexed, so narrow addressable coordinates in the database; an empty identifier also matches rows with no
    // `d` tag, which the tags index cannot express.
    const filter: Filter = isAddressableKind(kind) && d
      ? { kinds: [kind], authors: [pubkey], "#d": [d] }
      : { kinds: [kind], authors: [pubkey] };
    const events = (await this.query(filter)).filter((event) =>
      (event.tags.find((tag) => tag[0] === "d")?.[1] ?? "") === d
    );
    return events.length ? events : undefined;
  }

  private async query(filters: Filter | Filter[]): Promise<Rumor[]> {
    const db = await this.open();
    const { getIdsForFilter } = await import("nostr-idb/database");
    const selected = new Map<string, Rumor>();
    for (const filter of Array.isArray(filters) ? filters : [filters]) {
      if (
        filter.search || filter.limit === 0 ||
        (filter.since !== undefined && filter.until !== undefined && filter.since > filter.until)
      ) continue;
      // nostr-idb's ids query assumes replaceable UID keys; retained-history rows are keyed by rumor id.
      // It cannot match long tag names, so select keys by indexed fields and apply every predicate to loaded rows.
      const indexed: Filter = { ...filter, limit: undefined };
      const unindexed = Object.keys(filter).filter((key) => (key[0] === "#" || key[0] === "&") && key.length > 2);
      for (const key of unindexed) Reflect.deleteProperty(indexed, key);
      const matches = (rumor: Rumor) =>
        matchFilter(indexed, rumor) &&
        (filter.until === undefined || rumor.created_at <= filter.until) &&
        matchesUnindexed(filter, unindexed, rumor);
      const limit = filter.limit;
      let rows: Rumor[];
      if (filter.ids) {
        rows = (await Promise.all(filter.ids.map((id) => db.get("events", id)))).flatMap((row) =>
          row ? [row.event as Rumor] : []
        );
      } else {
        // Candidate selection reads index keys only; rows are loaded below. nostr-idb rejects filters whose only
        // selectors are empty or unindexed, so give those the whole time index as their candidate set.
        const selector: Filter = { ...indexed };
        const selective = indexed.authors || indexed.kinds || indexed.since !== undefined ||
          indexed.until !== undefined || Object.keys(indexed).some((key) =>
            (key[0] === "#" || key[0] === "&") && (Reflect.get(indexed, key) as string[] | undefined)?.length
          );
        if (!selective) {
          for (const key of Object.keys(selector)) {
            Reflect.deleteProperty(selector, key);
          }
        }
        const keys = await getIdsForFilter(db, selector) as Set<string>;
        rows = limit === undefined || keys.size <= limit * 2
          ? await this.load(db, keys)
          : await this.newest(db, keys, filter, limit, matches);
      }
      const matched = rows.filter(matches).sort(newest);
      for (const rumor of limit === undefined ? matched : matched.slice(0, limit)) {
        selected.set(rumor.id, wireRumor(rumor));
      }
    }
    return [...selected.values()].sort(newest);
  }

  /** Load candidate rows by primary key. */
  private async load(db: NostrIDBDatabase, keys: Iterable<string>): Promise<Rumor[]> {
    const tx = db.transaction("events", "readonly");
    const rows = await Promise.all([...keys].map((key) => tx.store.get(key)));
    await tx.done;
    return rows.flatMap((row) => row ? [row.event as Rumor] : []);
  }

  /** Walk the time index newest first, loading only candidates until `limit` rows match, plus any equal-second ties. */
  private async newest(
    db: NostrIDBDatabase,
    keys: Set<string>,
    filter: Filter,
    limit: number,
    matches: (rumor: Rumor) => boolean,
  ): Promise<Rumor[]> {
    const range = filter.since !== undefined && filter.until !== undefined
      ? IDBKeyRange.bound(filter.since, filter.until)
      : filter.since !== undefined
      ? IDBKeyRange.lowerBound(filter.since)
      : filter.until !== undefined
      ? IDBKeyRange.upperBound(filter.until)
      : null;
    const tx = db.transaction("events", "readonly");
    const rows: Rumor[] = [];
    let cutoff: number | undefined;
    let cursor = await tx.store.index("created_at").openKeyCursor(range, "prev");
    while (cursor) {
      if (cutoff !== undefined && (cursor.key as number) < cutoff) break;
      const key = cursor.primaryKey as string;
      if (keys.has(key)) {
        const rumor = (await tx.store.get(key))?.event as Rumor | undefined;
        if (rumor && matches(rumor)) {
          rows.push(rumor);
          if (cutoff === undefined && rows.length >= limit) cutoff = cursor.key as number;
        }
      }
      cursor = await cursor.continue();
    }
    await tx.done;
    return rows;
  }
}
