import type { Debugger } from "applesauce-core";
import type { NostrEvent } from "applesauce-core/helpers/event";
import { normalizeURL } from "applesauce-core/helpers";
import type { PublishResponse } from "applesauce-relay";
import { EMPTY, exhaustMap, merge, type Observable, of, Subject, type Subscription, switchMap, tap, timer } from "rxjs";
import type {
  Envelope,
  EnvelopeQuery,
  EnvelopeScope,
  Page,
  PageResult,
  PartitionState,
  StoredEnvelope,
} from "../storage/envelopes/database.ts";
import { parsePartition } from "../storage/envelopes/partitions.ts";

/** How far back the startup and reconnect sweeps look for the member's own wraps. */
export const REBROADCAST_WINDOW_MS: number = 7 * 24 * 60 * 60 * 1000;
const FIRST_RETRY_MS = 30_000;
const MAX_RETRY_MS = 60 * 60 * 1000;
const PAGE = 128;
/** Wraps re-sent per pass; the rest wait for the next pass. */
const BATCH = 16;
/** Uncovered wraps tracked at once; a sweep finds any beyond this again later. */
const MAX_TRACKED = 1_024;

/** The envelope store calls the re-sender uses. */
export interface RebroadcastStore {
  partitions(page: Page): Promise<PageResult<PartitionState>>;
  envelopes(query: EnvelopeQuery, scope: EnvelopeScope, page: Page): Promise<PageResult<StoredEnvelope>>;
  add(envelope: Envelope): Promise<unknown>;
}

/** Inputs to {@link Rebroadcaster}. */
export interface RebroadcastOptions {
  /** The member whose own wraps are re-sent. */
  author: string;
  store: RebroadcastStore;
  /** The relays every own wrap should reach. */
  relays: () => readonly string[];
  /** Send a signed wrap unchanged to these relays. */
  send: (relays: string[], wrap: NostrEvent) => Promise<readonly PublishResponse[]>;
  /** Emits when the relays may have become reachable again; each emission sweeps the store. */
  reconnect$: Observable<unknown>;
  log: Debugger;
  now?: () => number;
}

interface Tracked {
  envelope: Envelope;
  attempts: number;
  due: number;
}

/**
 * Keeps re-sending the member's own wraps, unchanged, until every community relay has them.
 *
 * Coverage is the envelope's stored `relays`: a relay that served the wrap or accepted our publish has it. Only the
 * retry schedule lives in memory, so a restart sweeps the store and tries again.
 */
export class Rebroadcaster {
  readonly #options: RebroadcastOptions;
  readonly #tracked = new Map<string, Tracked>();
  readonly #wake = new Subject<void>();
  readonly #partitions = new Map<string, number>();
  #sweep = true;

  constructor(options: RebroadcastOptions) {
    this.#options = options;
  }

  /** Start sweeping now, on every reconnect, and whenever a tracked retry is due. */
  start(): Subscription {
    const sweeps = merge(of(undefined), this.#options.reconnect$).pipe(tap(() => this.#sweep = true));
    return merge(sweeps, this.#wake).pipe(
      exhaustMap(() => this.#pass()),
      // A reconnect that arrived mid-pass asked for another sweep.
      switchMap((delay) => this.#sweep ? timer(0) : delay === undefined ? EMPTY : timer(delay)),
    ).subscribe(() => this.#wake.next());
  }

  /**
   * Record which relays accepted a publish (possibly none). One of the member's own wraps is then tracked until every
   * relay has it; anyone else's (a relay migration re-sends them) only gains the coverage.
   */
  async record(wrap: NostrEvent, accepted: readonly string[]): Promise<void> {
    const envelope = this.#tracked.get(wrap.id)?.envelope ?? await this.#find(wrap.id);
    if (!envelope) return; // Not retained locally (ephemeral, or a wrap for another community generation).
    const relays = accepted.map((url) => ({ url, type: "published" as const }));
    const merged = { ...envelope, relays: [...envelope.relays, ...relays] };
    if (relays.length) {
      await this.#options.store.add({ ...envelope, relays }).catch((error) =>
        this.#options.log("rebroadcast: recording acks for %s failed: %O", wrap.id.slice(0, 8), error)
      );
    }
    const previous = this.#tracked.get(wrap.id);
    if (envelope.author !== this.#options.author || this.#missing(merged).length === 0) {
      this.#tracked.delete(wrap.id);
    } else {
      // A first failed publish waits one retry interval; a re-send's own report keeps the backoff it already has.
      if (previous) previous.envelope = merged;
      else this.#track(merged, 1);
      this.#wake.next();
    }
  }

  #missing(envelope: Envelope): string[] {
    const have = new Set(envelope.relays.map(({ url }) => normalize(url)));
    return [...new Set(this.#options.relays().map(normalize))].filter((url) => !have.has(url));
  }

  #track(envelope: Envelope, attempts: number): void {
    if (!this.#tracked.has(envelope.wrapId) && this.#tracked.size >= MAX_TRACKED) return;
    const delay = attempts === 0 ? 0 : Math.min(MAX_RETRY_MS, FIRST_RETRY_MS * 2 ** (attempts - 1));
    this.#tracked.set(envelope.wrapId, { envelope, attempts, due: this.#now() + delay });
  }

  #now(): number {
    return this.#options.now?.() ?? Date.now();
  }

  /** One pass: sweep when asked, send what is due, and return the delay until the next due retry. */
  async #pass(): Promise<number | undefined> {
    try {
      if (this.#sweep) {
        this.#sweep = false;
        // Relays may be reachable again: bring every backed-off retry forward.
        const soon = this.#now() + FIRST_RETRY_MS;
        for (const entry of this.#tracked.values()) entry.due = Math.min(entry.due, soon);
        await this.#scan();
      }
      const now = this.#now();
      const due = [...this.#tracked.values()]
        .filter(({ due, envelope }) => due <= now && !expired(envelope, now))
        .sort((a, b) => a.envelope.ms - b.envelope.ms) // Oldest first: a chain's predecessor before its successor.
        .slice(0, BATCH);
      for (const entry of due) {
        // Read the row again: sync may have seen it come back from more relays, or retention removed it.
        const fresh = await this.#read(entry.envelope.partition, entry.envelope.wrapId);
        if (fresh) entry.envelope = fresh;
        const missing = fresh ? this.#missing(fresh) : [];
        if (!missing.length) {
          this.#tracked.delete(entry.envelope.wrapId);
          continue;
        }
        // Back off before sending, so a relay that never answers can't pin the retry at its first delay.
        this.#track(entry.envelope, entry.attempts + 1);
        this.#options.log("rebroadcast %s to %d relay(s)", entry.envelope.wrapId.slice(0, 8), missing.length);
        const responses = await this.#options.send(missing, entry.envelope.wrap).catch((error) => {
          this.#options.log("rebroadcast %s failed: %O", entry.envelope.wrapId.slice(0, 8), error);
          return [];
        });
        await this.record(entry.envelope.wrap, responses.filter(({ ok }) => ok).map(({ from }) => from));
      }
      for (const [id, entry] of this.#tracked) if (expired(entry.envelope, this.#now())) this.#tracked.delete(id);
      const next = Math.min(...[...this.#tracked.values()].map(({ due }) => due));
      return Number.isFinite(next) ? Math.max(0, next - this.#now()) : undefined;
    } catch (error) {
      this.#options.log("rebroadcast pass failed: %O", error);
      return FIRST_RETRY_MS;
    }
  }

  /** Find own wraps from the last {@link REBROADCAST_WINDOW_MS} that some relay lacks. */
  async #scan(): Promise<void> {
    const cutoff = Math.floor((this.#now() - REBROADCAST_WINDOW_MS) / 1000);
    for (const partition of await this.#open()) {
      let cursor: string | undefined;
      do {
        // Newest first by wrap time: stop at the window instead of reading the whole partition.
        const page = await this.#options.store.envelopes({}, { partition }, { limit: PAGE, cursor });
        for (const envelope of page.rows) {
          if (envelope.author !== this.#options.author || this.#tracked.has(envelope.wrapId)) continue;
          if (expired(envelope, this.#now()) || !this.#missing(envelope).length) continue;
          // Give current sync a retry interval to see the wrap come back from relays before sending it again.
          this.#track(stored(envelope), 1);
        }
        const last = page.rows.at(-1);
        cursor = last && last.wrapCreatedAt < cutoff ? undefined : page.cursor;
      } while (cursor);
    }
  }

  async #open(): Promise<string[]> {
    const names: string[] = [];
    let cursor: string | undefined;
    do {
      const page = await this.#options.store.partitions({ limit: PAGE, cursor });
      for (const { partition, state } of page.rows) if (state === "open" && resent(partition)) names.push(partition);
      cursor = page.cursor;
    } while (cursor);
    return names;
  }

  async #read(partition: string, wrapId: string): Promise<Envelope | undefined> {
    const page = await this.#options.store.envelopes({ wrapIds: [wrapId] }, { partition }, { limit: 1 });
    return page.rows[0] && stored(page.rows[0]);
  }

  /** Look a wrap up by id, trying the partitions that held our recent wraps first. */
  async #find(wrapId: string): Promise<Envelope | undefined> {
    const known = [...this.#partitions.keys()];
    const names = [...known, ...(await this.#open()).filter((name) => !this.#partitions.has(name))];
    for (const partition of names) {
      const found = await this.#read(partition, wrapId);
      if (!found) continue;
      this.#partitions.delete(partition);
      this.#partitions.set(partition, 0);
      if (this.#partitions.size > 32) this.#partitions.delete(this.#partitions.keys().next().value!);
      return found;
    }
    return undefined;
  }
}

/**
 * Partitions holding the member's ordinary writes: Control, the Guestbook and channels. Refounding, rekey and access
 * wraps have their own durability and proofs, which a coverage write must not disturb.
 */
function resent(partition: string): boolean {
  return partition === "control" || parsePartition(partition) !== undefined;
}

function normalize(url: string): string {
  try {
    return normalizeURL(url);
  } catch {
    return url;
  }
}

function expired(envelope: Envelope, now: number): boolean {
  return envelope.expiresAt !== undefined && envelope.expiresAt <= now / 1000;
}

/** The evidence fields of a stored row, without its mutable projection. */
function stored(row: StoredEnvelope): Envelope {
  const { projection: _projection, sourceRevision: _revision, ...envelope } = row;
  return envelope;
}
