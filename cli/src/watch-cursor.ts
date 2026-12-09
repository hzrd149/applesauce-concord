import { ensurePrivateDir, type Paths } from "./paths.ts";
import { CliError } from "./rpc/errors.ts";

/** Where a `watch` stream resumes: events created at or after `since`, minus the `skip` ids already delivered. */
export interface WatchCursor {
  since: number;
  skip: string[];
}

/** A cursor as saved: delivered ids keep their creation times so they are dropped only once the window passes them. */
export interface SavedCursor {
  since: number;
  delivered: [id: string, createdAt: number][];
  /**
   * The pubkey whose events this cursor holds, when known. A watch run by a daemon that signs as someone else
   * starts over instead of resuming it.
   */
  signer?: string;
}

/**
 * How far behind the newest delivered event a cursor resumes, in seconds. Messages reach a daemon out of order (history
 * sync, relays that answer late), so resuming exactly at the newest one would drop a slightly older straggler.
 */
export const RESUME_WINDOW = 600;

/** Tracks delivered events so a reconnect or a rerun resumes without gaps or repeats. */
export class CursorTracker {
  readonly #floor: number;
  readonly #delivered = new Map<string, number>();
  #newest: number;

  constructor(start: { since: number; delivered?: [string, number][] }) {
    this.#floor = start.since;
    this.#newest = start.since;
    for (const [id, at] of start.delivered ?? []) {
      this.#delivered.set(id, at);
      this.#newest = Math.max(this.#newest, at);
    }
  }

  /** Record a delivered event; false when it was delivered before. */
  record(id: string, createdAt: number): boolean {
    if (this.#delivered.has(id)) return false;
    this.#delivered.set(id, createdAt);
    this.#newest = Math.max(this.#newest, createdAt);
    const since = this.#since();
    for (const [seen, at] of this.#delivered) if (at < since) this.#delivered.delete(seen);
    return true;
  }

  /** The resume point, as `watch` params. */
  get cursor(): WatchCursor {
    const { since, delivered } = this.saved;
    return { since, skip: delivered.map(([id]) => id) };
  }

  /** The resume point, as saved to a named cursor. */
  get saved(): SavedCursor {
    const since = this.#since();
    return { since, delivered: [...this.#delivered].filter(([, at]) => at >= since) };
  }

  #since(): number {
    return Math.max(this.#floor, this.#newest - RESUME_WINDOW);
  }
}

/** Parse `--since`: `90s`, `30m`, `2h`, `7d`, `1w` ago, a unix time in seconds, or an ISO date. */
export function parseSince(input: string, now: number = Date.now()): number {
  const trimmed = input.trim();
  const ago = /^(\d+)\s*([smhdw])$/.exec(trimmed);
  if (ago) {
    const unit = { s: 1, m: 60, h: 3600, d: 86400, w: 604800 }[ago[2] as "s" | "m" | "h" | "d" | "w"];
    return Math.floor(now / 1000) - Number(ago[1]) * unit;
  }
  if (/^\d{9,11}$/.test(trimmed)) return Number(trimmed);
  const date = Date.parse(trimmed);
  if (Number.isNaN(date)) {
    throw new CliError("BAD_REQUEST", `Unrecognized time "${input}"`, "Use 30m, 2h, 1d, a unix time or an ISO date.");
  }
  return Math.floor(date / 1000);
}

/** Parse a duration such as `30s`, `5m` or `1h` into milliseconds. */
export function parseDuration(input: string): number {
  const match = /^(\d+)\s*(ms|s|m|h)?$/.exec(input.trim());
  if (!match) throw new CliError("BAD_REQUEST", `Unrecognized duration "${input}"`, "Use 30s, 5m or 1h.");
  return Number(match[1]) * { ms: 1, s: 1_000, m: 60_000, h: 3_600_000 }[(match[2] ?? "s") as "ms" | "s" | "m" | "h"];
}

function cursorFile(paths: Paths, name: string): string {
  if (!/^[\w.-]{1,64}$/.test(name) || name.startsWith(".")) {
    throw new CliError("BAD_REQUEST", `Invalid cursor name "${name}"`, "Use letters, digits, '.', '_' or '-'.");
  }
  return `${paths.dataDir}/cursors/${name}.json`;
}

/** Read a named cursor; undefined when it was never saved. */
export async function loadCursor(paths: Paths, name: string): Promise<SavedCursor | undefined> {
  let text: string;
  try {
    text = await Deno.readTextFile(cursorFile(paths, name));
  } catch (error) {
    if (error instanceof Deno.errors.NotFound) return undefined;
    throw error;
  }
  const value = JSON.parse(text) as Partial<SavedCursor>;
  if (typeof value.since !== "number" || !Array.isArray(value.delivered)) return undefined;
  const loaded: SavedCursor = {
    since: value.since,
    delivered: value.delivered.filter((d): d is [string, number] =>
      Array.isArray(d) && typeof d[0] === "string" && typeof d[1] === "number"
    ),
  };
  if (typeof value.signer === "string") loaded.signer = value.signer;
  return loaded;
}

/** Save a named cursor atomically (write, then rename over the old one). */
export async function saveCursor(paths: Paths, name: string, cursor: SavedCursor): Promise<void> {
  const file = cursorFile(paths, name);
  await ensurePrivateDir(`${paths.dataDir}/cursors`);
  const temp = `${file}.${Deno.pid}.tmp`;
  await Deno.writeTextFile(temp, JSON.stringify(cursor), { mode: 0o600 });
  await Deno.rename(temp, file);
}

/** A saved cursor's name and where it resumes. */
export interface CursorSummary {
  name: string;
  /** Where a watch resumes (unix seconds): the saved floor, or the newest delivered event minus the resume window. */
  resumesAt: number;
  /** The newest delivered event's creation time, when any was delivered. */
  newest?: number;
  /** Delivered ids still inside the resume window. */
  delivered: number;
}

/** Summarise a saved cursor as `watch` would resume it. */
export function summarizeCursor(name: string, cursor: SavedCursor): CursorSummary {
  const tracker = new CursorTracker(cursor);
  const newest = cursor.delivered.reduce<number | undefined>((max, [, at]) => Math.max(max ?? at, at), undefined);
  return { name, resumesAt: tracker.cursor.since, newest, delivered: tracker.cursor.skip.length };
}

/** Every named cursor saved in the data directory, by name. */
export async function listCursors(paths: Paths): Promise<CursorSummary[]> {
  const found: CursorSummary[] = [];
  try {
    for await (const entry of Deno.readDir(`${paths.dataDir}/cursors`)) {
      if (!entry.isFile || !entry.name.endsWith(".json")) continue;
      const name = entry.name.slice(0, -".json".length);
      const cursor = await loadCursor(paths, name).catch(() => undefined);
      if (cursor) found.push(summarizeCursor(name, cursor));
    }
  } catch (error) {
    if (!(error instanceof Deno.errors.NotFound)) throw error;
  }
  return found.sort((a, b) => a.name < b.name ? -1 : a.name > b.name ? 1 : 0);
}

/** Delete a named cursor; false when there was none. */
export async function deleteCursor(paths: Paths, name: string): Promise<boolean> {
  try {
    await Deno.remove(cursorFile(paths, name));
    return true;
  } catch (error) {
    if (error instanceof Deno.errors.NotFound) return false;
    throw error;
  }
}
