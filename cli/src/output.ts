import { Table } from "@cliffy/table";
import { npubEncode } from "applesauce-core/helpers/pointers";
import { globals } from "./context.ts";
import { CliError } from "./rpc/errors.ts";

/** Print `data` as JSON with `--json`, otherwise call `human` to render it. */
export function output<T>(options: unknown, data: T, human: (data: T) => void): void {
  if (globals(options).json) console.log(JSON.stringify(data, null, 2));
  else human(data);
}

/** Print one NDJSON line with `--json`, otherwise call `human`. Used by streaming commands. */
export function outputLine<T>(options: unknown, data: T, human: (data: T) => void): void {
  if (globals(options).json) console.log(JSON.stringify(data));
  else human(data);
}

/** Render rows as a borderless table with a header. */
export function table(header: string[], rows: (string | number | undefined)[][]): void {
  if (rows.length === 0) {
    console.log("(none)");
    return;
  }
  new Table().header(header).body(rows.map((row) => row.map((cell) => cell === undefined ? "" : String(cell))))
    .padding(2).render();
}

/** Render `key: value` lines, skipping undefined values. */
export function fields(entries: [string, unknown][]): void {
  const width = Math.max(...entries.map(([key]) => key.length));
  for (const [key, value] of entries) {
    if (value === undefined) continue;
    console.log(`${(key + ":").padEnd(width + 2)}${Array.isArray(value) ? value.join(", ") : String(value)}`);
  }
}

/** Shorten a hex id for tables. */
export function short(id: string | undefined, length = 12): string {
  return id ? id.slice(0, length) : "";
}

/** Short npub for a hex pubkey. */
export function shortNpub(pubkey: string): string {
  try {
    const npub = npubEncode(pubkey);
    return `${npub.slice(0, 12)}…${npub.slice(-6)}`;
  } catch {
    return short(pubkey);
  }
}

/** Format a unix-seconds timestamp for humans. */
export function time(seconds: number | undefined): string {
  if (!seconds) return "";
  return new Date(seconds * 1000).toISOString().replace("T", " ").replace(/\.\d+Z$/, "Z");
}

/** Print an error (as JSON on stderr with `--json`) and return the exit code. */
export function reportError(error: unknown, json: boolean): number {
  const e = error instanceof CliError ? error : undefined;
  const message = error instanceof Error ? error.message : String(error);
  if (json) {
    console.error(JSON.stringify({ error: { code: e?.code ?? "INTERNAL", message, hint: e?.hint, details: e?.data } }));
  } else {
    console.error(`error: ${message}`);
    if (e?.hint) console.error(`hint: ${e.hint}`);
    if (e?.code === "AMBIGUOUS" && Array.isArray(e.data)) {
      for (const candidate of e.data) console.error(`  ${candidate}`);
    }
  }
  return 1;
}
