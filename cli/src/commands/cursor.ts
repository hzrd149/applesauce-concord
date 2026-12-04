import { Command } from "@cliffy/command";
import { pathsFor } from "../context.ts";
import { output, table } from "../output.ts";
import { CliError } from "../rpc/errors.ts";
import {
  type CursorSummary,
  deleteCursor,
  listCursors,
  loadCursor,
  parseSince,
  saveCursor,
  summarizeCursor,
} from "../watch-cursor.ts";

const iso = (at: number | undefined) => at === undefined ? "" : new Date(at * 1000).toISOString().slice(0, 19) + "Z";

function render(cursors: CursorSummary[]): void {
  if (cursors.length === 0) return console.log("(no cursors)");
  table(
    ["name", "resumes at", "newest event", "skipping"],
    cursors.map((c) => [c.name, iso(c.resumesAt), iso(c.newest), c.delivered]),
  );
}

/** `concord cursor …`: the named resume points `watch --cursor` keeps in the data directory. */
export const cursorCommand = new Command()
  .description("Inspect and reset the named cursors `watch --cursor` saves (no daemon needed).")
  .action(function () {
    this.showHelp();
  })
  .command("list", "List saved cursors and where each resumes.")
  .action(async (options) => output(options, await listCursors(pathsFor(options)), render))
  .command("show <name:string>", "Show one cursor.")
  .action(async (options, name) => {
    const cursor = await loadCursor(pathsFor(options), name);
    if (!cursor) throw new CliError("NOT_FOUND", `No cursor named "${name}"`, "List them with `concord cursor list`.");
    output(options, summarizeCursor(name, cursor), (c) => render([c]));
  })
  .command("reset <name:string>", "Delete a cursor, or with --since move it so the next watch replays from there.")
  .option("--since <when:string>", "Resume from 30m, 2h, 1d ago, a unix time or an ISO date.")
  .action(async (options, name) => {
    const paths = pathsFor(options);
    if (options.since) {
      const cursor = { since: parseSince(options.since), delivered: [] };
      await saveCursor(paths, name, cursor);
      output(options, summarizeCursor(name, cursor), (c) => render([c]));
      return;
    }
    if (!await deleteCursor(paths, name)) {
      throw new CliError("NOT_FOUND", `No cursor named "${name}"`, "List them with `concord cursor list`.");
    }
    output(options, { deleted: name }, () => console.log(`deleted cursor ${name}`));
  });
