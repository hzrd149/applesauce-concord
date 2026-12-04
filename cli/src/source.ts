/**
 * Which source a CLI or daemon process is running, so a command can tell that the daemon predates the checkout: a
 * daemon loads its code once at startup, and keeps running the old code after a `git pull` or a new commit.
 */
import { dirname, fromFileUrl, isAbsolute, join, resolve } from "@std/path";
import type { SourceStatus } from "./rpc/types.ts";

/** The repository root when this process runs from a local checkout, else undefined (compiled binary, remote URL). */
export function sourceRoot(module: string = import.meta.url): string | undefined {
  if (!module.startsWith("file:")) return undefined;
  return resolve(dirname(fromFileUrl(module)), "../..");
}

async function read(path: string): Promise<string | undefined> {
  try {
    return (await Deno.readTextFile(path)).trim();
  } catch {
    return undefined;
  }
}

/** The commit checked out at `root`, read from `.git` without running git (worktrees and packed refs included). */
export async function gitHead(root: string): Promise<string | undefined> {
  let gitDir = join(root, ".git");
  const pointer = await read(gitDir);
  // A linked worktree's `.git` is a file naming its git dir; reading a directory as a file fails and returns undefined.
  if (pointer?.startsWith("gitdir: ")) {
    const target = pointer.slice(8);
    gitDir = isAbsolute(target) ? target : resolve(root, target);
  }
  const head = await read(join(gitDir, "HEAD"));
  if (!head) return undefined;
  if (!head.startsWith("ref: ")) return /^[0-9a-f]{40,64}$/.test(head) ? head : undefined;
  const ref = head.slice(5);
  const common = await read(join(gitDir, "commondir"));
  const commonDir = common ? resolve(gitDir, common) : gitDir;
  for (const dir of [gitDir, commonDir]) {
    const sha = await read(join(dir, ref));
    if (sha && /^[0-9a-f]{40,64}$/.test(sha)) return sha;
  }
  const packed = await read(join(commonDir, "packed-refs"));
  return packed?.split("\n").find((line) => line.endsWith(` ${ref}`))?.split(" ")[0];
}

/** Paths whose changes alter what a daemon runs; a commit touching only docs or planning does not make it stale. */
const CODE_PATHS = ["cli", "src", "deno.json", "deno.lock"];

/** Whether code changed between two commits, by `git diff --quiet`; undefined when git cannot say. */
export async function codeChanged(root: string, from: string, to: string): Promise<boolean | undefined> {
  try {
    const { code } = await new Deno.Command("git", {
      args: ["-C", root, "diff", "--quiet", from, to, "--", ...CODE_PATHS],
      stdout: "null",
      stderr: "null",
    }).output();
    return code === 0 ? false : code === 1 ? true : undefined;
  } catch {
    return undefined;
  }
}

/** The warning for a daemon that predates the source check itself (its socket lacks `daemon.source`). */
export const PREDATES_CHECK =
  "the daemon predates this CLI (it has no build check); run `concord daemon restart` to load the current code";

/** Compares the commit a daemon started from with its checkout, caching git's verdict per commit pair. */
export class SourceWatch {
  #verdicts = new Map<string, Promise<boolean | undefined>>();

  constructor(readonly root: string | undefined, readonly commit: string | undefined) {}

  /** Record the checkout's current commit for a daemon starting now. */
  static async start(root: string | undefined = sourceRoot()): Promise<SourceWatch> {
    return new SourceWatch(root, root ? await gitHead(root) : undefined);
  }

  async check(): Promise<SourceStatus> {
    const { root, commit } = this;
    if (!root || !commit) return { state: "unknown" };
    const checkout = await gitHead(root);
    if (!checkout) return { commit, state: "unknown" };
    if (checkout === commit) return { commit, checkout, state: "current" };
    const key = `${commit}..${checkout}`;
    let verdict = this.#verdicts.get(key);
    if (!verdict) this.#verdicts.set(key, verdict = codeChanged(root, commit, checkout));
    const changed = await verdict;
    if (changed === undefined) return { commit, checkout, state: "unknown" };
    if (!changed) return { commit, checkout, state: "current" };
    return {
      commit,
      checkout,
      state: "stale",
      warning: `the daemon started at ${commit.slice(0, 8)}, but the checkout is at ${
        checkout.slice(0, 8)
      } with CLI or library changes; run \`concord daemon restart\` to load them`,
    };
  }
}
