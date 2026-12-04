import { expect } from "@std/expect";
import { fromFileUrl, join } from "@std/path";
import { CliError } from "../rpc/errors.ts";
import { gitHead, PREDATES_CHECK, sourceRoot, SourceWatch } from "../source.ts";
import { staleWarning } from "../context.ts";

const A = "a".repeat(40), B = "b".repeat(40);

async function withDir(fn: (dir: string) => Promise<void>): Promise<void> {
  const dir = await Deno.makeTempDir();
  try {
    await fn(dir);
  } finally {
    await Deno.remove(dir, { recursive: true });
  }
}

async function write(path: string, text: string): Promise<void> {
  await Deno.mkdir(join(path, ".."), { recursive: true });
  await Deno.writeTextFile(path, text);
}

async function git(dir: string, ...args: string[]): Promise<string> {
  const out = await new Deno.Command("git", {
    args: ["-C", dir, "-c", "user.name=t", "-c", "user.email=t@t", "-c", "commit.gpgsign=false", ...args],
    stdout: "piped",
    stderr: "null",
  }).output();
  return new TextDecoder().decode(out.stdout).trim();
}

Deno.test("sourceRoot is the checkout for a file module, nothing for a remote one", () => {
  const root = fromFileUrl(new URL("../../../deno.json", import.meta.url));
  expect(sourceRoot(new URL("../source.ts", import.meta.url).href)).toBe(join(root, ".."));
  expect(sourceRoot("https://jsr.io/@applesauce/concord-cli/0.1.0/src/source.ts")).toBeUndefined();
});

Deno.test("gitHead reads loose, packed, detached and linked-worktree heads without running git", async () => {
  await withDir(async (dir) => {
    const repo = join(dir, "repo");
    await write(join(repo, ".git/HEAD"), "ref: refs/heads/master\n");
    await write(join(repo, ".git/refs/heads/master"), `${A}\n`);
    expect(await gitHead(repo)).toBe(A);
    await Deno.remove(join(repo, ".git/refs/heads/master"));
    await write(join(repo, ".git/packed-refs"), `# pack-refs\n${B} refs/heads/master\n`);
    expect(await gitHead(repo)).toBe(B);
    // A linked worktree: `.git` is a file naming its git dir, which points back at the common dir for refs.
    const tree = join(dir, "tree");
    await write(join(tree, ".git"), `gitdir: ${join(repo, ".git/worktrees/tree")}\n`);
    await write(join(repo, ".git/worktrees/tree/HEAD"), "ref: refs/heads/master\n");
    await write(join(repo, ".git/worktrees/tree/commondir"), "../..\n");
    expect(await gitHead(tree)).toBe(B);
    await write(join(repo, ".git/worktrees/tree/HEAD"), `${A}\n`);
    expect(await gitHead(tree)).toBe(A);
    expect(await gitHead(join(dir, "nothing"))).toBeUndefined();
  });
});

Deno.test("SourceWatch is stale only once a commit changes code, not docs", async () => {
  await withDir(async (repo) => {
    await git(repo, "init", "-q", "-b", "master");
    await write(join(repo, "cli/main.ts"), "1");
    await write(join(repo, "docs/a.md"), "1");
    await git(repo, "add", "-A");
    await git(repo, "commit", "-qm", "one");
    const watch = await SourceWatch.start(repo);
    expect(await watch.check()).toEqual({ commit: watch.commit, checkout: watch.commit, state: "current" });

    await write(join(repo, "docs/a.md"), "2");
    await git(repo, "commit", "-qam", "docs");
    expect((await watch.check()).state).toBe("current");

    await write(join(repo, "cli/main.ts"), "2");
    await git(repo, "commit", "-qam", "code");
    const stale = await watch.check();
    expect(stale.state).toBe("stale");
    expect(stale.checkout).toBe(await git(repo, "rev-parse", "HEAD"));
    expect(stale.warning).toContain("concord daemon restart");
  });
});

Deno.test("SourceWatch says unknown without a checkout or a comparable commit", async () => {
  expect(await new SourceWatch(undefined, undefined).check()).toEqual({ state: "unknown" });
  await withDir(async (repo) => {
    await write(join(repo, ".git/HEAD"), `${B}\n`);
    // The started-from commit is not in this (empty) repository, so git cannot compare: unknown, not stale.
    expect((await new SourceWatch(repo, A).check()).state).toBe("unknown");
  });
});

Deno.test("staleWarning relays the daemon's warning and flags a daemon without the check", async () => {
  const rpc = (result: () => Promise<unknown>) => ({ call: result }) as unknown as Parameters<typeof staleWarning>[0];
  expect(await staleWarning(rpc(() => Promise.resolve({ state: "stale", warning: "restart" })))).toBe("restart");
  expect(await staleWarning(rpc(() => Promise.resolve({ state: "current" })))).toBeUndefined();
  expect(await staleWarning(rpc(() => Promise.reject(new CliError("UNKNOWN_METHOD", "x"))))).toBe(PREDATES_CHECK);
  expect(await staleWarning(rpc(() => Promise.reject(new CliError("INTERNAL", "x"))))).toBeUndefined();
});
