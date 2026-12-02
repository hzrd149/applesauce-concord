#!/usr/bin/env -S deno run -A
/**
 * Run the CLI directly from a repository URL without a local checkout or installed package.
 * Workspace imports are resolved against this same repository revision.
 *
 * @module
 */
import library from "../deno.json" with { type: "json" };
import cli from "./deno.json" with { type: "json" };

const root = new URL("../", import.meta.url);
const imports: Record<string, string> = {};
for (const [name, target] of Object.entries({ ...library.imports, ...cli.imports })) {
  imports[name] = target.startsWith(".") ? new URL(target, root).href : target;
}
for (const [name, target] of Object.entries(library.exports)) {
  imports[`@applesauce/concord${name === "." ? "" : name.slice(1)}`] = new URL(target, root).href;
}

// A config (rather than a plain import map) preserves Deno's npm/jsr subpath expansion.
const config = await Deno.makeTempFile({ prefix: "concord-", suffix: ".json" });
let code: number;
try {
  await Deno.writeTextFile(
    config,
    JSON.stringify({ imports, compilerOptions: cli.compilerOptions, nodeModulesDir: "none" }),
  );
  const status = await new Deno.Command(Deno.execPath(), {
    args: [
      "run",
      "-A",
      "--config",
      config,
      "--no-lock",
      // Refresh repository code without needlessly re-downloading registry dependencies.
      `--reload=${root.href}`,
      new URL("main.ts", import.meta.url).href,
      ...Deno.args,
    ],
    stdin: "inherit",
    stdout: "inherit",
    stderr: "inherit",
    // Detached children must reconstruct these imports after this temporary config is removed.
    env: { CONCORD_CLI_LAUNCHER: import.meta.url },
  }).spawn().status;
  code = status.code;
} finally {
  await Deno.remove(config);
}
Deno.exit(code);
