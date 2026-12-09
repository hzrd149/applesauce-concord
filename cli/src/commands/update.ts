import { Command } from "@cliffy/command";
import { dirname, join } from "@std/path";
import installer from "../install.sh" with { type: "text" };
import { output } from "../output.ts";

type Method = "binary" | "bun" | "deno" | "npm";

async function managerOwnsBinary(manager: "bun" | "npm", executable: string): Promise<boolean> {
  try {
    const result = await new Deno.Command(manager, {
      args: manager === "bun" ? ["pm", "bin", "-g"] : ["prefix", "-g"],
      stderr: "null",
    }).output();
    if (!result.success) return false;
    const prefix = new TextDecoder().decode(result.stdout).trim();
    const link = manager === "bun" ? join(prefix, "concord") : join(prefix, "bin", "concord");
    return await Deno.realPath(link) === executable;
  } catch (error) {
    if (error instanceof Deno.errors.NotFound) return false;
    throw error;
  }
}

async function detectMethod(): Promise<Method> {
  if (!Deno.build.standalone) {
    if (import.meta.url.startsWith("file:") || Deno.env.get("CONCORD_CLI_LAUNCHER")) {
      throw new Error(
        "Running from source; update the checkout or launcher, or use --method deno to install globally.",
      );
    }
    return "deno";
  }
  const executable = await Deno.realPath(Deno.execPath());
  // Release tarballs place their executable next to this manifest. Never replace a managed binary in place.
  try {
    const manifest = JSON.parse(await Deno.readTextFile(join(dirname(executable), "package.json")));
    if (manifest.name !== "@applesauce/concord-cli") return "binary";
  } catch (error) {
    if (error instanceof Deno.errors.NotFound) return "binary";
    throw error;
  }
  for (const manager of ["bun", "npm"] as const) {
    if (await managerOwnsBinary(manager, executable)) return manager;
  }
  throw new Error("Cannot identify the global package manager; pass --method npm or --method bun.");
}

export const updateCommand = new Command()
  .description("Install the latest stable CLI release using its original install method.")
  .option("--method <method:string>", "Choose deno, npm, bun or binary explicitly.")
  .option("--dry-run", "Report the update method without downloading or changing anything.")
  .action(async (options) => {
    const method = options.method ?? await detectMethod();
    if (!["deno", "npm", "bun", "binary"].includes(method)) throw new Error(`Unknown install method: ${method}`);
    if (method === "binary" && !Deno.build.standalone) throw new Error("Run binary updates from the installed binary.");
    const executable = await Deno.realPath(Deno.execPath());
    if (!options.dryRun) {
      const program = method === "deno" ? (Deno.build.standalone ? "deno" : executable) : "sh";
      const args = method === "deno"
        ? [
          "install",
          "-g",
          "-f",
          "--reload",
          "--no-config",
          "--no-lock",
          "-A",
          "-n",
          "concord",
          "jsr:@applesauce/concord-cli",
        ]
        : ["-c", installer, "concord-update", method, executable];
      const child = new Deno.Command(program, { args, stdout: "piped", stderr: "inherit" }).spawn();
      // Keep stdout machine-readable even when the package manager prints progress there.
      await child.stdout.pipeTo(Deno.stderr.writable, { preventClose: true });
      if (!(await child.status).success) throw new Error(`Update via ${method} failed.`);
    }
    output(
      options,
      { method, updated: !options.dryRun },
      () =>
        console.log(
          options.dryRun ? `Update via ${method}` : "Updated. Run `concord daemon restart` for active profiles.",
        ),
    );
  });
