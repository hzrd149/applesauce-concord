// Run the real background command, signalling the test when this process actually encounters the draining owner.
import { daemonCommand } from "../daemon.ts";

if (import.meta.main && Deno.args.includes("--background")) {
  const home = Deno.env.get("CONCORD_HOME");
  if (!home || Deno.args.at(-1) !== home) throw new Error("Expected the test's explicit data directory");
  const tryLock = Deno.FsFile.prototype.tryLock;
  Deno.FsFile.prototype.tryLock = async function (exclusive) {
    const acquired = await tryLock.call(this, exclusive);
    if (!acquired) await Deno.writeTextFile(`${home}/contended`, "");
    return acquired;
  };
  await daemonCommand.parse(["run", "--background"]);
}
