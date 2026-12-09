import { expect } from "@std/expect";
import { fromFileUrl, join } from "@std/path";

const installer = fromFileUrl(new URL("../../install.sh", import.meta.url));

Deno.test("binary installer verifies the download before replacing the installed executable", async () => {
  const dir = await Deno.makeTempDir();
  try {
    const fixture = new TextEncoder().encode("new executable");
    const digest = new Uint8Array(await crypto.subtle.digest("SHA-256", fixture)).toHex();
    const dest = join(dir, "existing concord");
    await Deno.writeTextFile(dest, "old executable");
    await Deno.writeFile(join(dir, "fixture"), fixture);
    // Serve the fixed asset or its checksum; no release or network needed.
    await Deno.writeTextFile(
      join(dir, "curl"),
      `#!/bin/sh
set -eu
case "$2" in
  https://github.com/hzrd149/applesauce-concord/releases/download/v1.2.3/concord-*) ;;
  *) exit 1 ;;
esac
asset=\${2##*/}
case "$asset" in
  *.sha256) printf '%s  %s\\n' "$DIGEST" "\${asset%.sha256}" > "$4" ;;
  *) cp "$FIXTURE" "$4" ;;
esac
`,
      { mode: 0o755 },
    );
    const install = (checksum: string) =>
      new Deno.Command("sh", {
        args: [installer, "binary", dest],
        env: {
          CONCORD_VERSION: "v1.2.3",
          DIGEST: checksum,
          FIXTURE: join(dir, "fixture"),
          PATH: `${dir}:${Deno.env.get("PATH")}`,
        },
      }).output();
    expect((await install("0".repeat(64))).success).toBe(false);
    expect(await Deno.readTextFile(dest)).toBe("old executable");
    const result = await install(digest);
    expect(result.success, new TextDecoder().decode(result.stderr)).toBe(true);
    expect(await Deno.readFile(dest)).toEqual(fixture);
    expect((await Deno.stat(dest)).mode! & 0o777).toBe(0o755);
  } finally {
    await Deno.remove(dir, { recursive: true });
  }
});
