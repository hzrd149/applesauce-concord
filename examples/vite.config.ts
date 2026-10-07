import fs from "node:fs";
import { fileURLToPath } from "node:url";
import { defineConfig, type Plugin } from "vite";
import deno from "@deno/vite-plugin";
import react from "@vitejs/plugin-react";
import tailwindcss from "@tailwindcss/vite";

// Vite 8's workspace-root and package-root walks call fs.existsSync on every ancestor
// directory. Node returns false for unreadable paths, but Deno throws NotCapable for any
// path outside the dev task's scoped --allow-read (T-01-10). The walk leaves the repo
// because the root deno.json carries comments, which Vite's JSON-only Deno-workspace
// detection cannot parse. Phase 5 keeps a minimal package.json marker (D-81), because
// @deno/loader's package-scope walk needs it, and the shim still covers Vite's own
// existsSync walks (D-77). The shim grants no read access: it only
// reports a path Deno refuses to read as absent, and rethrows every other error.
const existsSync = fs.existsSync;
fs.existsSync = ((p: fs.PathLike) => {
  try {
    return existsSync(p);
  } catch (err) {
    if (err instanceof Deno.errors.NotCapable) return false;
    throw err;
  }
}) as typeof fs.existsSync;

/** The seven barrel entry files the @applesauce/concord aliases point at. */
const BARREL_ENTRIES = new Set([
  fileURLToPath(new URL("../src/index.ts", import.meta.url)),
  fileURLToPath(new URL("../src/helpers/index.ts", import.meta.url)),
  fileURLToPath(new URL("../src/operations/index.ts", import.meta.url)),
  fileURLToPath(new URL("../src/factories/index.ts", import.meta.url)),
  fileURLToPath(new URL("../src/casts/index.ts", import.meta.url)),
  fileURLToPath(new URL("../src/models/index.ts", import.meta.url)),
  fileURLToPath(new URL("../src/client/index.ts", import.meta.url)),
]);

// @deno/vite-plugin serves an alias entry outside the Vite root as a \0deno:: virtual
// module, which Vite never watches; files reached relatively from it are watched. The
// root barrel case is proven. The six layer barrels are covered too, because a page that
// reaches a layer barrel only through its alias has the same gap. A duplicate full-reload
// is harmless (EX-03).
function barrelEntryReload(): Plugin {
  return {
    name: "concord:barrel-entry-reload",
    apply: "serve",
    configureServer(server) {
      server.watcher.add([...BARREL_ENTRIES]);
      server.watcher.on("change", (file) => {
        if (BARREL_ENTRIES.has(file)) server.ws.send({ type: "full-reload" });
      });
    },
  };
}

// https://vite.dev/config/
export default defineConfig({
  base: process.env.VITE_BASE || "/",
  build: {
    target: "es2022",
    sourcemap: true,
  },
  server: {
    headers: {
      "Cross-Origin-Opener-Policy": "same-origin",
      "Cross-Origin-Embedder-Policy": "credentialless",
    },
  },
  plugins: [deno(), react(), tailwindcss(), barrelEntryReload()],
});
