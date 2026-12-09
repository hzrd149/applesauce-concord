import type { ConcordCommunity, ConcordUploadProgress } from "@applesauce/concord/client";
import { basename, isAbsolute } from "@std/path";
import { CliError } from "../../rpc/errors.ts";
import { BlossomUploadRefusedError } from "../../media/blossom.ts";
import { mimeFor } from "../../media/mime.ts";
import { NoBlossomServersError } from "../../media/uploader.ts";
import type { HandlerContext } from "../server.ts";

/**
 * The largest file one attachment may be: the library's default download limit of 32 MiB of ciphertext, less the
 * 16-byte AES-GCM tag, so clients on default limits can open it. TODO: take it from the library once it exports
 * `DEFAULT_MEDIA_MAX_BYTES`.
 */
export const MAX_UPLOAD_BYTES = 32 * 1024 * 1024 - 16;

/** Read the files to attach: absolute paths to regular files within {@link MAX_UPLOAD_BYTES}, typed by extension. */
export async function loadFiles(paths: readonly string[] | undefined): Promise<File[] | undefined> {
  if (!paths?.length) return undefined;
  const files: File[] = [];
  for (const path of paths) {
    if (!isAbsolute(path)) throw new CliError("BAD_REQUEST", `File path must be absolute: ${path}`);
    const info = await Deno.stat(path).catch(() => undefined);
    if (!info) throw new CliError("BAD_REQUEST", `No such file: ${path}`);
    if (!info.isFile) throw new CliError("BAD_REQUEST", `Not a regular file: ${path}`);
    if (info.size > MAX_UPLOAD_BYTES) {
      throw new CliError(
        "BAD_REQUEST",
        `${path} is larger than the ${MAX_UPLOAD_BYTES}-byte attachment limit (32 MiB less 16 bytes)`,
      );
    }
    const name = basename(path);
    files.push(new File([await Deno.readFile(path)], name, { type: mimeFor(name) }));
  }
  return files;
}

/**
 * Report attachment upload progress to the caller: each file's phases once, in order. The library also reports each
 * finished file (`done` grows); that is not a new phase, so it prints nothing.
 */
export function uploadProgress(ctx: Pick<HandlerContext, "progress">): (progress: ConcordUploadProgress) => void {
  let last = "";
  let done = 0;
  return (progress) => {
    const finished = progress.done > done;
    done = progress.done;
    if (finished || progress.done >= progress.total) return;
    const line = `${progress.phase} file ${progress.done + 1}/${progress.total}`;
    if (line !== last) ctx.progress(line);
    last = line;
  };
}

const noServers = (): CliError =>
  new CliError(
    "BAD_REQUEST",
    "No Blossom server to upload the files to",
    "Ask an admin to set the community's media servers (`concord community media-servers`), or publish a Blossom " +
      "server list for this identity (`concord profile blossom set <url…>`).",
  );

/**
 * Run a send that may upload files. With files, the community's upload targets are resolved first, so a missing server
 * list fails before any file is encrypted; a missing list or every server refusing becomes a hint.
 */
export async function withUploads<T>(
  send: () => Promise<T>,
  uploads?: {
    files: readonly File[] | undefined;
    community: Pick<ConcordCommunity, "resolveUploadTargets">;
    signal?: AbortSignal;
  },
): Promise<T> {
  try {
    if (uploads?.files?.length) {
      const targets = await uploads.community.resolveUploadTargets({ signal: uploads.signal });
      if (targets.source === "none" || !targets.servers.length) throw noServers();
    }
    return await send();
  } catch (error) {
    if (error instanceof NoBlossomServersError) throw noServers();
    if (error instanceof BlossomUploadRefusedError) {
      throw new CliError(
        "TIMEOUT",
        `Every Blossom server refused the files: ${error.servers.join(", ")}`,
        "Check that these servers are up and accept uploads from this identity, then retry; or change the list " +
          "they come from.",
        error.failures,
      );
    }
    if (error instanceof Error && error.name === "ConcordMediaRefused") {
      throw new CliError(
        "PERMISSION",
        "The community's media servers are on a local or private network, which is refused by default",
        "Allow their host with `concord config set allow-hosts <host>` if you trust it.",
      );
    }
    throw error;
  }
}
