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
 * Fail before any file is encrypted when the community's uploads have nowhere to go. Call it once the channel is
 * ready for the write, so the community's metadata (and its media servers) has loaded.
 */
export async function checkUploadTargets(
  community: Pick<ConcordCommunity, "resolveUploadTargets">,
  files: readonly File[] | undefined,
  signal?: AbortSignal,
): Promise<void> {
  if (!files?.length) return;
  const targets = await community.resolveUploadTargets({ signal });
  if (targets.source === "none" || !targets.servers.length) throw noServers();
}

/** Run a send that may upload files, turning a missing server list or every server refusing into a hint. */
export async function withUploads<T>(send: () => Promise<T>): Promise<T> {
  try {
    return await send();
  } catch (error) {
    if (error instanceof NoBlossomServersError) throw noServers();
    if (error instanceof BlossomUploadRefusedError) {
      const servers = error.servers.join(", ");
      throw error.retryable
        ? new CliError(
          "TIMEOUT",
          `No Blossom server could be reached to store the files: ${servers}`,
          "Check that these servers are up, then retry.",
          error.failures,
        )
        : new CliError(
          "REFUSED",
          `Every Blossom server refused the files: ${servers}`,
          "A retry will be refused again: check the reasons in the details, or change the server list they come " +
            "from (`concord community media-servers` or `concord profile blossom set`).",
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
