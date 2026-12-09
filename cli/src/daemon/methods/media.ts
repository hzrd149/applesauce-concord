import type { ConcordMediaUnavailableReason } from "@applesauce/concord/client";
import { dirname, isAbsolute, join } from "@std/path";
import { bytesToHex } from "@noble/hashes/utils.js";
import { CliError, type ErrorCode } from "../../rpc/errors.ts";
import type { MediaFileDto } from "../../rpc/types.ts";
import { extensionFor } from "../../media/mime.ts";
import { ensurePrivateDir } from "../../paths.ts";
import { messageAttachments } from "../dto.ts";
import { communityMediaDir, partPath } from "../media-files.ts";
import type { Handlers } from "../main.ts";
import { resolveCommunity } from "../resolve.ts";
import type { SessionAccess } from "../session.ts";
import { inChannel, resolveChannel, resolveMessage } from "./channel.ts";

/** How each reason a download is unavailable surfaces in the CLI. */
const REASONS: Record<Exclude<ConcordMediaUnavailableReason, "aborted">, [ErrorCode, string, string?]> = {
  "absent": ["NOT_FOUND", "nothing is attached there"],
  "retired": ["NOT_FOUND", "the attachment is no longer readable here"],
  "stale": ["NOT_FOUND", "the attachment changed while it was read", "Retry."],
  "transport-unavailable": ["NOT_READY", "this daemon cannot download media"],
  "download-failed": [
    "TIMEOUT",
    "the download failed, or the file is missing from its server",
    "Check the URL's server is reachable and still holds the file, then retry.",
  ],
  "timeout": ["TIMEOUT", "the download timed out", "Retry."],
  "refused": [
    "PERMISSION",
    "the attachment's server is on a local or private network, which is refused by default",
    "Allow its host with `concord config set allow-hosts <host>` if you trust it.",
  ],
  "too-large": ["BAD_REQUEST", "the file is larger than the download limit", "Raise it with --max-bytes."],
  "unencrypted": [
    "BAD_REQUEST",
    "the attachment is not encrypted, and plaintext attachments are never downloaded",
    "Open its URL yourself if you trust it.",
  ],
  "invalid-descriptor": ["BAD_REQUEST", "the attachment's metadata is malformed"],
  "integrity-failed": ["BAD_REQUEST", "the downloaded file failed its hash or decryption check"],
  "unsupported-type": ["BAD_REQUEST", "the file type is not supported"],
};

/** Write `bytes` to `path` with mode 0600 through a temporary file, so a reader never sees a partial file. */
async function writeAtomic(path: string, bytes: Uint8Array): Promise<void> {
  const temp = partPath(path);
  try {
    await Deno.writeFile(temp, bytes, { mode: 0o600 });
    await Deno.rename(temp, path);
  } catch (error) {
    await Deno.remove(temp).catch(() => {});
    throw error;
  }
}

/**
 * Where to save a download: `output` (a file, or an existing directory, which the CLI never cleans up), else the
 * identity's folder for the community under the data directory's `media/`, which is deleted when the community is
 * left or the identity changes.
 */
async function target(
  media: string,
  pubkey: string,
  communityId: string,
  output: string | undefined,
  name: string,
): Promise<string> {
  if (output === undefined) {
    const dir = communityMediaDir(media, pubkey, communityId);
    await ensurePrivateDir(media);
    await ensurePrivateDir(dirname(dir));
    await ensurePrivateDir(dir);
    return join(dir, name);
  }
  if (!isAbsolute(output)) throw new CliError("BAD_REQUEST", `Output path must be absolute: ${output}`);
  const info = await Deno.stat(output).catch(() => undefined);
  return info?.isDirectory ? join(output, name) : output;
}

/**
 * How long a finished download waits for a signer or config transition to settle before it gives up its file. Longer
 * than a reload's worst-case shutdown (5 s of media cleanup plus 10 s of community drains in `Session`), so a
 * `config.set` during a download does not drop a valid file.
 */
const OWNERSHIP_WAIT = 20_000;

/** `work`, or `undefined` once `signal` aborts or `ms` pass. */
async function bounded<T>(work: Promise<T>, ms: number, signal: AbortSignal): Promise<T | undefined> {
  let timer: number | undefined;
  let onAbort = () => {};
  const stop = new Promise<undefined>((resolve) => {
    onAbort = () => resolve(undefined);
    timer = setTimeout(onAbort, ms);
    if (signal.aborted) onAbort();
    else signal.addEventListener("abort", onAbort, { once: true });
  });
  try {
    return await Promise.race([work, stop]);
  } finally {
    clearTimeout(timer);
    signal.removeEventListener("abort", onAbort);
  }
}

/**
 * Why a default-saved file must go once any signer or config transition has settled, or `""` to keep it. A missing or
 * different signer means the old identity's cache was wiped; a community missing from the live memberships means its
 * folder was deleted. A client that is not running cannot tell, so the file stays for the next sweep. A transition
 * that does not settle in time, or a cancelled call, drops the file: ownership was not confirmed.
 */
async function unowned(
  session: SessionAccess,
  pubkey: string,
  communityId: string,
  signal: AbortSignal,
): Promise<string> {
  const verdict = await bounded(
    (async () => {
      const owner = await session.profiles().then((profiles) => profiles.pubkey, () => undefined);
      if (owner !== pubkey) return "The identity changed while the file downloaded";
      const client = await session.client().catch(() => undefined);
      if (client && !client.memberships().entries.some((entry) => entry.community_id === communityId)) {
        return "The community was left while the file downloaded";
      }
      return "";
    })(),
    OWNERSHIP_WAIT,
    signal,
  );
  return verdict ?? "The daemon could not confirm the file's identity in time, so the file was not kept";
}

/** Delete a dropped file, then its folders up to `media/` while they are empty, so no folder name is left behind. */
async function drop(media: string, path: string): Promise<void> {
  await Deno.remove(path).catch(() => {});
  for (let dir = dirname(path); dir !== dirname(media); dir = dirname(dir)) {
    if (!await Deno.remove(dir).then(() => true, () => false)) return;
  }
}

/** `media.get`: read one attachment through the library, which verifies and decrypts it, and save it to disk. */
export function mediaHandlers(session: SessionAccess): Handlers {
  return {
    "media.get": async (params, ctx): Promise<MediaFileDto> => {
      const client = await session.client();
      const pubkey = client.pubkey;
      const community = resolveCommunity(client, params.community);
      const { channel } = await resolveChannel(community, params.channel);
      const rumor = await inChannel(
        community,
        channel,
        params.message,
        () => resolveMessage(channel, params.message, ctx.warn),
      );
      const attachments = messageAttachments(rumor);
      if (!attachments.length) throw new CliError("NOT_FOUND", `Message ${rumor.id.slice(0, 8)} has no attachments`);
      const chosen = params.url !== undefined
        ? attachments.find((a) => a.dto.url === params.url)
        : attachments[params.index ?? 0];
      if (!chosen) {
        throw new CliError(
          "NOT_FOUND",
          params.url !== undefined
            ? `Message ${rumor.id.slice(0, 8)} has no attachment at ${params.url}`
            : `Message ${
              rumor.id.slice(0, 8)
            } has ${attachments.length} attachment(s); there is no index ${params.index}`,
        );
      }
      const { dto, attachment } = chosen;
      const result = await channel.media.load(attachment, {
        signal: ctx.signal,
        maxBytes: params.maxBytes,
        // Only once the library's network policy allowed the host and the file is not cached.
        onDownload: () => ctx.progress(`downloading ${dto.url}`),
      });
      if (result.status !== "ready") {
        if (result.reason === "aborted") throw new CliError("TIMEOUT", "The download was cancelled");
        const [code, why, hint] = REASONS[result.reason];
        throw new CliError(code, `Cannot read attachment ${dto.index}: ${why}`, hint, { reason: result.reason });
      }
      const bytes = new Uint8Array(await result.blob.arrayBuffer());
      // The library checked the bytes against the attachment's hash; hashing them again keeps the name hex.
      const hash = bytesToHex(new Uint8Array(await crypto.subtle.digest("SHA-256", bytes)));
      const media = session.paths.media;
      const name = `${hash}.${extensionFor(dto.type)}`;
      const path = await target(media, pubkey, community.communityId, params.output, name);
      await writeAtomic(path, bytes);
      const why = params.output === undefined ? await unowned(session, pubkey, community.communityId, ctx.signal) : "";
      if (why) {
        // The cleanup for this community or identity already ran, or cannot be ruled out: drop the file.
        await drop(media, path);
        if (ctx.signal.aborted) throw new CliError("TIMEOUT", "The download was cancelled");
        throw new CliError("NOT_FOUND", why);
      }
      return { message: rumor.id, index: dto.index, url: dto.url, type: dto.type, size: bytes.byteLength, path };
    },
  };
}
