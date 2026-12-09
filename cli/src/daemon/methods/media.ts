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
 * Whether a default-saved file still belongs: once any signer or config transition has settled, the same identity
 * runs and the community is a live membership. Otherwise the cleanup for it already ran, or is about to.
 */
async function stillOwned(session: SessionAccess, pubkey: string, communityId: string): Promise<boolean> {
  const client = await session.client().catch(() => undefined);
  return client?.pubkey === pubkey &&
    client.memberships().entries.some((entry) => entry.community_id === communityId);
}

/** Delete a dropped file, then its folders up to `media/` while they are empty, so no folder name is left behind. */
async function drop(media: string, path: string): Promise<void> {
  await Deno.remove(path).catch(() => {});
  for (let dir = dirname(path); dir.startsWith(media); dir = dirname(dir)) {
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
      ctx.progress(`downloading ${dto.url}`);
      const result = await channel.media.load(attachment, { signal: ctx.signal, maxBytes: params.maxBytes });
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
      if (params.output === undefined && !await stillOwned(session, pubkey, community.communityId)) {
        // The cleanup for this community or identity already ran: drop the file instead of leaving it behind.
        await drop(media, path);
        throw new CliError("NOT_FOUND", "The community was left, or the identity changed, while the file downloaded");
      }
      return { message: rumor.id, index: dto.index, url: dto.url, type: dto.type, size: bytes.byteLength, path };
    },
  };
}
