import type { MediaAttachment } from "../../helpers/imeta.ts";
import { mediaCacheKey, normalizeBlobPointer, normalizeMediaAttachment } from "../../helpers/media.ts";
import type { BlobPointer } from "../../types.ts";
import type { ConcordMediaPartition } from "../storage/media/store.ts";
import type { ConcordMediaResolver } from "./resolver.ts";
import type { ConcordMediaLoadOptions, ConcordMediaResult } from "./types.ts";

/** Explicit encrypted attachment reads on an existing channel handle. */
export interface ConcordChannelMedia {
  /** Load verified plaintext using the channel's current access boundary. */
  load(attachment: MediaAttachment, options?: ConcordMediaLoadOptions): Promise<ConcordMediaResult>;
}

/** Explicit reads of the community's current encrypted images. */
export interface ConcordCommunityMedia {
  /** Resolve a current icon or banner; changed pointers return `stale`. */
  readImage(kind: "icon" | "banner", options?: ConcordMediaLoadOptions): Promise<ConcordMediaResult>;
}

/** Internal channel service; the token changes on access or visibility retirement. */
export function channelMedia(
  resolver: ConcordMediaResolver,
  access: () => { partition: ConcordMediaPartition; token: unknown; signal?: AbortSignal } | undefined,
): ConcordChannelMedia {
  const inFlight = new Map<string, { token: unknown; promise: Promise<ConcordMediaResult> }>();
  return {
    async load(attachment, options) {
      const before = access();
      if (!before) return { status: "unavailable", reason: "retired" };
      if (!attachment || typeof attachment !== "object") return { status: "unavailable", reason: "invalid-descriptor" };
      // An explicit parser error always takes precedence over missing encryption.
      if (attachment.encryptionError) return { status: "unavailable", reason: "invalid-descriptor" };
      if (!attachment.encryption) return { status: "unavailable", reason: "unencrypted" };
      let descriptor;
      try {
        descriptor = normalizeMediaAttachment(attachment);
      } catch {
        return { status: "unavailable", reason: "invalid-descriptor" };
      }
      const key = JSON.stringify([
        before.partition,
        mediaCacheKey(descriptor),
        options?.maxBytes ?? 32 * 1024 * 1024,
        options?.timeoutMs ?? 30_000,
      ]);
      const existing = options?.signal ? undefined : inFlight.get(key);
      if (existing && existing.token === before.token) return existing.promise;
      const load = async (): Promise<ConcordMediaResult> => {
        const signal = before.signal && options?.signal
          ? AbortSignal.any([before.signal, options.signal])
          : before.signal ?? options?.signal;
        const result = await resolver.load(before.partition, descriptor, { ...options, signal });
        const after = access();
        if (
          !after || after.token !== before.token || JSON.stringify(after.partition) !== JSON.stringify(before.partition)
        ) {
          return { status: "unavailable", reason: "retired" };
        }
        return result;
      };
      if (options?.signal) return load();
      const record = { token: before.token, promise: load() };
      inFlight.set(key, record);
      try {
        return await record.promise;
      } finally {
        if (inFlight.get(key) === record) inFlight.delete(key);
      }
    },
  };
}

/** Internal community image service; no object URLs or ambient networking. */
export function communityMedia(
  resolver: ConcordMediaResolver,
  pointer: (kind: "icon" | "banner") => BlobPointer | undefined,
  available: () => boolean,
): ConcordCommunityMedia {
  return {
    async readImage(kind, options) {
      if (!available()) return { status: "unavailable", reason: "retired" };
      const before = pointer(kind);
      if (!before) return { status: "unavailable", reason: "absent" };
      let descriptor;
      try {
        descriptor = normalizeBlobPointer(before);
      } catch {
        return { status: "unavailable", reason: "invalid-descriptor" };
      }
      const identity = mediaCacheKey(descriptor);
      const result = await resolver.load({ kind: "community" }, descriptor, options);
      if (!available()) return { status: "unavailable", reason: "retired" };
      try {
        const current = pointer(kind);
        if (!current || mediaCacheKey(normalizeBlobPointer(current)) !== identity) {
          return { status: "unavailable", reason: "stale" };
        }
      } catch {
        return { status: "unavailable", reason: "stale" };
      }
      if (result.status !== "ready") return result;
      const bytes = new Uint8Array(await result.blob.slice(0, 12).arrayBuffer());
      // arrayBuffer itself yields; do not deliver an image cleared in that interval.
      if (!available()) return { status: "unavailable", reason: "retired" };
      try {
        const current = pointer(kind);
        if (!current || mediaCacheKey(normalizeBlobPointer(current)) !== identity) {
          return { status: "unavailable", reason: "stale" };
        }
      } catch {
        return { status: "unavailable", reason: "stale" };
      }
      const starts = (...values: number[]) => values.every((value, i) => bytes[i] === value);
      const type = starts(137, 80, 78, 71, 13, 10, 26, 10)
        ? "image/png"
        : starts(255, 216, 255)
        ? "image/jpeg"
        : starts(71, 73, 70, 56) && (bytes[4] === 55 || bytes[4] === 57) && bytes[5] === 97
        ? "image/gif"
        : starts(82, 73, 70, 70) && bytes[8] === 87 && bytes[9] === 69 && bytes[10] === 66 && bytes[11] === 80
        ? "image/webp"
        : undefined;
      return type
        ? { status: "ready", blob: result.blob.slice(0, result.blob.size, type) }
        : { status: "unavailable", reason: "unsupported-type" };
    },
  };
}
