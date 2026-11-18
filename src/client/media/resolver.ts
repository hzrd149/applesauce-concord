import {
  type ConcordMediaDescriptor,
  decryptMedia,
  mediaCacheKey,
  normalizeMediaAttachment,
} from "../../helpers/media.ts";
import type { ConcordMediaPartition, ConcordMediaStore, ConcordMediaStoreFactory } from "../storage/media/store.ts";
import type {
  ConcordMediaLoadOptions,
  ConcordMediaResult,
  ConcordMediaTransport,
  ConcordMediaUnavailableReason,
} from "./types.ts";

function unavailable(reason: ConcordMediaUnavailableReason): ConcordMediaResult {
  return { status: "unavailable", reason };
}

/** Community-owned ciphertext resolution and generation retirement; never owns the injected factory. */
export class ConcordMediaResolver {
  #options: { communityId: string; factory: ConcordMediaStoreFactory; transport?: ConcordMediaTransport };
  #active = new Set<{ partition: string; controller: AbortController }>();
  #inflight = new Map<string, Promise<ConcordMediaResult>>();
  #generation = new Map<string, number>();
  #disposed = false;

  /** Configure this community's storage and optional explicit transport. */
  constructor(options: {
    communityId: string;
    factory: ConcordMediaStoreFactory;
    transport?: ConcordMediaTransport;
  }) {
    this.#options = options;
  }

  /** Load verified plaintext, deduplicating only unsignaled calls with identical effective bounds. */
  load(
    partition: ConcordMediaPartition,
    descriptor: ConcordMediaDescriptor,
    options: ConcordMediaLoadOptions = {},
  ): Promise<ConcordMediaResult> {
    if (this.#disposed) return Promise.resolve(unavailable("retired"));
    const scopedPartition: ConcordMediaPartition = partition.kind === "community"
      ? { kind: "community" }
      : { kind: "private-channel", channelId: partition.channelId };
    const maxBytes = options.maxBytes ?? 32 * 1024 * 1024;
    const timeoutMs = options.timeoutMs ?? 30_000;
    if (![maxBytes, timeoutMs].every((n) => Number.isFinite(n) && n > 0)) {
      return Promise.resolve(unavailable("invalid-descriptor"));
    }
    let normalized: ConcordMediaDescriptor;
    let cacheKey: string;
    try {
      normalized = normalizeMediaAttachment({
        url: descriptor.url,
        encryption: { algorithm: "aes-gcm", key: descriptor.key, nonce: descriptor.nonce },
        sha256: descriptor.ciphertextHash,
        originalSha256: descriptor.plaintextHash,
        type: descriptor.mimeType,
      });
      cacheKey = mediaCacheKey(normalized);
    } catch {
      return Promise.resolve(unavailable("invalid-descriptor"));
    }
    const scope = JSON.stringify(
      scopedPartition.kind === "community" ? ["community"] : ["private-channel", scopedPartition.channelId],
    );
    const generation = this.#generation.get(scope) ?? 0;
    const id = JSON.stringify([scope, generation, cacheKey, maxBytes, timeoutMs]);
    if (!options.signal) {
      const existing = this.#inflight.get(id);
      if (existing) return existing;
    }
    const controller = new AbortController();
    const active = { partition: scope, controller };
    this.#active.add(active);
    let reason: ConcordMediaUnavailableReason = "aborted";
    const abort = () => controller.abort();
    if (options.signal?.aborted) abort();
    options.signal?.addEventListener("abort", abort, { once: true });
    const deadline = performance.now() + timeoutMs;
    let timer: ReturnType<typeof setTimeout>;
    const armDeadline = () => {
      const remaining = deadline - performance.now();
      if (remaining <= 0) {
        reason = "timeout";
        controller.abort();
      } else {
        timer = setTimeout(armDeadline, Math.min(remaining, 2_147_483_647));
      }
    };
    armDeadline();
    const check = () => {
      if (this.#disposed || (this.#generation.get(scope) ?? 0) !== generation) throw unavailable("retired");
      if (!controller.signal.aborted && performance.now() >= deadline) {
        reason = "timeout";
        controller.abort();
      }
      if (controller.signal.aborted) throw unavailable(reason);
    };
    // Race each boundary, including uncooperative adapters/transports. Always observe losing promises.
    const wait = async <T>(operation: () => Promise<T>): Promise<T> => {
      check();
      let listener: () => void = () => {};
      const cancelled = new Promise<never>((_, reject) => {
        listener = () => {
          try {
            check();
          } catch (error) {
            reject(error);
          }
        };
        controller.signal.addEventListener("abort", listener, { once: true });
      });
      try {
        const value = await Promise.race([
          Promise.resolve().then(() => {
            check();
            return operation();
          }),
          cancelled,
        ]);
        check();
        return value;
      } finally {
        controller.signal.removeEventListener("abort", listener);
      }
    };
    const run = async (): Promise<ConcordMediaResult> => {
      let store: ConcordMediaStore | undefined;
      let cached: Uint8Array | undefined;
      try {
        store = this.#options.factory(this.#options.communityId, scopedPartition);
        cached = await wait(() => store!.get(cacheKey));
      } catch {
        check();
      }
      const decode = async (bytes: Uint8Array): Promise<Uint8Array> => {
        if (bytes.byteLength > maxBytes) throw unavailable("too-large");
        try {
          return await wait(() => decryptMedia(bytes, normalized));
        } catch (error) {
          check();
          if (typeof error === "object" && error !== null && "status" in error) throw error;
          throw unavailable("integrity-failed");
        }
      };
      if (cached) {
        try {
          const plaintext = await decode(cached);
          check();
          return { status: "ready", blob: new Blob([new Uint8Array(plaintext)], { type: normalized.mimeType }) };
        } catch (error) {
          check();
          if (cached.byteLength > maxBytes) throw error;
          try {
            await wait(() => store!.remove(cacheKey));
          } catch {
            check();
          }
        }
      }
      if (!this.#options.transport) return unavailable("transport-unavailable");
      let bytes: Uint8Array;
      try {
        const downloaded = await wait(() =>
          this.#options.transport!(normalized.url, {
            signal: controller.signal,
            maxBytes,
          })
        );
        if (!(downloaded instanceof Uint8Array)) throw new Error();
        if (downloaded.byteLength > maxBytes) throw unavailable("too-large");
        bytes = new Uint8Array(downloaded);
      } catch (error) {
        check();
        if (typeof error === "object" && error !== null && "reason" in error && error.reason === "too-large") {
          throw error;
        }
        // Built-in transport errors expose only these fixed, value-free names.
        if (error instanceof Error && error.name === "ConcordMediaTooLarge") throw unavailable("too-large");
        throw unavailable("download-failed");
      }
      const plaintext = await decode(bytes);
      check();
      if (store) {
        try {
          await wait(() => store!.put(cacheKey, bytes));
        } catch {
          check();
        }
      }
      check();
      return { status: "ready", blob: new Blob([new Uint8Array(plaintext)], { type: normalized.mimeType }) };
    };
    const promise = Promise.resolve().then(() => {
      check();
      return run();
    }).catch((error: unknown): ConcordMediaResult => {
      if (typeof error === "object" && error !== null && "status" in error && error.status === "unavailable") {
        return error as ConcordMediaResult;
      }
      return unavailable("download-failed");
    }).finally(() => {
      clearTimeout(timer);
      options.signal?.removeEventListener("abort", abort);
      this.#active.delete(active);
      if (this.#inflight.get(id) === promise) this.#inflight.delete(id);
    });
    if (!options.signal) this.#inflight.set(id, promise);
    return promise;
  }

  /** Synchronously cancel matching generations; authorization and deletion remain integration-owned. */
  retire(partition?: ConcordMediaPartition): void {
    const scope = partition === undefined ? undefined : JSON.stringify(
      partition.kind === "community" ? ["community"] : ["private-channel", partition.channelId],
    );
    const scopes = new Set([...this.#generation.keys(), ...[...this.#active].map((work) => work.partition)]);
    if (scope !== undefined) scopes.add(scope);
    for (const key of scopes) {
      if (scope === undefined || scope === key) this.#generation.set(key, (this.#generation.get(key) ?? 0) + 1);
    }
    for (const work of this.#active) {
      if (scope === undefined || scope === work.partition) work.controller.abort();
    }
  }

  /** Permanently retire all work without closing or dropping application-owned storage. */
  dispose(): void {
    this.#disposed = true;
    this.retire();
  }
}
