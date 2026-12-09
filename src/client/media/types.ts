/** Per-call bounds covering cache access, download and decryption. */
export interface ConcordMediaLoadOptions {
  /** Cancel this call independently of other callers. */
  signal?: AbortSignal;
  /** Maximum ciphertext bytes; defaults to 32 MiB. */
  maxBytes?: number;
  /** Total deadline in milliseconds; defaults to 30 seconds. */
  timeoutMs?: number;
  /** Called when the download starts: the cache missed and the network policy allowed the URL. Never called for a
   *  cache hit or a refused host. An unsignaled call that joins an identical load already in flight is not told. */
  onDownload?: () => void;
}

/** Value-free reason encrypted media could not be delivered. */
export type ConcordMediaUnavailableReason =
  | "absent"
  | "unencrypted"
  | "invalid-descriptor"
  | "transport-unavailable"
  | "download-failed"
  | "refused"
  | "too-large"
  | "integrity-failed"
  | "aborted"
  | "timeout"
  | "retired"
  | "stale"
  | "unsupported-type";

/** Decrypted bytes for application-owned rendering, or a safe failure outcome. */
export type ConcordMediaResult =
  | { status: "ready"; blob: Blob }
  | { status: "unavailable"; reason: ConcordMediaUnavailableReason };

/** Trusted application transport: enforce destination policy, bounded I/O and cancellation. A client or community
 *  refuses URLs its `networkPolicy` refuses before calling it. */
export interface ConcordMediaTransport {
  /** Fetch ciphertext without interpreting its MIME type. */
  (url: string, options: { signal: AbortSignal; maxBytes: number }): Promise<Uint8Array>;
}
