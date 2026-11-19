import { writerChatFenceKey, writerChatSourcesKey } from "../storage/key-value/keys.ts";
import type { NormalizedConcordStorage } from "../storage/key-value/storage.ts";
import { readWriterCertificate } from "../../helpers/writers.ts";
import type { ChannelChatSource, OpenChannelChat } from "./writer-chat.ts";

const HEX32 = /^[0-9a-f]{64}$/;
const SIG = /^[0-9a-f]{128}$/;
const SHARDS = Array.from({ length: 256 }, (_, i) => i.toString(16).padStart(2, "0"));
const MAX_ORIGINS = 16;

/** Exact routing facts for an already verified signed Chat delivery. No plaintext Chat or key material is stored. */
export interface WriterChatOrigin {
  readonly id: string;
  readonly wrapId: string;
  readonly author: string;
  readonly ms: number;
  readonly readAddress: string;
  readonly readEpoch: number;
  readonly beforeMs?: number;
  readonly writerAddress?: string;
  readonly writerEpoch?: number;
  /** An untrusted replay hint until the exact wrap is reopened and authenticates the same signature. */
  readonly certificate?: string;
}

/** Scope of one writer provenance index; never shared across accounts, Channels or Communities. */
export interface WriterChatSourceScope {
  readonly pubkey: string;
  readonly communityId: string;
  readonly channelId: string;
}

type Index = Map<string, WriterChatOrigin[]>;
const writers = new WeakMap<NormalizedConcordStorage, Map<string, Promise<unknown>>>();

function scopedKey(scope: WriterChatSourceScope, shard: string): string {
  return writerChatSourcesKey(scope.pubkey, scope.communityId, scope.channelId, shard);
}

function schedule<T>(storage: NormalizedConcordStorage, key: string, run: () => Promise<T>): Promise<T> {
  let pending = writers.get(storage);
  if (!pending) {
    pending = new Map();
    writers.set(storage, pending);
  }
  const writes = pending;
  const job = (writes.get(key) ?? Promise.resolve()).catch(() => {}).then(run);
  writes.set(key, job);
  void job.finally(() => {
    if (writes.get(key) === job) writes.delete(key);
  }).catch(() => {});
  return job;
}

function unsigned(value: unknown): value is number {
  return typeof value === "number" && Number.isSafeInteger(value) && value >= 0;
}

function hex(value: unknown): value is string {
  return typeof value === "string" && HEX32.test(value);
}

function checked(input: unknown): WriterChatOrigin | undefined {
  if (!input || typeof input !== "object" || Array.isArray(input)) return;
  const o = input as Record<string, unknown>;
  if (
    !hex(o.id) || !hex(o.wrapId) || !hex(o.author) || !hex(o.readAddress) || !unsigned(o.readEpoch) ||
    !unsigned(o.ms) || (o.beforeMs !== undefined && !unsigned(o.beforeMs)) ||
    ((o.writerAddress === undefined) !== (o.writerEpoch === undefined)) ||
    (o.writerAddress !== undefined && (!hex(o.writerAddress) || !unsigned(o.writerEpoch) || !o.writerEpoch)) ||
    (o.certificate !== undefined && (typeof o.certificate !== "string" || !SIG.test(o.certificate)))
  ) return;
  return {
    id: o.id,
    wrapId: o.wrapId,
    author: o.author,
    ms: o.ms,
    readAddress: o.readAddress,
    readEpoch: o.readEpoch,
    beforeMs: o.beforeMs as number | undefined,
    writerAddress: o.writerAddress as string | undefined,
    writerEpoch: o.writerEpoch as number | undefined,
    certificate: o.certificate as string | undefined,
  };
}

function readIndex(raw: string | null, shard: string): Index {
  if (raw === null) return new Map();
  const data: unknown = JSON.parse(raw);
  if (!Array.isArray(data)) throw new Error("Invalid writer Chat source index");
  const out: Index = new Map();
  for (const record of data) {
    if (!Array.isArray(record) || record.length === 0 || record.length > MAX_ORIGINS) {
      throw new Error("Invalid writer Chat source origins");
    }
    const row: WriterChatOrigin[] = [];
    for (const source of record) {
      const origin = checked(source);
      if (
        !origin || origin.id.slice(0, 2) !== shard || (row.length && origin.id !== row[0].id) ||
        row.some(({ wrapId }) => wrapId === origin.wrapId)
      ) throw new Error("Invalid writer Chat source record");
      row.push(origin);
    }
    if (out.has(row[0].id)) throw new Error("Duplicate writer Chat source record");
    out.set(row[0].id, row);
  }
  return out;
}

/**
 * Durable read-only provenance for take-backs. Writes are sharded and serialized; a read walks one
 * shard at a time rather than expanding historic rows into a global queue. Index contents cannot
 * admit a row: reopen the original verified wrap and compare all inner/outer coordinates.
 */
export class WriterChatProvenance {
  constructor(private readonly scope: WriterChatSourceScope, private readonly storage: NormalizedConcordStorage) {}

  /** Record the source only at a verified receive boundary and before exposing the Chat plaintext. */
  async record(chat: OpenChannelChat): Promise<void> {
    const { event, source } = chat;
    if (source.channelId !== this.scope.channelId || event.author === this.scope.pubkey) return;
    if (![9, 11, 1111, 3302].includes(event.rumor.kind)) return;
    const address = source.writer?.writer ?? source.read.address;
    const origin = checked({
      id: event.rumor.id,
      wrapId: event.wrapId,
      author: event.author,
      ms: event.ms,
      readAddress: source.read.address,
      readEpoch: source.read.epoch,
      beforeMs: source.read.beforeMs,
      writerAddress: source.writer?.writer,
      writerEpoch: source.writer?.epoch,
      certificate: source.writer && readWriterCertificate(event.rumor.tags),
    });
    if (!origin || event.wrapAuthor !== address) throw new Error("Missing verified writer Chat source");
    const shard = origin.id.slice(0, 2);
    const key = scopedKey(this.scope, shard);
    await schedule(this.storage, key, async () => {
      const index = readIndex(await this.storage.getItem(key), shard);
      const row = index.get(origin.id) ?? [];
      const existing = row.find((candidate) => candidate.wrapId === origin.wrapId);
      if (existing) {
        if (
          sameOriginCoordinates(existing, origin) &&
          (origin.beforeMs ?? Infinity) >= (existing.beforeMs ?? Infinity)
        ) return;
        if (!sameOriginCoordinates(existing, origin)) throw new Error("Conflicting writer Chat origin");
        row[row.indexOf(existing)] = origin;
      } else {
        // Re-wrapping the same bound rumor elsewhere has no bearing on an already verified read lane.
        // Preserve the earliest authenticated representative for each lane instead of unbounded wraps.
        const sameLane = row.some((entry) =>
          entry.readAddress === origin.readAddress && entry.writerAddress === origin.writerAddress &&
          entry.readEpoch === origin.readEpoch && entry.writerEpoch === origin.writerEpoch
        );
        if (sameLane) return;
        if (row.length === MAX_ORIGINS) throw new Error("Writer Chat source lane limit reached");
        row.push(origin);
      }
      index.set(origin.id, row);
      await this.storage.setItem(key, JSON.stringify([...index.values()]));
    });
  }

  /** Return all known distinct routes for this rumor; each still needs exact verification. */
  async read(id: string): Promise<readonly WriterChatOrigin[]> {
    if (!hex(id)) return [];
    const shard = id.slice(0, 2);
    return (await this.readShard(shard)).get(id) ?? [];
  }

  /** Walk old source coordinates at or above an affected timestamp, one bounded shard read at a time. */
  async *scan(fromMs = 0, signal?: AbortSignal): AsyncGenerator<readonly WriterChatOrigin[]> {
    for (const shard of SHARDS) {
      if (signal?.aborted) return;
      for (const row of (await this.readShard(shard)).values()) {
        if (signal?.aborted) return;
        if (row.some(({ ms }) => ms >= fromMs)) yield row;
      }
    }
  }

  /** Drop exact sidecars on verified Channel/account cleanup, after its ingress has drained. */
  async clear(): Promise<void> {
    for (const shard of SHARDS) {
      const key = scopedKey(this.scope, shard);
      await schedule(this.storage, key, () => this.storage.removeItem(key));
    }
    const fence = this.fenceKey();
    await schedule(this.storage, fence, () => this.storage.removeItem(fence));
  }

  /** A cold timestamp can only hide existing rows pending proof; it is not a ledger or an authority. */
  async readFence(): Promise<number | undefined> {
    const key = this.fenceKey();
    await writers.get(this.storage)?.get(key)?.catch(() => {});
    return this.parseFence(await this.storage.getItem(key));
  }

  /** Preserve the earliest timestamp rejudged from an actually settled Writers ledger. */
  async keepFence(fromMs: number, current: () => boolean): Promise<boolean> {
    if (!unsigned(fromMs)) throw new Error("Invalid writer Chat fence time");
    const key = this.fenceKey();
    return await schedule(this.storage, key, async () => {
      if (!current()) return false;
      const raw = await this.storage.getItem(key);
      if (!current()) return false;
      if (fromMs >= (this.parseFence(raw) ?? Infinity)) return true;
      await this.storage.setItem(key, String(fromMs));
      if (current()) return true;
      // Storage adapters cannot cancel an admitted write. Restore the prior
      // settled floor in the same serialized lane before any later fence or read.
      if (raw === null) await this.storage.removeItem(key);
      else await this.storage.setItem(key, raw);
      return false;
    });
  }

  private fenceKey(): string {
    return writerChatFenceKey(this.scope.pubkey, this.scope.communityId, this.scope.channelId);
  }

  private parseFence(raw: string | null): number | undefined {
    if (raw === null) return;
    if (!/^(0|[1-9][0-9]*)$/.test(raw) || !unsigned(Number(raw))) throw new Error("Invalid writer Chat fence");
    return Number(raw);
  }

  private async readShard(shard: string): Promise<Index> {
    const key = scopedKey(this.scope, shard);
    await writers.get(this.storage)?.get(key)?.catch(() => {});
    return readIndex(await this.storage.getItem(key), shard);
  }
}

function sameOriginCoordinates(a: WriterChatOrigin, b: WriterChatOrigin): boolean {
  return a.id === b.id && a.wrapId === b.wrapId && a.author === b.author && a.ms === b.ms &&
    a.readAddress === b.readAddress && a.readEpoch === b.readEpoch && a.writerAddress === b.writerAddress &&
    a.writerEpoch === b.writerEpoch && a.certificate === b.certificate;
}

/** Resolve a stored coordinate with a currently held read key; storage never supplies a capability. */
export function writerChatOriginSource(
  origin: WriterChatOrigin,
  source: ChannelChatSource,
): ChannelChatSource | undefined {
  if (origin.readAddress !== source.read.address || origin.readEpoch !== source.read.epoch) return;
  return {
    ...source,
    writer: origin.writerAddress && origin.writerEpoch !== undefined
      ? { writer: origin.writerAddress, epoch: origin.writerEpoch }
      : undefined,
  };
}

/** Check that a refetched/decrypted wrap is the exact authenticated source originally indexed. */
export function sameWriterChatOrigin(origin: WriterChatOrigin, chat: OpenChannelChat): boolean {
  const { event, source } = chat;
  return origin.id === event.rumor.id && origin.wrapId === event.wrapId && origin.author === event.author &&
    origin.ms === event.ms && origin.readAddress === source.read.address && origin.readEpoch === source.read.epoch &&
    origin.writerAddress === source.writer?.writer && origin.writerEpoch === source.writer?.epoch &&
    origin.certificate === (source.writer && readWriterCertificate(event.rumor.tags));
}
