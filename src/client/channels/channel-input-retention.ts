import { AsyncRumorStore, EventStore, type IAsyncEventDatabase, RumorStore } from "applesauce-core";
import { ExpirationManager, type SyncPair } from "applesauce-core/event-store";
import { EventStoreSymbol, getReplaceableIdentifier, isReplaceable, type Rumor } from "applesauce-core/helpers/event";
import { getExpirationTimestamp } from "applesauce-core/helpers/expiration";
import type { Filter } from "applesauce-core/helpers/filter";
import {
  type AddressPointer,
  type AddressPointerWithoutD,
  type EventPointer,
  isEventPointer,
} from "applesauce-core/helpers/pointers";
import { unixNow } from "applesauce-core/helpers/time";
import { checkChatBinding } from "../../helpers/chat.ts";
import { isRumorExpired } from "../../helpers/expiration.ts";
import type { PlaneInfo } from "../../helpers/keys.ts";
import type { DecodedEvent } from "../../types.ts";
import type { ConcordRumorStore } from "../storage/databases/factory.ts";
import { channelInputSourcePartitionsKey, channelInputSourcesKey } from "../storage/key-value/keys.ts";
import { type NormalizedConcordStorage, normalizeStorage } from "../storage/key-value/storage.ts";
import { exposeChannelInput } from "./channel-input.ts";

const HEX_ID = /^[0-9a-f]{64}$/;
const SHARDS = Array.from({ length: 256 }, (_, index) => index.toString(16).padStart(2, "0"));
const manifestWrites = new Map<string, Promise<void>>();
const persistentOwners = new WeakMap<object, Map<string, ChannelInputRetention>>();

/** Input provenance belongs to one account and community, never the shared wrap store. Internal. */
export interface ChannelInputRetentionScope {
  /** The local account's pubkey. */
  pubkey: string;
  /** The community's stable ID. */
  communityId: string;
  /** The parent-owned key/value storage used as the write-ahead index. */
  storage: NormalizedConcordStorage;
  /** Invalidate cached pin evidence for this exact source before any derived removal is emitted. */
  invalidateSource?: (channelId: string, author: string, cutoff: number) => void;
  /** Resolve committed archive cutoffs for a row whose channel metadata is not currently folded. */
  cutoffsForChannel?: (channelId: string) => ReadonlyMap<string, PlaneInfo>;
  /** Earliest committed archive cutoff potentially affecting an unopened channel, even with no metadata. */
  earliestUnresolvedCutoff?: () => number | undefined;
  /** Receive storage errors from sweeps started by lazy discovery during a read. */
  onSweepError?: (error: unknown) => void;
}

interface Cutoff {
  channelId: string;
  epoch: number;
  time: number;
}

interface FenceNotice {
  pins: [string, Cutoff][];
  removed: [ConcordRumorStore, Rumor][];
}

/** Owns verified Chat provenance, partition admission and synchronous retirement fences. Not a wire codec. */
export class ChannelInputRetention {
  private readonly partitions = new Map<string, Partition>();
  private readonly stores = new WeakMap<ConcordRumorStore, Partition>();
  private readonly writerDisplay = new WeakMap<ConcordRumorStore, (rumor: Rumor) => boolean>();
  private readonly dropping = new Map<string, Promise<void>>();
  private readonly cutoffs = new Map<string, Cutoff>();
  private readonly coordinates = new Map<string, number>();
  private readonly seenChannels = new Set<string>();
  private cutoffRevision = 0;
  private unresolvedSince: number | undefined;
  private archiveRevision: string | undefined;
  private discoverySweepPending = false;
  private openFences = 0;
  private publishingFence = false;
  private pendingFence: FenceNotice = { pins: [], removed: [] };
  private closed = false;
  private readonly scope: ChannelInputRetentionScope;

  constructor(scope: ChannelInputRetentionScope) {
    this.scope = { ...scope, storage: normalizeStorage(scope.storage) };
  }

  /** Open a managed store. Its reads are gated even before the optional eager `restore` sweep completes. */
  open(partition: string, database?: IAsyncEventDatabase<Rumor>): ConcordRumorStore {
    return this.register(partition, database);
  }

  /** Adopt a caller-owned in-memory store without changing its identity. Async stores must be created by `open`. */
  attachMemory(partition: string, store: RumorStore): void {
    if (store.database !== store.memory) throw new Error("Standalone Chat retention requires an in-memory RumorStore");
    this.register(partition, undefined, store);
  }

  private register(
    partition: string,
    database?: IAsyncEventDatabase<Rumor>,
    memory?: RumorStore,
  ): ConcordRumorStore {
    if (this.closed || this.dropping.has(partition)) throw new Error("Channel input storage cleanup pending");
    if (this.partitions.has(partition)) throw new Error("Channel input partition already open");
    if (memory && !(memory instanceof RumorStore)) throw new Error("Async Chat stores must be opened by retention");
    if (database) this.claimPersistent(partition);
    const owner = new Partition(this.scope, partition, this, database, memory);
    this.partitions.set(partition, owner);
    this.stores.set(owner.store, owner);
    return owner.store;
  }

  private claimPersistent(partition: string): void {
    const identity = this.scope.storage;
    let owners = persistentOwners.get(identity);
    if (!owners) persistentOwners.set(identity, owners = new Map());
    const key = sourceKey(this.scope, partition, "owner");
    const current = owners.get(key);
    if (current && current !== this) throw new Error("Channel input partition already has an active owner");
    owners.set(key, this);
  }

  private releasePersistent(partition: string): void {
    const owners = persistentOwners.get(this.scope.storage);
    const key = sourceKey(this.scope, partition, "owner");
    if (owners?.get(key) === this) owners.delete(key);
  }

  /** Submit an authenticated, channel-binding-checked decode; reconstructed rumors have no source. */
  retain(
    store: ConcordRumorStore,
    decoded: DecodedEvent,
    info: PlaneInfo,
    accepted?: () => void,
    recheckWriter?: () => boolean,
  ): Promise<boolean> {
    const partition = this.stores.get(store);
    if (!partition) return Promise.reject(new Error("Channel input store does not belong to this owner"));
    const author = decoded.wrapAuthor;
    const rumor = decoded.rumor;
    if (
      !author || !HEX_ID.test(author) || info.type !== "channel" || info.channelId === undefined ||
      info.epoch === undefined || !checkChatBinding(rumor.tags, info.channelId, info.epoch) ||
      !partition.includes(info.channelId) ||
      (info.retiredAt !== undefined && rumor.created_at > info.retiredAt)
    ) return Promise.resolve(false);
    this.observe(rumor);
    return partition.enqueue(() => partition.retain(rumor, author, accepted, recheckWriter));
  }

  /** Remove a retained Writer input only if the take-back still stands inside the owning mutation queue. */
  removeWriterInput(
    store: ConcordRumorStore,
    id: string,
    current: () => boolean,
    admitted: () => void,
  ): Promise<boolean> {
    const partition = this.stores.get(store);
    if (!partition) return Promise.reject(new Error("Channel input store does not belong to this owner"));
    return partition.enqueue(async () => {
      if (this.closed || !current()) return false;
      return partition.remove(id, admitted);
    });
  }

  /** Fence committed retirement cutoffs synchronously, then sweep affected rows. Pass only accepted descriptors.
   * Supply an archive revision when hidden channel cutoffs can change independently of the visible plane map.
   * Reinstalling the same cutoffs retries incomplete sweeps; undefined or stale cutoffs never widen the fence. */
  install(planes: ReadonlyMap<string, PlaneInfo>, archiveRevision?: string): Promise<void> {
    return this.prepareInstall(planes, archiveRevision)();
  }

  /**
   * Install the synchronous source gate and detach invalid cached rows without emitting to observers.
   * Call the returned flush in the same turn after installing related state. It invalidates pin
   * evidence before emitting removals and returns the durable sweep. Both phases are required.
   */
  prepareInstall(planes: ReadonlyMap<string, PlaneInfo>, archiveRevision?: string): () => Promise<void> {
    const changed = this.recordCutoffs(planes);
    for (const channel of this.seenChannels) {
      const additional = this.scope.cutoffsForChannel?.(channel);
      if (additional) changed.push(...this.recordCutoffs(additional));
    }
    const nextSince = this.scope.earliestUnresolvedCutoff?.();
    const archiveChanged = archiveRevision !== undefined && archiveRevision !== this.archiveRevision;
    this.openFences++;
    if (archiveChanged || nextSince !== this.unresolvedSince || changed.length) {
      if (archiveRevision !== undefined) this.archiveRevision = archiveRevision;
      this.unresolvedSince = nextSince;
      this.stageFence(changed);
    }
    let result: Promise<void> | undefined;
    return () => {
      if (result) return result;
      // Publish synchronously after the caller installs its corrected state. Schedule the sweep
      // after this turn so nested preparations and lazy discovery can join the same commit.
      result = Promise.resolve().then(() => this.sweep());
      this.openFences--;
      this.publishFence();
      return result;
    };
  }

  private recordCutoffs(planes: ReadonlyMap<string, PlaneInfo>): [string, Cutoff][] {
    const changed: [string, Cutoff][] = [];
    for (const [author, info] of planes) {
      const { channelId, epoch, retiredAt } = info;
      if (
        info.type !== "channel" || channelId === undefined || epoch === undefined || retiredAt === undefined ||
        !Number.isSafeInteger(retiredAt) || retiredAt < 0 || retiredAt >= (this.cutoffs.get(author)?.time ?? Infinity)
      ) continue;
      const cutoff = { channelId, epoch, time: retiredAt };
      this.cutoffs.set(author, cutoff);
      const key = coordinate(channelId, String(epoch));
      this.coordinates.set(key, Math.min(retiredAt, this.coordinates.get(key) ?? Infinity));
      changed.push([author, cutoff]);
    }
    return changed;
  }

  private stageFence(changed: [string, Cutoff][]): void {
    this.cutoffRevision++;
    for (const pin of changed) this.pendingFence.pins.push(pin);
    for (const partition of this.partitions.values()) partition.fence(this.pendingFence.removed);
  }

  private publishFence(): void {
    if (this.openFences || this.publishingFence) return;
    this.publishingFence = true;
    try {
      let pins = 0;
      let removed = 0;
      while (!this.openFences && (pins < this.pendingFence.pins.length || removed < this.pendingFence.removed.length)) {
        if (pins < this.pendingFence.pins.length) {
          const [author, cutoff] = this.pendingFence.pins[pins++];
          try {
            this.scope.invalidateSource?.(cutoff.channelId, author, cutoff.time);
          } catch { /* An observer must not block the cutoff fence or its durable sweep. */ }
        } else {
          const [store, rumor] = this.pendingFence.removed[removed++];
          store.remove$.next(rumor);
        }
      }
      this.pendingFence = {
        pins: this.pendingFence.pins.slice(pins),
        removed: this.pendingFence.removed.slice(removed),
      };
    } finally {
      this.publishingFence = false;
    }
  }

  /** Discover exact archived source addresses on first local read of an otherwise unknown channel. */
  observe(rumor: Rumor): void {
    const channel = rumor.tags.find((tag) => tag[0] === "channel")?.[1];
    if (!channel || this.seenChannels.has(channel)) return;
    this.seenChannels.add(channel);
    const additional = this.scope.cutoffsForChannel?.(channel);
    if (!additional) return;
    const changed = this.recordCutoffs(additional);
    if (!changed.length) return;
    this.stageFence(changed);
    this.publishFence();
    // Do not await/reenter the sweep from the read or write that discovered a descriptor.
    if (this.discoverySweepPending) return;
    this.discoverySweepPending = true;
    queueMicrotask(() => {
      this.discoverySweepPending = false;
      if (!this.closed) void this.sweep().catch((error) => this.scope.onSweepError?.(error));
    });
  }

  /** Reconcile one opened partition from local data, without requiring history sync or a wrap cache. */
  async restore(store: ConcordRumorStore): Promise<void> {
    const partition = this.stores.get(store);
    if (!partition) throw new Error("Unknown Channel input store");
    let revision: number;
    do {
      revision = this.cutoffRevision;
      await partition.sweep(revision);
    } while (revision !== this.cutoffRevision);
  }

  private async sweep(): Promise<void> {
    await Promise.all([...this.partitions.values()].map((partition) => this.restore(partition.store)));
  }

  /** Synchronous source gate for cached snapshots. Effect folds keep their own signed-expiry semantics. */
  visible(store: ConcordRumorStore, rumor: Rumor): boolean {
    this.observe(rumor);
    return this.stores.get(store)?.visible(rumor) === true && (this.writerDisplay.get(store)?.(rumor) ?? true);
  }

  /** A reversible writer-policy projection for already loaded Chat. Does not authorize persistence or raw diagnostics. */
  setWriterDisplayFence(store: ConcordRumorStore, permits?: (rumor: Rumor) => boolean): void {
    if (!this.stores.has(store)) throw new Error("Channel input store does not belong to this owner");
    if (permits) this.writerDisplay.set(store, permits);
    else this.writerDisplay.delete(store);
  }

  /** Drain admitted writes and sweeps before the parent disposes database connections. */
  async drain(): Promise<void> {
    // A lazy sweep discovered just before drain is admitted in a microtask.
    if (this.discoverySweepPending) await Promise.resolve();
    await Promise.all([...this.partitions.values()].map((partition) => partition.drain()));
    await Promise.allSettled(this.dropping.values());
    if (this.closed) { for (const name of this.partitions.keys()) this.releasePersistent(name); }
  }

  /** Synchronously stop new admission on disposal, without destroying the durable partitions. */
  close(): void {
    this.closed = true;
    for (const partition of this.partitions.values()) partition.retire();
    // Community disposal is synchronous. Release its ownership after pending writes finish even if
    // the application is not performing explicit asynchronous database teardown.
    void this.drain().catch((error) => this.scope.onSweepError?.(error));
  }

  /** Stop admission synchronously, drain, then run any plaintext partition drop before erasing its sidecar. */
  dropPartition(partition: string, dropDatabase?: () => Promise<void>): Promise<void> {
    const pending = this.dropping.get(partition);
    if (pending) return pending;
    const owner = this.partitions.get(partition);
    if (dropDatabase) {
      try {
        this.claimPersistent(partition);
      } catch (error) {
        return Promise.reject(error);
      }
    }
    owner?.retire();
    const drop = (async () => {
      await owner?.drain();
      if (dropDatabase) {
        await dropDatabase();
        await updateManifest(this.scope, async (partitions) => {
          await eraseSources(this.scope, partition);
          partitions.delete(partition);
        });
      }
      this.partitions.delete(partition);
      this.releasePersistent(partition);
    })();
    this.dropping.set(partition, drop);
    void drop.finally(() => this.dropping.delete(partition)).catch(() => {});
    return drop;
  }

  /** Whether this source can still support the already bound rumor. */
  allows(author: string, rumor: Rumor): boolean {
    const cutoff = this.cutoffs.get(author);
    return cutoff === undefined || rumor.created_at <= cutoff.time;
  }

  /** Whether a legacy plaintext row could have come from a retired source. */
  ambiguous(rumor: Rumor): boolean {
    const channel = rumor.tags.find((tag) => tag[0] === "channel")?.[1];
    const epoch = rumor.tags.find((tag) => tag[0] === "epoch")?.[1];
    return channel !== undefined && epoch !== undefined &&
      rumor.created_at > (this.coordinates.get(coordinate(channel, epoch)) ?? Infinity);
  }

  /** Bound disk queries by time; generic adapters need not support multi-character tag filters. */
  earliestCutoff(channel?: string): number {
    let cutoff = this.unresolvedSince ?? Infinity;
    for (const entry of this.cutoffs.values()) {
      if (channel === undefined || entry.channelId === channel) cutoff = Math.min(cutoff, entry.time);
    }
    return cutoff;
  }
}

function coordinate(channel: string, epoch: string): string {
  return `${channel}:${epoch}`;
}

function sourceKey(scope: ChannelInputRetentionScope, partition: string, shard: string): string {
  return channelInputSourcesKey(scope.pubkey, scope.communityId, partition, shard);
}

async function eraseSources(scope: ChannelInputRetentionScope, partition: string): Promise<void> {
  for (const shard of SHARDS) await scope.storage.removeItem(sourceKey(scope, partition, shard));
}

function updateManifest(
  scope: ChannelInputRetentionScope,
  update: (partitions: Set<string>) => Promise<void>,
): Promise<void> {
  const key = channelInputSourcePartitionsKey(scope.pubkey, scope.communityId);
  const previous = manifestWrites.get(key) ?? Promise.resolve();
  const job = previous.catch(() => {}).then(async () => {
    const raw = await scope.storage.getItem(key);
    const parsed: unknown = raw === null ? [] : JSON.parse(raw);
    if (!Array.isArray(parsed) || parsed.some((value) => typeof value !== "string")) {
      throw new Error("Invalid Chat source partition index");
    }
    const partitions = new Set<string>(parsed);
    await update(partitions);
    if (!partitions.size) await scope.storage.removeItem(key);
    else await scope.storage.setItem(key, JSON.stringify([...partitions]));
  });
  manifestWrites.set(key, job);
  void job.finally(() => {
    if (manifestWrites.get(key) === job) manifestWrites.delete(key);
  }).catch(() => {});
  return job;
}

/** Forget source sidecars even when no community engine is open; call only after scoped plaintext deletion and drain. */
export function dropCommunityChannelInputSources(
  storage: NormalizedConcordStorage,
  pubkey: string,
  communityId: string,
): Promise<void> {
  const scope = { storage, pubkey, communityId };
  return updateManifest(scope, async (partitions) => {
    for (const partition of partitions) await eraseSources(scope, partition);
    partitions.clear();
  });
}

interface SourceRecord {
  authors: readonly string[];
  /** This existing legacy row may also have a source not recoverable from durable data. */
  legacy: boolean;
}

type Sources = Map<string, SourceRecord>;

class Partition {
  readonly store: ConcordRumorStore;
  private readonly expiry = new ExpirationManager<Rumor>();
  private readonly loaded = new Map<string, Sources>();
  private readonly loading = new Map<string, Promise<Sources>>();
  private readonly unpublished = new Set<string>();
  private readonly cleanupIndex = new Set<string>();
  private readonly expiryCleanup = new Set<string>();
  private explicitExpirySweep = false;
  private readonly pendingRemovals = new Set<string>();
  private registeredManifest = false;
  private tail: Promise<void> = Promise.resolve();
  private retired = false;
  private removalRevision = 0;
  private sweptRevision = -1;
  private pendingSweep?: { revision: number; job: Promise<void> };

  constructor(
    private readonly scope: ChannelInputRetentionScope,
    private readonly name: string,
    private readonly owner: ChannelInputRetention,
    private readonly db: IAsyncEventDatabase<Rumor> | undefined,
    private readonly attachedMemory: RumorStore | undefined,
  ) {
    this.store = attachedMemory ?? (db ? new RetainedAsyncRumorStore(this, db, this.expiry) : new RumorStore({
      expirationManager: this.expiry,
    }));
  }

  includes(channel: string): boolean {
    return this.name === "channels" || this.name === `channel:${channel}`;
  }

  enqueue<T>(run: () => Promise<T>): Promise<T> {
    const job = this.tail.then(run);
    this.tail = job.then(() => {}, () => {});
    return job;
  }

  async drain(): Promise<void> {
    let tail: Promise<void>;
    do {
      tail = this.tail;
      await tail;
    } while (tail !== this.tail);
  }

  retire(): void {
    this.retired = true;
  }

  private shard(id: string): Promise<Sources> {
    const key = id.slice(0, 2);
    const cached = this.loaded.get(key);
    if (cached) return Promise.resolve(cached);
    if (!this.db) {
      const sources: Sources = new Map();
      this.loaded.set(key, sources);
      return Promise.resolve(sources);
    }
    const pending = this.loading.get(key);
    if (pending) return pending;
    const read = this.scope.storage.getItem(sourceKey(this.scope, this.name, key)).then((raw) => {
      const parsed: unknown = raw === null ? [] : JSON.parse(raw);
      if (!Array.isArray(parsed)) throw new Error("Invalid Chat source index");
      const source: Sources = new Map();
      for (const row of parsed) {
        if (
          !Array.isArray(row) || row.length !== 3 || typeof row[0] !== "string" || !HEX_ID.test(row[0]) ||
          !row[0].startsWith(key) || !Array.isArray(row[1]) || !row[1].length ||
          row[1].some((author: unknown) => typeof author !== "string" || !HEX_ID.test(author)) ||
          typeof row[2] !== "boolean" || source.has(row[0])
        ) throw new Error("Invalid Chat source record");
        source.set(row[0], { authors: row[1], legacy: row[2] });
      }
      this.loaded.set(key, source);
      return source;
    });
    this.loading.set(key, read);
    void read.finally(() => this.loading.delete(key)).catch(() => {});
    return read;
  }

  private async setSources(id: string, next: SourceRecord | undefined): Promise<void> {
    const shard = await this.shard(id);
    if (this.db) {
      if (next && !this.registeredManifest) {
        await updateManifest(this.scope, async (partitions) => {
          partitions.add(this.name);
        });
        this.registeredManifest = true;
      }
      const entries = new Map(shard);
      if (next) entries.set(id, next);
      else entries.delete(id);
      const key = sourceKey(this.scope, this.name, id.slice(0, 2));
      if (entries.size) {
        await this.scope.storage.setItem(
          key,
          JSON.stringify([...entries].map(([id, record]) => [id, record.authors, record.legacy])),
        );
      } else await this.scope.storage.removeItem(key);
    }
    if (next) shard.set(id, next);
    else shard.delete(id);
  }

  private sources(rumor: Rumor): SourceRecord | undefined {
    return this.loaded.get(rumor.id.slice(0, 2))?.get(rumor.id);
  }

  private admissible(rumor: Rumor): boolean {
    const sources = this.sources(rumor);
    return sources ? sources.authors.some((author) => this.owner.allows(author, rumor)) : !this.owner.ambiguous(rumor);
  }

  visible(rumor: Rumor): boolean {
    return !this.retired && !this.unpublished.has(rumor.id) && this.admissible(rumor);
  }

  async readRows<T, R>(
    read: () => Promise<T>,
    rowsOf: (result: T) => readonly Rumor[],
    finish: (result: T) => R,
  ): Promise<R> {
    // Do not reinterpret a stale row as legacy if its provenance was removed while hydrating.
    for (;;) {
      const revision = this.removalRevision;
      const result = await read();
      await this.load(rowsOf(result));
      if (revision === this.removalRevision) return finish(result);
    }
  }

  async load(rumors: readonly Rumor[]): Promise<void> {
    for (const rumor of rumors) this.owner.observe(rumor);
    await Promise.all([...new Set(rumors.filter((rumor) => HEX_ID.test(rumor.id)).map((rumor) => rumor.id.slice(0, 2)))]
      .map((shard) => this.shard(shard)));
  }

  private tracksExpiry(rumor: Rumor): boolean {
    const expiration = getExpirationTimestamp(rumor);
    return !this.store.keepExpired && rumor.kind !== 5 && expiration !== undefined;
  }

  private expired(rumor: Rumor): boolean {
    return isRumorExpired(rumor) ||
      (this.tracksExpiry(rumor) && (getExpirationTimestamp(rumor) || Infinity) <= unixNow());
  }

  async retain(rumor: Rumor, author?: string, accepted?: () => void, recheckWriter?: () => boolean): Promise<boolean> {
    this.owner.observe(rumor);
    const writerAllows = () => recheckWriter?.() ?? true;
    if (
      this.retired || !writerAllows() || (author ? !this.owner.allows(author, rumor) : this.owner.ambiguous(rumor)) ||
      isRumorExpired(rumor) || !HEX_ID.test(rumor.id) || this.store.verifyEvent?.(rumor) === false
    ) return false;
    // The SDK rounds its clock. A still-live Edit in its final half-second can supply a Pin seal
    // even when the SDK refuses to retain the plaintext (CORD-08 §3, D-21).
    if (this.expired(rumor)) {
      accepted?.();
      return false;
    }
    const versions = !this.store.keepOldVersions && isReplaceable(rumor.kind)
      ? await this.store.getReplaceableHistory(rumor.kind, rumor.pubkey, getReplaceableIdentifier(rumor))
      : undefined;
    if (versions?.some((old) => newer(old, rumor))) return false;
    const previous = this.db ? await this.db.getEvent(rumor.id) : this.store.memory.getEvent(rumor.id);
    if (author) {
      const before = (await this.shard(rumor.id)).get(rumor.id);
      if (this.retired || !writerAllows() || !this.owner.allows(author, rumor)) return false;
      if (!previous || !this.admissible(rumor)) this.unpublished.add(rumor.id);
      if (!before?.authors.includes(author)) {
        await this.setSources(rumor.id, {
          authors: [...before?.authors ?? [], author],
          legacy: before?.legacy ?? !!previous,
        });
      }
    }
    if (!writerAllows() || !this.visibleAtCommit(rumor)) return false;
    if (!previous) this.unpublished.add(rumor.id);
    let persisted = previous ?? rumor;
    if (this.db && !previous) {
      // Never call AsyncRumorStore.add here: it inserts into memory before awaiting database.add.
      persisted = await this.db.add(rumor);
      if (persisted.id !== rumor.id || this.store.verifyEvent?.(persisted) === false) {
        throw new Error("Chat database returned a different rumor");
      }
    }
    if (!writerAllows() || !this.visibleAtCommit(rumor)) {
      if (!this.retired && this.db) {
        if (this.expired(rumor) || (!writerAllows() && !previous)) await this.remove(rumor.id);
        else await this.reconcile(rumor);
      }
      return false;
    }
    // If the incoming source retired during a duplicate write, the row can still have another valid source.
    if (!author || this.owner.allows(author, rumor)) accepted?.();
    if (!writerAllows() || !this.visibleAtCommit(rumor)) return false;
    this.unpublished.delete(rumor.id);
    this.pendingRemovals.delete(rumor.id);
    this.cleanupIndex.delete(rumor.id);
    const canonical = this.attachedMemory && rumor.kind !== 5
      ? this.attachedMemory.add(rumor)
      : exposeChannelInput(this.store, persisted, rumor);
    if (!canonical) return false;
    if (!this.attachedMemory && this.tracksExpiry(canonical)) this.expiry.track(canonical);
    for (const old of versions ?? []) {
      if (old.id !== rumor.id && newer(rumor, old)) {
        await this.remove(old.id);
      }
    }
    return !author || this.owner.allows(author, rumor);
  }

  private visibleAtCommit(rumor: Rumor): boolean {
    return !this.retired && this.admissible(rumor) && !this.expired(rumor);
  }

  /** Cache a durable row atomically with its final cutoff check, without emitting a new insert. */
  cache(rumor: Rumor): Rumor | undefined {
    if (isRumorExpired(rumor)) {
      if (!this.retired && this.db && !this.explicitExpirySweep && !this.expiryCleanup.has(rumor.id)) {
        this.expiryCleanup.add(rumor.id);
        void this.enqueue(() => this.remove(rumor.id)).catch((error) => this.scope.onSweepError?.(error))
          .finally(() => this.expiryCleanup.delete(rumor.id));
      }
      return;
    }
    if (!this.visible(rumor)) return;
    const canonical = this.store.memory.add(rumor);
    if (Reflect.get(canonical, EventStoreSymbol) !== this.store) {
      Object.defineProperty(canonical, EventStoreSymbol, { value: this.store, configurable: true, writable: true });
      if (this.tracksExpiry(canonical)) this.expiry.track(canonical);
    }
    return canonical;
  }

  /** Enumerate through the raw adapter without exposing expired Chat to store reads or causing duplicate deletes. */
  expiryCandidates(): Promise<Rumor[]> {
    this.explicitExpirySweep = true;
    return this.db!.getTimeline([{}]);
  }

  async update(rumor: Rumor): Promise<void> {
    if (!this.db || this.retired || this.store.verifyEvent?.(rumor) === false) return;
    const existing = await this.db.getEvent(rumor.id);
    if (!existing) return; // update is never an alternate route for inserting plaintext
    await this.load([existing]);
    if (!this.visible(existing) || this.expired(existing)) return;
    const persisted = await this.db.add(rumor);
    if (persisted.id !== rumor.id || this.store.verifyEvent?.(persisted) === false) {
      throw new Error("Chat database returned a different rumor");
    }
    if (!this.visible(persisted) || this.expired(persisted)) return;
    const canonical = this.cache(persisted);
    if (!canonical) return;
    EventStore.copySymbolsToDuplicateEvent(rumor, canonical);
    this.db.update?.(canonical);
    this.store.update$.next(canonical);
  }

  private unexpose(id: string): void {
    if (this.store instanceof RumorStore) {
      this.store.remove(id);
      return;
    }
    const instance = this.store.memory.getEvent(id);
    if (!instance) return;
    this.expiry.forget(id);
    this.store.memory.remove(id);
    Reflect.deleteProperty(instance, EventStoreSymbol);
    this.store.remove$.next(instance);
  }

  fence(removed: [ConcordRumorStore, Rumor][]): void {
    const since = this.sweepSince();
    if (!Number.isFinite(since)) return;
    for (const rumor of this.store.memory.getByFilters({ since })) {
      if (this.admissible(rumor)) continue;
      this.expiry.forget(rumor.id);
      // Both managed memory and attached RumorStores use memory as their database. Do not
      // call SDK remove here: it would notify observers before the authority fence finishes.
      // An attached store's host-owned expiry tracker can harmlessly forget this ID on expiry.
      this.store.memory.remove(rumor.id);
      Reflect.deleteProperty(rumor, EventStoreSymbol);
      removed.push([this.store, rumor]);
    }
  }

  private async reconcile(rumor: Rumor): Promise<void> {
    const sources = this.sources(rumor);
    // Legacy rows without provenance stay on disk, quarantined by reads until a verified wrap resolves them.
    if (!sources || sources.legacy || this.admissible(rumor)) return;
    await this.remove(rumor.id);
  }

  async remove(id: string, admitted?: () => void): Promise<boolean> {
    if (this.retired) return false;
    const existed = this.store.memory.hasEvent(id);
    this.unpublished.add(id);
    this.pendingRemovals.add(id);
    this.removalRevision++;
    this.unexpose(id);
    admitted?.();
    const removed = await this.db?.remove(id) ?? existed;
    // Keep the rejected provenance until the row really is gone. Do not turn tombstoned rows into legacy rows.
    this.cleanupIndex.add(id);
    await this.finishRemoval(id);
    return removed;
  }

  private async finishRemoval(id: string): Promise<void> {
    if ((await this.shard(id)).has(id)) {
      await this.setSources(id, undefined);
    }
    this.cleanupIndex.delete(id);
    this.unpublished.delete(id);
    this.pendingRemovals.delete(id);
    this.removalRevision++;
  }

  async retryRemovalIndexes(): Promise<void> {
    for (const id of this.cleanupIndex) await this.finishRemoval(id);
  }

  mayRemove(rumor: Rumor): boolean {
    return this.visible(rumor) || (!this.retired && this.pendingRemovals.has(rumor.id));
  }

  sweep(revision: number): Promise<void> {
    if (revision <= this.sweptRevision) return Promise.resolve();
    if (this.pendingSweep && revision <= this.pendingSweep.revision) return this.pendingSweep.job;
    const job = this.enqueue(async () => {
      const since = this.sweepSince();
      if (this.retired || !this.db) return;
      await this.retryRemovalIndexes();
      if (!Number.isFinite(since)) {
        this.sweptRevision = revision;
        return;
      }
      const rows = (await this.db.getByFilters({ since })).filter((rumor) => {
        this.owner.observe(rumor);
        return this.owner.ambiguous(rumor);
      });
      await this.load(rows);
      for (const rumor of rows) await this.reconcile(rumor);
      this.sweptRevision = revision;
    });
    this.pendingSweep = { revision, job };
    void job.finally(() => {
      if (this.pendingSweep?.job === job) this.pendingSweep = undefined;
    }).catch(() => {});
    return job;
  }

  private sweepSince(): number {
    return this.owner.earliestCutoff(
      this.name.startsWith("channel:") ? this.name.slice("channel:".length) : undefined,
    ) +
      1;
  }
}

function newer(left: Rumor, right: Rumor): boolean {
  return left.created_at > right.created_at || (left.created_at === right.created_at && left.id < right.id);
}

type Pointer = string | EventPointer | AddressPointer | AddressPointerWithoutD;

// The SDK's async default reads remap database results into memory after an await, and its async default add
// publishes to memory before the durable write. Final admission here is synchronous with canonicalization instead.
class RetainedAsyncRumorStore extends AsyncRumorStore {
  constructor(
    private readonly partition: Partition,
    database: IAsyncEventDatabase<Rumor>,
    expiry: ExpirationManager<Rumor>,
  ) {
    super({ database, expirationManager: expiry });
  }

  override async add(event: Rumor): Promise<Rumor | null> {
    // An app-inserted rumor is not verified wrap provenance. It cannot resolve quarantine.
    return await this.partition.enqueue(() => this.partition.retain(event))
      ? this.memory.getEvent(event.id) ?? event
      : null;
  }

  override remove(event: string | Rumor): Promise<boolean> {
    const id = typeof event === "string" ? event : event.id;
    return this.partition.enqueue(() => this.partition.remove(id));
  }

  override update(event: Rumor): Promise<void> {
    return this.partition.enqueue(() => this.partition.update(event));
  }

  override async removeByFilters(filters: Filter | Filter[]): Promise<number> {
    return await this.partition.enqueue(async () => {
      await this.partition.retryRemovalIndexes();
      const events = await this.query(filters, false, true);
      let removed = 0;
      for (const event of events) if (await this.partition.remove(event.id)) removed++;
      return removed;
    });
  }

  override async getEvent(pointer: Pointer): Promise<Rumor | undefined> {
    if (typeof pointer !== "string" && !isEventPointer(pointer)) {
      return this.getReplaceable(pointer.kind, pointer.pubkey, pointer.identifier);
    }
    const id = typeof pointer === "string" ? pointer : pointer.id;
    return this.partition.readRows(
      async () => this.memory.getEvent(id) ?? await this.database.getEvent(id),
      (row) => row ? [row] : [],
      (row) => row && this.partition.cache(row),
    );
  }

  override async hasEvent(pointer: Pointer): Promise<boolean> {
    return !!await this.getEvent(pointer);
  }

  override async getReplaceableHistory(kind: number, pubkey: string, d?: string): Promise<Rumor[] | undefined> {
    return this.partition.readRows(
      () => this.database.getReplaceableHistory(kind, pubkey, d),
      (rows) => rows ?? [],
      (rows) => {
        const visible = rows?.flatMap((row) => this.partition.cache(row) ?? []);
        return visible?.length ? visible : undefined;
      },
    );
  }

  override async getReplaceable(kind: number, pubkey: string, d?: string): Promise<Rumor | undefined> {
    return (await this.getReplaceableHistory(kind, pubkey, d))?.find((row) => this.partition.visible(row));
  }

  override async hasReplaceable(kind: number, pubkey: string, d?: string): Promise<boolean> {
    return !!await this.getReplaceable(kind, pubkey, d);
  }

  override getByFilters(filters: Filter | Filter[]): Promise<Rumor[]> {
    return this.query(filters, false);
  }

  override getTimeline(filters: Filter | Filter[]): Promise<Rumor[]> {
    return this.query(filters, true);
  }

  expiryCandidates(): Promise<Rumor[]> {
    return this.partition.expiryCandidates();
  }

  override async getSyncPairs(filters: Filter | Filter[]): Promise<SyncPair[]> {
    return (await this.query(filters, false)).filter((row) => this.partition.visible(row) && !isRumorExpired(row))
      .map(({ id, created_at }) => ({ id, created_at }));
  }

  private query(filters: Filter | Filter[], timeline: boolean, removal = false): Promise<Rumor[]> {
    const list = Array.isArray(filters) ? filters : [filters];
    const read = (filter: Filter) => timeline ? this.database.getTimeline(filter) : this.database.getByFilters(filter);
    const counts = (row: Rumor) =>
      removal ? this.partition.mayRemove(row) : !isRumorExpired(row) && this.partition.visible(row);
    // Visibility is decided after the read, so a limited filter widens its database limit until enough rows count.
    const limited = async (filter: Filter, limit: number): Promise<Rumor[]> => {
      if (limit === 0) return [];
      for (let window = Math.max(limit, 16);; window *= 4) {
        const rows = await read({ ...filter, limit: window });
        if (rows.length < window) return rows;
        await this.partition.load(rows);
        if (rows.filter(counts).length >= limit) return rows;
      }
    };
    return this.partition.readRows(
      () =>
        Promise.all(
          list.map(({ limit, ...filter }) =>
            limit === undefined || !Number.isSafeInteger(limit) || limit < 0 ? read(filter) : limited(filter, limit)
          ),
        ),
      (groups) => groups.flat(),
      (groups) => this.select(groups, list, timeline, removal),
    );
  }

  private select(groups: Rumor[][], list: Filter[], timeline: boolean, removal: boolean): Rumor[] {
    const found = new Map<string, Rumor>();
    for (const [index, rows] of groups.entries()) {
      const limit = list[index].limit ?? Infinity;
      let count = 0;
      for (const row of rows) {
        if (count >= limit) break;
        const canonical = removal ? (this.partition.mayRemove(row) ? row : undefined) : this.partition.cache(row);
        if (!canonical) continue;
        found.set(row.id, canonical);
        count++;
      }
    }
    const rows = [...found.values()];
    return timeline ? rows.sort((a, b) => b.created_at - a.created_at) : rows;
  }
}

/** Chat expiration has its own purge and count; it must enumerate disk even when consumer reads hide an expired row. */
export function channelInputsForExpiry(store: ConcordRumorStore): Rumor[] | Promise<Rumor[]> {
  return store instanceof RetainedAsyncRumorStore ? store.expiryCandidates() : store.getTimeline([{}]);
}
