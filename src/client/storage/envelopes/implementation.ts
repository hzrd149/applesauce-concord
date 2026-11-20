import type { Rumor } from "applesauce-core/helpers/event";
import type { Observable } from "rxjs";
import {
  type Backend,
  compareKey,
  type EnvelopeRow,
  type Key,
  type LifecycleRow,
  type Transaction,
} from "./backend.ts";
import {
  attachHeld,
  authorHeld,
  channelHeld,
  detachHeld,
  detachPartitionHolds,
  farthestHeld,
  largestHeld,
  retentionSavepoint,
  totalHeldBytes,
} from "./budget.ts";
import {
  type CommunityStorageState,
  type ConcordEnvelopeDatabase,
  type Envelope,
  type EnvelopeChange,
  type EnvelopeCheckpointCompare,
  EnvelopeConflictError,
  type EnvelopeDatabaseIdentity,
  type EnvelopeFilters,
  type EnvelopeGroup,
  EnvelopePageBudgetError,
  type EnvelopeProjection,
  type EnvelopeQuery,
  type EnvelopeScope,
  type EnvelopeSource,
  type HeldTotals,
  type LatestRumor,
  type Page,
  type PageResult,
  type PartitionLease,
  type PartitionState,
  type RetentionTransition,
  StalePartitionLeaseError,
  type StoredEnvelope,
  type TakeBackRecord,
  type TakeBackUpdate,
  type TransitionResult,
} from "./database.ts";
import { publicSource, sourceKey, wireEvent } from "./evidence.ts";
import {
  binding,
  checkBatch,
  checkIds,
  cursor,
  envelopeWriteBytes,
  filterList,
  hasHeldSource,
  matchesEnvelope,
  matchesRumor,
  matchesScope,
  MAX_VALUE_BYTES,
  pageStart,
  SCAN_BUDGET,
  valueBytes,
} from "./query.ts";

const ROOT = "";
const pending: EnvelopeProjection = { disposition: "pending", judgmentRevision: 0 };
const communityMaxBytes = 16 * 1024 * 1024;
const channelMaxBytes = 4 * 1024 * 1024;
const channelMaxCount = 500;
const authorMaxCount = 50;

class Capacity extends Error {}

/** A seek is safe only if the tag pair is necessary in every active OR branch. */
function commonTagSeek(filters: ReturnType<typeof filterList>): [string, string] | undefined {
  const candidates = filters.map((filter) => {
    const pairs = new Map<string, [string, string]>();
    for (const [key, values] of Object.entries(filter)) {
      if ((key[0] !== "#" && key[0] !== "&") || key.length < 2 || !Array.isArray(values)) continue;
      const name = key.slice(1);
      const strings = values.filter((value): value is string => typeof value === "string");
      if (key[0] === "&") {
        for (const value of strings) pairs.set(JSON.stringify([name, value]), [name, value]);
      } else {
        const required = Reflect.get(filter, `&${name}`) as string[] | undefined;
        const alternatives = [...new Set(strings)].filter((value) => !required?.includes(value));
        const [value] = alternatives;
        if (alternatives.length === 1) pairs.set(JSON.stringify([name, value]), [name, value]);
      }
    }
    return pairs;
  });
  const common = [...candidates[0]].filter(([key]) => candidates.every((pairs) => pairs.has(key))).map(([, pair]) =>
    pair
  );
  // Exact targets are typically more selective than their channel.
  return common.find(([name]) => name === "e") ?? common.find(([name]) => name !== "channel") ?? common[0];
}

function protocolBoundary(scope: EnvelopeScope): Key | undefined {
  if (!scope.beforeProtocol) return undefined;
  const { ms, id } = scope.beforeProtocol;
  if (scope.order !== "protocol" || !Number.isSafeInteger(ms) || !id || id.length > 512) {
    throw new TypeError("A protocol boundary requires protocol order, an integer millisecond, and a rumor ID");
  }
  return [-ms, id];
}

function checkEnvelopeBatch(values: readonly Envelope[]): void {
  checkBatch(values);
  let bytes = 0;
  for (const value of values) bytes += envelopeWriteBytes(value);
  if (bytes > MAX_VALUE_BYTES) throw new RangeError("Envelope batch exceeds derived index budget");
}

function partitionName(name: string): void {
  if (!name || name.length > 512) throw new TypeError("Invalid envelope partition name");
}

function publicState({ partition, generation, revision, state }: LifecycleRow): PartitionState {
  return { partition, generation, revision, state };
}

function newLifecycle(partition: string, revision = 0): LifecycleRow {
  return { partition, generation: crypto.randomUUID(), state: "open", revision, obligationRevision: 0 };
}

async function root(tx: Transaction): Promise<LifecycleRow | undefined> {
  return await tx.get("lifecycle", [ROOT]);
}

async function checked(
  tx: Transaction,
  scope: Pick<EnvelopeScope, "partition" | "generation" | "communityGeneration" | "source" | "sources">,
): Promise<LifecycleRow | undefined> {
  partitionName(scope.partition);
  if (scope.source !== undefined && scope.sources !== undefined) {
    throw new RangeError("Envelope scope cannot combine source with sources");
  }
  const [global, state] = await Promise.all([root(tx), tx.get("lifecycle", [scope.partition])]);
  checkCommunity(global, scope.communityGeneration);
  if (
    global?.state !== "open" || state?.state !== "open" ||
    state.communityGeneration !== global.generation
  ) {
    if (scope.generation !== undefined) throw new StalePartitionLeaseError();
    return undefined;
  }
  if (scope.generation !== undefined && state.generation !== scope.generation) throw new StalePartitionLeaseError();
  return state;
}

function checkCommunity(global: LifecycleRow | undefined, generation?: string): void {
  if (generation !== undefined && (global?.state !== "open" || global.generation !== generation)) {
    throw new StalePartitionLeaseError();
  }
}

async function own(tx: Transaction, lease: PartitionLease): Promise<LifecycleRow> {
  if (!lease.generation) throw new StalePartitionLeaseError();
  return (await checked(tx, lease))!;
}

async function bump(tx: Transaction, state: LifecycleRow, obligations = false): Promise<void> {
  if (obligations) state.obligationRevision++;
  else state.revision++;
  await tx.put("lifecycle", state);
}

function union<T>(left: readonly T[], right: readonly T[], key: (item: T) => string): T[] {
  const values = new Map(left.map((item) => [key(item), item]));
  for (const value of right) if (!values.has(key(value))) values.set(key(value), value);
  return [...values.values()];
}

function mergeSources(left: readonly EnvelopeSource[], right: readonly EnvelopeSource[]): EnvelopeSource[] {
  const values = new Map(left.map((item) => [sourceKey(item), item]));
  for (const source of right) {
    const key = sourceKey(source);
    const old = values.get(key);
    if (!old || (source.beforeMs !== undefined && source.beforeMs < (old.beforeMs ?? Infinity))) {
      values.set(key, source);
    }
  }
  return [...values.values()];
}

function sourceHints(sources: readonly EnvelopeSource[]): readonly string[] | undefined {
  if (sources.length > 32) return undefined;
  const keys = sources.map(sourceKey);
  return valueBytes(keys) <= 4096 ? keys : undefined;
}

function scopeKey(scope: Omit<EnvelopeScope, "partition">): string {
  return JSON.stringify([
    scope.planeType,
    scope.channelId,
    scope.epoch,
    scope.disposition,
    scope.hasHeldSource,
    scope.source && sourceKey(scope.source),
  ]);
}

function scopeKeys(value: StoredEnvelope): Key[] {
  const parts = [
    value.plane.type,
    value.plane.channelId,
    value.plane.epoch,
    value.projection.disposition,
    hasHeldSource(value),
  ];
  const base: unknown[][] = [[]];
  for (const part of parts) {
    const prior = base.splice(0);
    for (const fields of prior) {
      base.push([...fields, null]);
      if (part !== undefined) base.push([...fields, part]);
    }
  }
  const scopes: Key[] = [];
  for (const fields of base) {
    scopes.push([value.partition, value.rumorId, JSON.stringify([...fields, null]), value.wrapId]);
    for (const source of value.sources) {
      scopes.push([value.partition, value.rumorId, JSON.stringify([...fields, sourceKey(source)]), value.wrapId]);
    }
  }
  return scopes;
}

function rowOf(value: StoredEnvelope, addedRevision: number): EnvelopeRow {
  const p = value.partition, id = value.wrapId, w = -value.wrapCreatedAt, ms = -value.ms;
  const channel = value.plane.channelId ?? "", disposition = value.projection.disposition;
  return {
    partition: p,
    id,
    rumorId: value.rumorId,
    addedRevision,
    added: [p, addedRevision, id],
    addedChannel: [p, channel, addedRevision, id],
    value,
    order: [p, w, id],
    chronological: [p, ms, value.rumorId, id],
    relation: [p, value.rumorId, w, id],
    address: [p, value.wrapAddress, w, id],
    plane: [p, value.plane.type, channel, value.plane.epoch ?? -1, w, id],
    planeOrder: [p, value.plane.type, w, id],
    channelOrder: [p, channel, w, id],
    channel: [p, channel, disposition, w, id],
    author: [p, channel, disposition, value.author, w, id],
    disposition: [p, disposition, w, id],
    judgment: [p, value.projection.judgmentRevision, w, id],
    expiry: value.expiresAt === undefined ? undefined : [p, value.expiresAt, w, id],
    held: disposition === "held" ? [p, channel, value.author, ms, value.rumorId, id] : undefined,
    heldSourceOrder: [p, Number(hasHeldSource(value)), w, id],
    heldSourceChannelOrder: [p, Number(hasHeldSource(value)), channel, w, id],
    scopes: scopeKeys(value),
    sources: value.sources.map((source) => [p, sourceKey(source), w, id]),
  };
}

function validateProjection(projection: EnvelopeProjection): EnvelopeProjection {
  const { disposition, judgmentRevision, admittedHistory, silent, sourceAdmissions } = projection;
  if (
    !["pending", "history", "held", "hidden"].includes(disposition) ||
    !Number.isSafeInteger(judgmentRevision) || judgmentRevision < 0
  ) throw new TypeError("Invalid envelope judgment");
  if (
    sourceAdmissions && (
      sourceAdmissions.length > 128 ||
      new Set(sourceAdmissions.map(({ sourceKey }) => sourceKey)).size !== sourceAdmissions.length ||
      sourceAdmissions.some((source) =>
        !["pending", "history", "held", "hidden"].includes(source.disposition) ||
        (source.effectOnly !== undefined && source.effectOnly !== "pin-self-scrub")
      )
    )
  ) throw new TypeError("Invalid per-source admissions");
  return {
    disposition,
    judgmentRevision,
    admittedHistory,
    silent,
    sourceAdmissions: sourceAdmissions?.map(
      ({ sourceKey, disposition, admittedHistory, silent, admissionPolicy, effectOnly }) => ({
        sourceKey,
        disposition,
        admittedHistory,
        silent,
        admissionPolicy,
        effectOnly,
      }),
    ),
  };
}

async function insert(
  tx: Transaction,
  input: Envelope,
  partition: string,
  addedRevision: number,
): Promise<EnvelopeChange | undefined> {
  const {
    wrapKind,
    wrapId,
    wrapAddress,
    wrapCreatedAt,
    rumorId,
    sealKind,
    author,
    ms,
    expiresAt,
    receivedAt,
    size,
  } = input;
  if (
    input.partition !== partition || wrapKind !== 1059 || input.wrap.kind !== 1059 || wrapId !== input.wrap.id ||
    wrapAddress !== input.wrap.pubkey || wrapCreatedAt !== input.wrap.created_at || rumorId !== input.rumor.id ||
    sealKind !== input.seal.kind || author !== input.seal.pubkey || !wrapId || !rumorId ||
    ![wrapCreatedAt, input.rumor.created_at, ms, receivedAt, size, expiresAt ?? 0].every(Number.isSafeInteger) ||
    size <= 0
  ) throw new TypeError("Invalid durable envelope");
  const sources = mergeSources([], input.sources.map(publicSource));
  const relayKey = ({ type, url }: Envelope["relays"][number]): string => JSON.stringify([type, url]);
  const relays = union([], input.relays.map(({ type, url }) => ({ type, url })), relayKey);
  const existing = await tx.get("envelopes", [partition, wrapId]);
  if (existing) {
    const value = existing.value;
    if (value.rumorId !== rumorId || value.seal.id !== input.seal.id) {
      throw new TypeError("Conflicting immutable envelope");
    }
    const mergedSources = mergeSources(value.sources, sources);
    const mergedRelays = union(value.relays, relays, relayKey);
    const sourcesChanged = mergedSources.length !== value.sources.length ||
      mergedSources.some((source, index) => source !== value.sources[index]);
    if (!sourcesChanged && mergedRelays.length === value.relays.length) return;
    if (mergedSources.length > 128 || valueBytes(mergedSources) + valueBytes(mergedRelays) > 128 * 1024) {
      throw new RangeError("Envelope observations exceed storage budget");
    }
    await tx.put(
      "envelopes",
      rowOf({
        ...value,
        sources: mergedSources,
        relays: mergedRelays,
        sourceRevision: value.sourceRevision + Number(sourcesChanged),
      }, existing.addedRevision),
    );
    return {
      partition,
      type: "updated",
      wrapIds: [wrapId],
      evidenceChanged: sourcesChanged,
      sourceKeys: sourcesChanged ? sourceHints(mergedSources) : undefined,
      wrapAddress,
    };
  }
  if (sources.length > 128 || valueBytes(sources) + valueBytes(relays) > 128 * 1024) {
    throw new RangeError("Envelope observations exceed budget");
  }
  const previous = await tx.get("rumors", [partition, rumorId]);
  const { pubkey, kind, created_at, content, tags } = input.rumor;
  const rumor: Rumor = previous?.value ??
    { id: rumorId, pubkey, kind, created_at, content, tags: tags.map((tag) => [...tag]) };
  if (!previous) {
    const pairs = [...new Map(
      tags.filter((tag) => tag.length >= 2).map(([name, value]): [string, [string, string]] => [
        JSON.stringify([name, value]),
        [name, value],
      ]),
    ).values()];
    await tx.put("rumors", {
      partition,
      id: rumorId,
      addedRevision,
      order: [partition, -created_at, rumorId],
      chronological: [partition, -ms, rumorId],
      author: [partition, pubkey, -created_at, rumorId],
      kind: [partition, kind, -created_at, rumorId],
      tags: pairs.map(([name, value]) => [partition, name, value, -created_at, rumorId]),
      chronologicalTags: pairs.map(([name, value]) => [partition, name, value, -ms, rumorId]),
      value: rumor,
    });
  }
  const { type, channelId, epoch, writerEpoch, readAddress } = input.plane;
  const read = input.readSource;
  const wrap = wireEvent(input.wrap);
  const seal = wireEvent(input.seal);
  await tx.put("relations", { partition, rumorId, wrapId });
  await tx.put(
    "envelopes",
    rowOf({
      partition,
      wrap,
      seal,
      rumor,
      wrapKind,
      wrapId,
      wrapAddress,
      wrapCreatedAt,
      rumorId,
      sealKind,
      author,
      ms,
      expiresAt,
      receivedAt,
      size: Math.max(size, valueBytes(wrap)),
      plane: { type, channelId, epoch, writerEpoch, readAddress },
      readSource: read ? { address: read.address, epoch: read.epoch, beforeMs: read.beforeMs } : undefined,
      sources,
      relays,
      projection: pending,
      sourceRevision: 0,
    }, addedRevision),
  );
  return {
    partition,
    type: "inserted",
    wrapIds: [wrapId],
    evidenceChanged: true,
    sourceKeys: sourceHints(sources),
    wrapAddress,
  };
}

async function removeOne(tx: Transaction, partition: string, id: string): Promise<boolean> {
  const row = await tx.get("envelopes", [partition, id]);
  if (!row) return false;
  if (row.value.projection.disposition === "held") await detachHeld(tx, partition, id);
  await tx.delete("envelopes", [partition, id]);
  await tx.delete("relations", [partition, row.rumorId, id]);
  if (await hasIndex(tx, "relations", "", [partition, row.rumorId])) return true;
  await tx.delete("rumors", [partition, row.rumorId]);
  return true;
}

async function eraseBatch(tx: Transaction, partition: string): Promise<boolean> {
  let remaining = 64;
  for (const table of ["envelopes", "rumors", "relations", "takeBack", "checkpoints"] as const) {
    for await (const { row, key } of tx.scan(table, "", [partition])) {
      if (table === "envelopes" && (row as EnvelopeRow).value.projection.disposition === "held") {
        await detachHeld(tx, partition, (row as EnvelopeRow).id);
      }
      await tx.delete(table, key);
      if (--remaining === 0) return false;
    }
  }
  return true;
}

async function hasScopedRumor(tx: Transaction, scope: EnvelopeScope, id: string): Promise<boolean> {
  if (scope.sources) {
    for (const source of scope.sources) {
      if (await hasIndex(tx, "envelopes", "scopes", [scope.partition, id, scopeKey({ ...scope, source })])) return true;
    }
    return false;
  }
  if (
    scope.planeType === undefined && scope.channelId === undefined && scope.epoch === undefined &&
    scope.source === undefined && scope.sources === undefined &&
    scope.disposition === undefined && scope.hasHeldSource === undefined
  ) return true;
  return await hasIndex(tx, "envelopes", "scopes", [scope.partition, id, scopeKey(scope)]);
}

async function hasIndex(tx: Transaction, table: "envelopes" | "relations", index: string, key: Key): Promise<boolean> {
  if (tx.exists) return await tx.exists(table, index, key);
  if (tx.count) return (await tx.count(table, index, key)) > 0;
  for await (const _ of tx.scan(table, index, key)) return true;
  return false;
}

async function collect<T, R>(
  input: AsyncIterable<{ key: Key; row: T }>,
  project: (row: T, key: Key) => R | undefined | Promise<R | undefined>,
  page: Page,
  query: string,
  revision: number,
  state?: unknown,
  baseline = revision,
  finished?: () => boolean,
  after?: Key,
): Promise<PageResult<R>> {
  const rows: R[] = [];
  let steps = 0;
  let bytes = 0;
  let last = after;
  const max = page.maxBytes ?? MAX_VALUE_BYTES;
  for await (const { key, row } of input) {
    const size = valueBytes(row);
    if (bytes + size > max) {
      if (steps === 0) throw new EnvelopePageBudgetError();
      return { rows, revision, cursor: cursor(query, baseline, last!, state), changed: revision !== baseline };
    }
    bytes += size;
    const value = await project(row, key);
    if (value !== undefined) {
      rows.push(value);
    }
    last = key;
    if (finished?.()) return { rows, revision, changed: revision !== baseline };
    if (++steps >= SCAN_BUDGET || rows.length >= page.limit || bytes >= max) {
      return { rows, revision, cursor: cursor(query, baseline, key, state), changed: revision !== baseline };
    }
  }
  return { rows, revision, changed: revision !== baseline };
}

function validateJSON(value: unknown, depth = 0): void {
  if (
    value === null || typeof value === "string" || typeof value === "boolean" ||
    (typeof value === "number" && Number.isFinite(value))
  ) return;
  if (depth < 64 && typeof value === "object" && value) {
    if (Array.isArray(value)) {
      for (const item of value) validateJSON(item, depth + 1);
      return;
    }
    const prototype = Object.getPrototypeOf(value);
    if (prototype === Object.prototype || prototype === null) {
      for (const item of Object.values(value)) validateJSON(item, depth + 1);
      return;
    }
  }
  throw new TypeError("Envelope checkpoint requires JSON data");
}

function sameCheckpoint(a: unknown, b: unknown): boolean {
  if (a === b) return true;
  if (!a || !b || typeof a !== "object" || typeof b !== "object") return false;
  if (Array.isArray(a) || Array.isArray(b)) {
    return Array.isArray(a) && Array.isArray(b) && a.length === b.length &&
      a.every((value, index) => sameCheckpoint(value, b[index]));
  }
  const left = a as Record<string, unknown>, right = b as Record<string, unknown>;
  const keys = Object.keys(left);
  return keys.length === Object.keys(right).length &&
    keys.every((key) => Object.hasOwn(right, key) && sameCheckpoint(left[key], right[key]));
}

/** Shared transactional behavior; native adapters implement indexed cursors and atomic commit only. */
export abstract class EnvelopeDatabaseBase implements ConcordEnvelopeDatabase {
  readonly changes$: Observable<EnvelopeChange>;

  /** Attach backend and owner-supplied account/community identity. */
  constructor(
    protected readonly backend: Backend,
    readonly identity: EnvelopeDatabaseIdentity | undefined = undefined,
  ) {
    this.changes$ = backend.changes$;
  }

  private async write<T>(work: (tx: Transaction, changes: EnvelopeChange[]) => Promise<T>): Promise<T> {
    const changes: EnvelopeChange[] = [];
    const result = await this.backend.run(true, (tx) => work(tx, changes));
    if (changes.length) this.backend.notify(changes);
    return result;
  }

  /** Read or create the global generation without opening a content partition. */
  communityState(): Promise<CommunityStorageState> {
    return this.backend.run(true, async (tx) => {
      let state = await root(tx);
      if (!state) {
        state = newLifecycle(ROOT);
        await tx.put("lifecycle", state);
      }
      return { generation: state.generation, state: state.state, vacant: !state.openedPartitions };
    });
  }

  /** Fence all partition admission before community erasure. */
  closeCommunity(expectedGeneration: string): Promise<void> {
    return this.write(async (tx, changes) => {
      const state = await root(tx);
      if (!state || state.generation !== expectedGeneration) throw new StalePartitionLeaseError();
      if (state.state !== "open") return;
      state.state = "closing";
      await bump(tx, state);
      changes.push({ type: "reset" });
    });
  }

  /** Open a new global generation after the cleanup coordinator confirms all surfaces are erased. */
  reopenCommunity(expectedGeneration: string): Promise<string> {
    return this.write(async (tx, changes) => {
      const state = await root(tx);
      if (!state || state.generation !== expectedGeneration || state.state !== "erased") {
        throw new StalePartitionLeaseError();
      }
      const next = newLifecycle(ROOT, state.revision + 1);
      next.openedPartitions = true;
      await tx.put("lifecycle", next);
      changes.push({ type: "reset" });
      return next.generation;
    });
  }

  /** Open a partition in the active global generation. */
  openPartition(partition: string, reopen = false, expectedCommunityGeneration?: string): Promise<PartitionLease> {
    partitionName(partition);
    return this.write(async (tx, changes) => {
      let global = await root(tx);
      if (!global) {
        global = newLifecycle(ROOT);
        await tx.put("lifecycle", global);
      }
      if (
        global.state !== "open" ||
        (expectedCommunityGeneration !== undefined && expectedCommunityGeneration !== global.generation)
      ) throw new StalePartitionLeaseError();
      const prior = await tx.get("lifecycle", [partition]);
      const sameRoot = prior?.communityGeneration === global.generation;
      if (prior && sameRoot && prior.state === "open") return { partition, generation: prior.generation };
      // Reopening the community already paid its cleanup barrier. Only a private partition
      // erased inside this same root still needs explicit reopening.
      if (prior && (prior.state !== "erased" || (sameRoot && !reopen))) throw new StalePartitionLeaseError();
      const next = newLifecycle(partition, (prior?.revision ?? 0) + 1);
      next.communityGeneration = global.generation;
      await tx.put("lifecycle", next);
      global.openedPartitions = true;
      await bump(tx, global);
      changes.push({ partition, type: "reset", evidenceChanged: prior ? undefined : false });
      return { partition, generation: next.generation };
    });
  }

  /** Inspect lifecycle even when content access is fenced. */
  partitionState(partition: string, expectedCommunityGeneration?: string): Promise<PartitionState | undefined> {
    partitionName(partition);
    return this.backend.run(false, async (tx) => {
      if (expectedCommunityGeneration !== undefined) checkCommunity(await root(tx), expectedCommunityGeneration);
      const state = await tx.get("lifecycle", [partition]);
      if (expectedCommunityGeneration !== undefined && state?.communityGeneration !== expectedCommunityGeneration) {
        return undefined;
      }
      return state && publicState(state);
    });
  }

  /** Atomically fence this exact generation. */
  closePartition(lease: PartitionLease, stillCurrent?: () => boolean): Promise<void> {
    return this.write(async (tx, changes) => {
      partitionName(lease.partition);
      const state = await tx.get("lifecycle", [lease.partition]);
      if (!state || state.generation !== lease.generation) throw new StalePartitionLeaseError();
      if (state.state !== "open") return;
      if (stillCurrent?.() === false) throw new StalePartitionLeaseError();
      state.state = "closing";
      await detachPartitionHolds(tx, lease.partition);
      await bump(tx, state);
      const global = await root(tx);
      if (global) await bump(tx, global);
      // Roll the entire fence transaction back if material changed while the
      // adapter was preparing it.
      if (stillCurrent?.() === false) throw new StalePartitionLeaseError();
      changes.push({ partition: lease.partition, type: "reset" });
    });
  }

  /** Erase a closed generation and preserve the durable fence. */
  async erasePartition(lease: PartitionLease): Promise<void> {
    while (
      !await this.write(async (tx, changes) => {
        partitionName(lease.partition);
        const state = await tx.get("lifecycle", [lease.partition]);
        if (!state || state.generation !== lease.generation || state.state === "open") {
          throw new StalePartitionLeaseError();
        }
        if (state.state === "erased") return true;
        if (!await eraseBatch(tx, lease.partition)) return false;
        state.state = "erased";
        await bump(tx, state);
        const global = await root(tx);
        if (global) await bump(tx, global);
        changes.push({ partition: lease.partition, type: "reset" });
        return true;
      })
    ) { /* The closed generation remains fenced between bounded transactions. */ }
  }

  /** Page lifecycle records including closing and erased fences. */
  partitions(page: Page, expectedCommunityGeneration?: string): Promise<PageResult<PartitionState>> {
    return this.backend.run(false, async (tx) => {
      const global = await root(tx);
      checkCommunity(global, expectedCommunityGeneration);
      const revision = global?.revision ?? 0;
      const query = binding("partitions", this.identity, expectedCommunityGeneration);
      const start = pageStart(page, query, revision);
      return await collect(
        tx.scan("lifecycle", "", [], start?.key),
        (row) =>
          row.partition && (expectedCommunityGeneration === undefined ||
              row.communityGeneration === expectedCommunityGeneration)
            ? publicState(row)
            : undefined,
        page,
        query,
        revision,
        undefined,
        start?.revision,
      );
    });
  }

  /** Persist verified evidence and observation unions in one transaction. */
  async put(envelopes: readonly Envelope[], lease: PartitionLease): Promise<void> {
    checkEnvelopeBatch(envelopes);
    const inputs = structuredClone(envelopes);
    await this.write(async (tx, changes) => {
      const state = await own(tx, lease);
      for (const input of inputs) {
        const change = await insert(tx, input, lease.partition, state.revision + 1);
        if (change) changes.push(change);
      }
      if (changes.some((change) => change.type === "inserted")) state.insertionRevision = state.revision + 1;
      if (changes.length) await bump(tx, state);
    });
  }

  /** Bounded partition-local exact wrap lookups. */
  has(wrapIds: readonly string[], scope: EnvelopeScope): Promise<ReadonlySet<string>> {
    checkIds(wrapIds);
    const ids = [...new Set(wrapIds)];
    return this.backend.run(false, async (tx) => {
      const hits = new Set<string>();
      if (!await checked(tx, scope)) return hits;
      const onlyPartition = scope.planeType === undefined && scope.channelId === undefined &&
        scope.epoch === undefined &&
        scope.disposition === undefined && scope.source === undefined && scope.sources === undefined &&
        scope.hasHeldSource === undefined;
      for (const id of ids) {
        const key = [scope.partition, id];
        if (onlyPartition && tx.exists) {
          if (await tx.exists("envelopes", "", key)) hits.add(id);
        } else {
          const row = await tx.get("envelopes", key);
          if (row && matchesScope(row.value, scope)) hits.add(id);
        }
      }
      return hits;
    });
  }

  /** Page exact envelope evidence in wrap order unless an indexed sweep order is selected. */
  envelopes(query: EnvelopeQuery, scope: EnvelopeScope, page: Page): Promise<PageResult<StoredEnvelope>> {
    if (query.wrapIds) checkIds(query.wrapIds);
    const afterRevision = query.addedAfterRevision;
    const throughRevision = query.addedThroughRevision;
    const expiresBy = query.expiresBy;
    const byExpiry = query.order === "expiry";
    for (const revision of [afterRevision, throughRevision]) {
      if (
        revision !== undefined &&
        (!Number.isSafeInteger(revision) || revision < 0 || revision === Number.MAX_SAFE_INTEGER)
      ) {
        throw new RangeError("Invalid insertion revision boundary");
      }
    }
    const byInsertion = !byExpiry && (afterRevision !== undefined || throughRevision !== undefined);
    const ids = query.wrapIds && new Set(query.wrapIds);
    const acceptedSources = scope.sources && [...new Set(scope.sources.map(sourceKey))].sort();
    const acceptedKeys = acceptedSources && new Set(acceptedSources);
    const exactWrap = !byInsertion && ids && ids.size <= 1;
    const indexedUnion = !exactWrap && !!acceptedSources && !byExpiry && !byInsertion && query.rumorId === undefined;
    const name = binding("envelopes", this.identity, scope, query);
    return this.backend.run(false, async (tx) => {
      const state = await checked(tx, scope);
      const revision = state?.revision ?? 0;
      const start = pageStart(page, name, revision);
      if (!state) return { rows: [], revision };
      const p = scope.partition;
      const [index, prefix]: [string, Key] = byExpiry
        ? ["expiry", [p]]
        : byInsertion
        ? scope.channelId === undefined ? ["added", [p]] : ["addedChannel", [p, scope.channelId]]
        : query.rumorId !== undefined
        ? ["relation", [p, query.rumorId]]
        : query.wrapAddress !== undefined
        ? ["address", [p, query.wrapAddress]]
        : scope.hasHeldSource !== undefined
        ? scope.channelId === undefined
          ? ["heldSourceOrder", [p, Number(scope.hasHeldSource)]]
          : ["heldSourceChannelOrder", [p, Number(scope.hasHeldSource), scope.channelId]]
        : scope.channelId !== undefined && scope.disposition !== undefined
        ? query.author === undefined
          ? ["channel", [p, scope.channelId, scope.disposition]]
          : ["author", [p, scope.channelId, scope.disposition, query.author]]
        : scope.source !== undefined
        ? ["sources", [p, sourceKey(scope.source)]]
        : scope.planeType !== undefined && scope.channelId !== undefined && scope.epoch !== undefined
        ? ["plane", [p, scope.planeType, scope.channelId, scope.epoch]]
        : scope.disposition !== undefined
        ? ["disposition", [p, scope.disposition]]
        : scope.channelId !== undefined
        ? ["channelOrder", [p, scope.channelId]]
        : scope.planeType !== undefined
        ? ["planeOrder", [p, scope.planeType]]
        : ["order", [p]];
      async function* exact(): AsyncGenerator<{ key: Key; row: EnvelopeRow }> {
        if (ids?.size !== 1) return;
        const row = await tx.get("envelopes", [p, ids.values().next().value!]);
        const key = row && (byExpiry ? row.expiry : row.order);
        if (row && key && (!start || compareKey(key, start.key) > 0)) yield { key, row };
      }
      const baseline = start?.revision ?? revision;
      const upper = Math.min(throughRevision ?? baseline, baseline);
      async function* scanned(): AsyncGenerator<{ key: Key; row: EnvelopeRow }> {
        if (indexedUnion && acceptedSources) {
          // One indexed cursor prefix at a time, in source-key order; emit duplicate wraps only under their
          // first matching source. The continuation includes that source prefix and cannot cross scopes.
          for (const key of acceptedSources) {
            if (start && compareKey([key], [start.key[1]!]) < 0) continue;
            const after = start?.key[1] === key ? start.key : undefined;
            yield* tx.scan("envelopes", "sources", [p, key], after);
          }
          return;
        }
        const after = start?.key ??
          (byInsertion && afterRevision !== undefined ? [...prefix, afterRevision + 1] : undefined);
        for await (const candidate of tx.scan("envelopes", index, prefix, after)) {
          if (byInsertion && candidate.row.addedRevision > upper) break;
          if (byExpiry && expiresBy !== undefined && (candidate.key[1] as number) > expiresBy) break;
          yield candidate;
        }
      }
      const result = await collect(
        exactWrap ? exact() : scanned(),
        ({ value, addedRevision }, key) =>
          addedRevision <= upper && (afterRevision === undefined || addedRevision > afterRevision) &&
            (!indexedUnion || !value.sources.some((source) => {
              const other = sourceKey(source);
              return acceptedKeys!.has(other) && other < (key[1] as string);
            })) &&
            matchesScope(value, scope) &&
            matchesEnvelope(value, query, ids)
            ? value
            : undefined,
        page,
        name,
        revision,
        undefined,
        start?.revision,
      );
      return { ...result, boundaryRevision: baseline, insertionRevision: state.insertionRevision ?? 0 };
    });
  }

  private async *matchingRumors(
    tx: Transaction,
    scope: EnvelopeScope,
    filters: ReturnType<typeof filterList>,
    after?: Key,
  ) {
    const active = filters.filter((filter) => filter.limit !== 0 && !filter.search);
    if (!active.length) return;
    const p = scope.partition;
    const only = active.length === 1 ? active[0] : undefined;
    const chosen = commonTagSeek(active);
    const protocol = scope.order === "protocol";
    const boundary = protocolBoundary(scope);
    const [index, prefix]: [string, Key] = chosen
      ? [protocol ? "chronologicalTags" : "tags", [p, ...chosen]]
      : protocol
      ? ["chronological", [p]]
      : only?.authors?.length === 1
      ? ["author", [p, only.authors[0]]]
      : only?.kinds?.length === 1
      ? ["kind", [p, only.kinds[0]]]
      : ["order", [p]];
    if (filters.length && filters.every((filter) => filter.ids)) {
      const ids = [...new Set(filters.flatMap((filter) => filter.ids!))];
      if (!ids.length) return;
      if (ids.length === 1) {
        const row = await tx.get("rumors", [p, ids[0]]);
        if (!row) return;
        const key = protocol ? row.chronological : row.order;
        if (
          (!after || compareKey(key, after) > 0) &&
          (!boundary || compareKey(key, [p, ...boundary]) > 0)
        ) yield { key, row };
        return;
      }
    }
    const until = filters.every((filter) => filter.until !== undefined)
      ? Math.max(...filters.map((filter) => filter.until!))
      : undefined;
    const since = filters.every((filter) => filter.since !== undefined)
      ? Math.min(...filters.map((filter) => filter.since!))
      : undefined;
    const bounded = !protocol;
    const lower = boundary
      ? [...prefix, ...boundary]
      : bounded && until !== undefined
      ? [...prefix, -until]
      : undefined;
    const start = lower && (!after || compareKey(after, lower) < 0) ? lower : after;
    for await (const entry of tx.scan("rumors", index, prefix, start)) {
      if (bounded && since !== undefined && entry.row.value.created_at < since) break;
      yield entry;
    }
  }

  /** Read deduplicated rumors in NIP-01 order, or the requested CORD millisecond order. */
  rumors(filters: EnvelopeFilters, scope: EnvelopeScope, page: Page): Promise<PageResult<Rumor>> {
    const list = filterList(filters);
    protocolBoundary(scope);
    const query = binding("rumors", this.identity, scope, list);
    return this.backend.run(false, async (tx) => {
      const state = await checked(tx, scope);
      const revision = state?.revision ?? 0;
      const start = pageStart(page, query, revision);
      if (!state) return { rows: [], revision };
      const counts = (start?.state ?? list.map(() => 0)) as number[];
      if (!Array.isArray(counts) || counts.length !== list.length || !counts.every(Number.isSafeInteger)) {
        throw new TypeError("Invalid rumor cursor");
      }
      return await collect(
        this.matchingRumors(tx, scope, list, start?.key),
        async ({ value, addedRevision }) => {
          if (addedRevision > (start?.revision ?? revision)) return;
          const matched = list.map((filter, index) =>
            counts[index] < (filter.limit ?? Infinity) && matchesRumor(filter, value)
          );
          if (!matched.includes(true) || !await hasScopedRumor(tx, scope, value.id)) return;
          for (let index = 0; index < matched.length; index++) if (matched[index]) counts[index]++;
          return value;
        },
        page,
        query,
        revision,
        counts,
        start?.revision,
        () => list.every((filter, index) => counts[index] >= (filter.limit ?? Infinity)),
      );
    });
  }

  /** Count the union of filtered rumors; selective native counts skip payloads, and fallback yields between batches. */
  async count(filters: EnvelopeFilters, scope: EnvelopeScope): Promise<number> {
    const list = filterList(filters);
    protocolBoundary(scope);
    const filter = list.length === 1 ? list[0] : undefined;
    if (
      filter && !scope.source && !scope.sources && scope.planeType === undefined && scope.channelId === undefined &&
      scope.epoch === undefined && scope.disposition === undefined && scope.hasHeldSource === undefined &&
      scope.beforeProtocol === undefined
    ) {
      const p = scope.partition;
      const restrictions = Object.entries(filter).filter(([key, value]) => key !== "limit" && value !== undefined);
      let selector: [string, Key] | undefined;
      if (!restrictions.length) selector = ["", [p]];
      else if (restrictions.length === 1) {
        const [key, values] = restrictions[0];
        if (Array.isArray(values) && values.length === 1) {
          if (key === "authors" && typeof values[0] === "string") selector = ["author", [p, values[0]]];
          else if (key === "kinds" && typeof values[0] === "number") selector = ["kind", [p, values[0]]];
          else if ((key.startsWith("#") || key.startsWith("&")) && key.length > 1 && typeof values[0] === "string") {
            selector = ["tags", [p, key.slice(1), values[0]]];
          }
        }
      }
      if (selector) {
        const [index, prefix] = selector;
        const fast = await this.backend.run(false, async (tx) => {
          if (!await checked(tx, scope)) return 0;
          return await tx.count?.("rumors", index, prefix);
        });
        if (fast !== undefined) return Math.min(fast, filter.limit ?? Infinity);
      }
    }
    let total = 0;
    let after: string | undefined;
    do {
      const page = await this.rumors(list, scope, { limit: 128, cursor: after });
      total += page.rows.length;
      after = page.cursor;
    } while (after);
    return total;
  }

  /** Page raw group winners; groups are sorted by key, winners by NIP-01 time and tie-break. */
  latest(
    filters: EnvelopeFilters,
    scope: EnvelopeScope,
    group: EnvelopeGroup,
    page: Page,
  ): Promise<PageResult<LatestRumor>> {
    const list = filterList(filters);
    const query = binding("latest", this.identity, scope, group, list);
    return this.backend.run(false, async (tx) => {
      const state = await checked(tx, scope);
      const revision = state?.revision ?? 0;
      const start = pageStart(page, query, revision);
      if (!state) return { rows: [], revision };
      const author = group === "author";
      const prefix = author ? [scope.partition] : [scope.partition, group.slice(1)];
      const tracker = { winner: (start?.state as { winner?: string } | undefined)?.winner };
      const rows: LatestRumor[] = [];
      let steps = 0;
      let bytes = 0;
      let last = start?.key;
      const max = page.maxBytes ?? MAX_VALUE_BYTES;
      const baseline = start?.revision ?? revision;
      for await (const { key, row } of tx.scan("rumors", author ? "author" : "tags", prefix, start?.key)) {
        const size = valueBytes(row);
        if (bytes + size > max) {
          if (!steps) throw new EnvelopePageBudgetError();
          return { rows, revision, cursor: cursor(query, baseline, last!, tracker), changed: baseline !== revision };
        }
        bytes += size;
        last = key;
        const value = key[prefix.length] as string;
        if (
          row.addedRevision <= baseline && tracker.winner !== value && list.some((filter) =>
            matchesRumor(filter, row.value)
          ) &&
          await hasScopedRumor(tx, scope, row.id)
        ) {
          rows.push({ group: value, rumor: row.value });
          tracker.winner = value;
        }
        if (++steps >= SCAN_BUDGET || rows.length >= page.limit || bytes >= max) {
          return { rows, revision, cursor: cursor(query, baseline, key, tracker), changed: baseline !== revision };
        }
      }
      return { rows, revision, changed: baseline !== revision };
    });
  }

  /** Page held accounting without materializing a whole partition. */
  held(scope: EnvelopeScope, page: Page, byAuthor = false): Promise<PageResult<HeldTotals>> {
    const query = binding("held", this.identity, scope, byAuthor);
    return this.backend.run(false, async (tx) => {
      const state = await checked(tx, scope);
      const revision = state?.revision ?? 0;
      const start = pageStart(page, query, revision);
      if (!state) return { rows: [], revision };
      const rows: HeldTotals[] = [];
      let group = start?.state as HeldTotals | undefined;
      let last = start?.key;
      let steps = 0;
      let bytes = 0;
      const max = page.maxBytes ?? MAX_VALUE_BYTES;
      const baseline = start?.revision ?? revision;
      for await (
        const { key, row } of tx.scan(
          "envelopes",
          "held",
          scope.channelId === undefined ? [scope.partition] : [scope.partition, scope.channelId],
          last,
        )
      ) {
        const size = valueBytes(row);
        if (bytes + size > max) {
          if (!steps) throw new EnvelopePageBudgetError();
          return { rows, revision, cursor: cursor(query, baseline, last!, group), changed: baseline !== revision };
        }
        bytes += size;
        const { value, addedRevision } = row;
        if (addedRevision <= baseline && matchesScope(value, scope)) {
          const channelId = value.plane.channelId!;
          const author = byAuthor ? value.author : undefined;
          if (!group || group.channelId !== channelId || group.author !== author) {
            if (group) rows.push(group);
            if (rows.length >= page.limit) {
              return { rows, revision, cursor: cursor(query, baseline, last!), changed: baseline !== revision };
            }
            group = { channelId, author, count: 0, bytes: 0 };
          }
          group.count++;
          group.bytes += value.size;
        }
        last = key;
        if (++steps >= SCAN_BUDGET || bytes >= max) {
          return { rows, revision, cursor: cursor(query, baseline, key, group), changed: baseline !== revision };
        }
      }
      if (group) rows.push(group);
      return { rows, revision, changed: baseline !== revision };
    });
  }

  /** Apply an all-or-nothing revision-conditional projection update. */
  async mark(
    wrapIds: readonly string[],
    projection: EnvelopeProjection,
    lease: PartitionLease,
    expectedRevision: number,
  ): Promise<boolean> {
    checkIds(wrapIds);
    try {
      const result = await this.transition({
        mark: [...new Set(wrapIds)].map((wrapId) => ({ wrapId, projection, expectedRevision })),
      }, lease);
      return result.status === "applied";
    } catch (error) {
      if (error instanceof EnvelopeConflictError) return false;
      throw error;
    }
  }

  /** Apply evidence, judgments, evictions and take-back updates within one transaction. */
  async transition(
    change: RetentionTransition,
    lease: PartitionLease,
    stillCurrent?: () => boolean,
  ): Promise<TransitionResult> {
    checkEnvelopeBatch(change.put ?? []);
    checkBatch(change.mark ?? []);
    checkBatch(change.takeBack ?? []);
    checkBatch(change.capacityTakeBack ?? []);
    checkBatch(change.evictionLeases ?? []);
    checkIds(change.remove ?? []);
    checkIds(change.probeHold ?? []);
    const input = structuredClone(change);
    try {
      return await this.write<TransitionResult>(async (native, changes) => {
        const savepoint = input.capacityTakeBack?.length ? retentionSavepoint(native) : undefined;
        const tx = savepoint?.transaction ?? native;
        const state = await own(tx, lease);
        try {
          if (input.probeHold?.length) {
            await this.probeHeld(native, state, input, stillCurrent);
          }
          return await this.applyTransition(tx, changes, state, input, stillCurrent);
        } catch (error) {
          if (!(error instanceof Capacity) || !savepoint) throw error;
          await savepoint.rollback();
          changes.length = 0;
          await this.updateTakeBack(native, await own(native, lease), input.capacityTakeBack);
          if (stillCurrent && !stillCurrent()) throw new EnvelopeConflictError("Retention proof changed");
          return { status: "capacity" };
        }
      });
    } catch (error) {
      if (error instanceof Capacity) return { status: "capacity" };
      throw error;
    }
  }

  private async probeHeld(
    native: Transaction,
    state: LifecycleRow,
    input: RetentionTransition,
    stillCurrent?: () => boolean,
  ): Promise<void> {
    const probe = retentionSavepoint(native);
    const updates = [];
    for (const wrapId of new Set(input.probeHold)) {
      const row = await native.get("envelopes", [state.partition, wrapId]);
      if (!row) throw new EnvelopeConflictError("Envelope hold candidate missing");
      const expected = input.mark?.find((update) => update.wrapId === wrapId);
      const judgmentRevision = expected?.expectedRevision ?? row.value.projection.judgmentRevision;
      updates.push({
        wrapId,
        expectedRevision: judgmentRevision,
        expectedSourceRevision: expected?.expectedSourceRevision,
        projection: { ...row.value.projection, disposition: "held" as const, judgmentRevision },
      });
    }
    try {
      await this.applyTransition(probe.transaction, [], { ...state }, {
        expectedPartitionRevision: input.expectedPartitionRevision,
        mark: updates,
        nowMs: input.nowMs,
        evictionLeases: input.evictionLeases,
        preserveHistoryOnOverflow: true,
      }, stillCurrent);
    } finally {
      await probe.rollback();
    }
  }

  private async applyTransition(
    tx: Transaction,
    changes: EnvelopeChange[],
    state: LifecycleRow,
    input: RetentionTransition,
    stillCurrent?: () => boolean,
  ): Promise<TransitionResult> {
    if (stillCurrent && !stillCurrent()) throw new EnvelopeConflictError("Retention proof changed");
    if (input.expectedPartitionRevision !== undefined && state.revision !== input.expectedPartitionRevision) {
      throw new EnvelopeConflictError("Envelope relation set changed");
    }
    const p = state.partition;
    for (const envelope of input.put ?? []) {
      const inserted = await insert(tx, envelope, p, state.revision + 1);
      if (inserted) changes.push(inserted);
    }
    const newHolds = new Map<string, StoredEnvelope>();
    for (const update of input.mark ?? []) {
      const row = await tx.get("envelopes", [p, update.wrapId]);
      const projection = validateProjection(update.projection);
      if (
        !row || row.value.projection.judgmentRevision !== update.expectedRevision ||
        (update.expectedSourceRevision !== undefined && row.value.sourceRevision !== update.expectedSourceRevision) ||
        projection.judgmentRevision < update.expectedRevision
      ) throw new EnvelopeConflictError("Stale envelope projection");
      projection.admittedHistory ??= row.value.projection.admittedHistory ??
        (projection.disposition === "history" || undefined);
      projection.sourceAdmissions ??= row.value.projection.sourceAdmissions;
      // An effect-only admission is evidence of how this source was originally admitted.
      // A newer visibility pass, including unban, may not turn it into ordinary content.
      const restricted = row.value.projection.sourceAdmissions?.filter(({ effectOnly }) => effectOnly !== undefined);
      if (restricted?.length && projection.sourceAdmissions) {
        const bySource = new Map(projection.sourceAdmissions.map((source) => [source.sourceKey, source]));
        for (const previous of restricted) {
          const updated = bySource.get(previous.sourceKey);
          bySource.set(previous.sourceKey, updated ? { ...updated, effectOnly: previous.effectOnly } : previous);
        }
        projection.sourceAdmissions = [...bySource.values()];
      }
      if (
        projection.sourceAdmissions?.some((admission) =>
          !row.value.sources.some((source) => sourceKey(source) === admission.sourceKey)
        )
      ) throw new EnvelopeConflictError("Unknown source admission");
      if (JSON.stringify(projection) === JSON.stringify(row.value.projection)) continue;
      const value = { ...row.value, projection };
      if (projection.disposition === "held") {
        if (!value.plane.channelId) throw new TypeError("Held envelope must have a channel");
        if (row.value.projection.disposition !== "held") {
          await attachHeld(tx, value);
          newHolds.set(row.id, value);
        }
      } else if (row.value.projection.disposition === "held") {
        await detachHeld(tx, p, row.id);
        newHolds.delete(row.id);
      }
      await tx.put("envelopes", rowOf(value, row.addedRevision));
      changes.push({ partition: p, type: "updated", wrapIds: [row.id], evidenceChanged: false });
    }
    for (const id of new Set(input.remove ?? [])) {
      if (await removeOne(tx, p, id)) changes.push({ partition: p, type: "removed", wrapIds: [id] });
      newHolds.delete(id);
    }
    const evicted = newHolds.size ? await this.evict(tx, state, input, newHolds, changes) : [];
    await this.updateTakeBack(tx, state, input.takeBack);
    if (changes.some((change) => change.type === "inserted" && change.partition === p)) {
      state.insertionRevision = state.revision + 1;
    }
    if (changes.some((change) => change.partition === p)) await bump(tx, state);
    if (stillCurrent && !stillCurrent()) throw new EnvelopeConflictError("Retention proof changed");
    return { status: "applied", evicted };
  }

  private async updateTakeBack(
    tx: Transaction,
    state: LifecycleRow,
    updates?: readonly TakeBackUpdate[],
  ): Promise<void> {
    const p = state.partition;
    for (const { id, expectedRevision, expectedRecord, record } of updates ?? []) {
      const previous = await tx.get("takeBack", [p, id]);
      if (
        (previous?.value.revision ?? null) !== expectedRevision ||
        (expectedRecord !== undefined && binding(previous?.value) !== binding(expectedRecord)) ||
        (record && (record.id !== id || !Number.isSafeInteger(record.revision) ||
          record.revision < (expectedRevision ?? 0)))
      ) throw new EnvelopeConflictError("Stale take-back obligation");
      if (record) {
        if (valueBytes(record) > 64 * 1024) throw new RangeError("Take-back record exceeds byte budget");
        const value = record.type === "wrap" ? { ...record, source: publicSource(record.source) } : record;
        await tx.put("takeBack", { partition: p, id, value });
      } else await tx.delete("takeBack", [p, id]);
    }
    if (updates?.length) await bump(tx, state, true);
  }

  private async evict(
    tx: Transaction,
    ownState: LifecycleRow,
    input: RetentionTransition,
    newHolds: ReadonlyMap<string, StoredEnvelope>,
    changes: EnvelopeChange[],
  ): Promise<{ partition: string; wrapId: string }[]> {
    // CORD-03 §1: author, channel, and then community caps; furthest date first.
    const nowMs = input.nowMs ?? Date.now();
    if (!Number.isSafeInteger(nowMs)) throw new TypeError("Invalid held judgment clock");
    const evicted: { partition: string; wrapId: string }[] = [];
    const checkedLeases = new Map<string, LifecycleRow>();
    const choose = async (channel: string, author?: string): Promise<void> => {
      const item = await farthestHeld(tx, channel, nowMs, author);
      if (!item) throw new Capacity();
      const partition = item.owner!, wrapId = item.wrapId!;
      if (partition === ownState.partition) {
        if (input.preserveHistoryOnOverflow && newHolds.has(wrapId)) throw new Capacity();
      } else if (!checkedLeases.has(partition)) {
        const lease = input.evictionLeases?.find((candidate) => candidate.partition === partition);
        if (!lease) throw new EnvelopeConflictError("Holding capacity depends on an unleased partition");
        checkedLeases.set(partition, await own(tx, lease));
      }
      await removeOne(tx, partition, wrapId);
      evicted.push({ partition, wrapId });
      changes.push({ partition, type: "removed", wrapIds: [wrapId] });
    };
    const affected = new Map<string, Set<string>>();
    for (const value of newHolds.values()) {
      const channel = value.plane.channelId!;
      let authors = affected.get(channel);
      if (!authors) affected.set(channel, authors = new Set());
      authors.add(value.author);
    }
    for (const [channel, authors] of affected) {
      for (const author of authors) {
        while (await authorHeld(tx, channel, author) > authorMaxCount) await choose(channel, author);
      }
      while (true) {
        const totals = await channelHeld(tx, channel);
        if (totals.count <= channelMaxCount && totals.bytes <= channelMaxBytes) break;
        await choose(channel);
      }
    }
    while (await totalHeldBytes(tx) > communityMaxBytes) {
      const largest = await largestHeld(tx);
      if (largest === undefined) throw new Capacity();
      await choose(largest);
    }
    for (const lifecycle of checkedLeases.values()) await bump(tx, lifecycle);
    return evicted;
  }

  /** Explicit exact removal; the last local relation also removes the rumor. */
  remove(wrapIds: readonly string[], lease: PartitionLease): Promise<number> {
    checkIds(wrapIds);
    const ids = [...new Set(wrapIds)];
    return this.write(async (tx, changes) => {
      const state = await own(tx, lease);
      const removed: string[] = [];
      for (const id of ids) if (await removeOne(tx, lease.partition, id)) removed.push(id);
      if (removed.length) {
        await bump(tx, state);
        changes.push({ partition: lease.partition, type: "removed", wrapIds: removed });
      }
      return removed.length;
    });
  }

  /** Page durable take-back scans and obligations. */
  takeBack(
    scope: EnvelopeScope,
    page: Page,
    selector: { id?: string; prefix?: string } = {},
  ): Promise<PageResult<TakeBackRecord>> {
    const query = binding("takeBack", this.identity, scope, selector);
    return this.backend.run(false, async (tx) => {
      const state = await checked(tx, scope);
      const revision = state?.obligationRevision ?? 0;
      const start = pageStart(page, query, revision);
      if (!state) return { rows: [], revision };
      if (selector.id !== undefined) {
        const row = await tx.get("takeBack", [scope.partition, selector.id]);
        if (row && valueBytes(row) > (page.maxBytes ?? MAX_VALUE_BYTES)) throw new EnvelopePageBudgetError();
        return { rows: row && row.id.startsWith(selector.prefix ?? "") ? [row.value] : [], revision };
      }
      async function* selected() {
        const prefix = selector.prefix;
        const after = start?.key ?? (prefix ? [scope.partition, prefix] : undefined);
        if (prefix && !start) {
          const first = await tx.get("takeBack", [scope.partition, prefix]);
          if (first) yield { key: [scope.partition, first.id], row: first };
        }
        for await (const row of tx.scan("takeBack", "", [scope.partition], after)) {
          if (prefix && !row.row.id.startsWith(prefix)) break;
          yield row;
        }
      }
      return await collect(
        selected(),
        ({ value }) => value,
        page,
        query,
        revision,
        undefined,
        start?.revision,
      );
    });
  }

  /** Read a partition-scoped JSON checkpoint. */
  checkpoint<T>(name: string, scope: EnvelopeScope): Promise<T | undefined> {
    return this.backend.run(false, async (tx) => {
      if (!await checked(tx, scope)) return undefined;
      return (await tx.get("checkpoints", [scope.partition, name]))?.value as T | undefined;
    });
  }

  /** Write a JSON checkpoint, or remove it by passing `undefined`. */
  setCheckpoint(
    name: string,
    value: unknown,
    lease: PartitionLease,
    compare?: EnvelopeCheckpointCompare,
  ): Promise<void> {
    if (!name || name.length > 512) throw new TypeError("Invalid envelope checkpoint name");
    if (value !== undefined) validateJSON(value);
    if (valueBytes(value) > MAX_VALUE_BYTES) throw new RangeError("Envelope checkpoint exceeds byte limit");
    const detached = structuredClone(value);
    const expected = structuredClone(compare?.expected);
    if (expected !== undefined) validateJSON(expected);
    if (valueBytes(expected) > MAX_VALUE_BYTES) {
      throw new RangeError("Envelope checkpoint comparison exceeds byte limit");
    }
    const stillCurrent = compare?.stillCurrent;
    return this.backend.run(true, async (tx) => {
      await own(tx, lease);
      const key = [lease.partition, name];
      if (compare) {
        if (stillCurrent && !stillCurrent()) throw new EnvelopeConflictError("Checkpoint proof changed");
        const current = await tx.get("checkpoints", key);
        if (!sameCheckpoint(current?.value, expected)) throw new EnvelopeConflictError("Envelope checkpoint changed");
      }
      if (detached === undefined) await tx.delete("checkpoints", key);
      else await tx.put("checkpoints", { partition: lease.partition, name, value: detached });
      if (stillCurrent && !stillCurrent()) throw new EnvelopeConflictError("Checkpoint proof changed");
    });
  }

  /** Fence and erase account/community content while retaining durable generation records. */
  async drop(expectedGeneration?: string): Promise<void> {
    const generation = expectedGeneration ?? (await this.communityState()).generation;
    await this.closeCommunity(generation);
    let after: Key = [ROOT];
    while (true) {
      const next = await this.write(async (tx, changes) => {
        const global = await root(tx);
        if (!global || global.generation !== generation) throw new StalePartitionLeaseError();
        if (global.state === "erased") return undefined;
        let steps = 0;
        for await (const { row, key } of tx.scan("lifecycle", "", [], after)) {
          if (row.state === "erased") {
            if (++steps === 64) return key;
            continue;
          }
          if (row.state !== "closing") {
            row.state = "closing";
            await bump(tx, row);
          }
          if (!await eraseBatch(tx, row.partition)) return after;
          row.state = "erased";
          await bump(tx, row);
          return key;
        }
        global.state = "erased";
        await bump(tx, global);
        changes.push({ type: "reset" });
        return undefined;
      });
      if (!next) return;
      after = next;
    }
  }

  /** Release this adapter connection. */
  close(): Promise<void> {
    return this.backend.close();
  }
}
