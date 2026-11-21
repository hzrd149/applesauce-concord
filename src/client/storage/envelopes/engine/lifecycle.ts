/**
 * Community and partition lifecycle: generation fences, opening, closing and bounded erasure.
 * @module
 */
import type { Backend, EnvelopeRow, Key, LifecycleRow, Transaction } from "../backend.ts";
import { detachHeld, detachPartitionHolds } from "../budget.ts";
import {
  type CommunityStorageState,
  type EnvelopeDatabaseIdentity,
  type EnvelopeScope,
  type Page,
  type PageResult,
  type PartitionLease,
  type PartitionState,
  StalePartitionLeaseError,
} from "../database.ts";
import { binding, collect, pageStart } from "../query.ts";
import { write } from "./transaction.ts";

/** What every engine operation needs from its owning database handle. */
export interface EngineContext {
  /** Native transactional backend. */
  readonly backend: Backend;
  /** Owner-supplied account/community identity, bound into cursors. */
  readonly identity: EnvelopeDatabaseIdentity | undefined;
}

const ROOT = "";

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

/**
 * Resolve the open lifecycle row a scope addresses inside a transaction.
 *
 * Returns `undefined` for an unleased scope whose partition is not open in the open community generation, and throws
 * {@link StalePartitionLeaseError} when an explicit partition or community generation no longer matches.
 */
export async function checked(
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

/** Require that a lease still owns its open generation and return that lifecycle row for mutation. */
export async function own(tx: Transaction, lease: PartitionLease): Promise<LifecycleRow> {
  if (!lease.generation) throw new StalePartitionLeaseError();
  return (await checked(tx, lease))!;
}

/**
 * Advance a partition's content revision (or, with `obligations`, its take-back obligation revision) and persist it,
 * invalidating cursors that were bound to the previous revision.
 */
export async function bump(tx: Transaction, state: LifecycleRow, obligations = false): Promise<void> {
  if (obligations) state.obligationRevision++;
  else state.revision++;
  await tx.put("lifecycle", state);
}

/** Erase one bounded batch of a partition's content; `false` means more remains. */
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

/** Read or create the global generation without opening a content partition. */
export function communityState(ctx: EngineContext): Promise<CommunityStorageState> {
  return ctx.backend.run(true, async (tx) => {
    let state = await root(tx);
    if (!state) {
      state = newLifecycle(ROOT);
      await tx.put("lifecycle", state);
    }
    return { generation: state.generation, state: state.state, vacant: !state.openedPartitions };
  });
}

/** Fence all partition admission before community erasure. */
export function closeCommunity(ctx: EngineContext, expectedGeneration: string): Promise<void> {
  return write(ctx.backend, async (tx, changes) => {
    const state = await root(tx);
    if (!state || state.generation !== expectedGeneration) throw new StalePartitionLeaseError();
    if (state.state !== "open") return;
    state.state = "closing";
    await bump(tx, state);
    changes.push({ type: "reset" });
  });
}

/** Open a new global generation after the cleanup coordinator confirms all surfaces are erased. */
export function reopenCommunity(ctx: EngineContext, expectedGeneration: string): Promise<string> {
  return write(ctx.backend, async (tx, changes) => {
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
export function openPartition(
  ctx: EngineContext,
  partition: string,
  reopen = false,
  expectedCommunityGeneration?: string,
): Promise<PartitionLease> {
  partitionName(partition);
  return write(ctx.backend, async (tx, changes) => {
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
export function partitionState(
  ctx: EngineContext,
  partition: string,
  expectedCommunityGeneration?: string,
): Promise<PartitionState | undefined> {
  partitionName(partition);
  return ctx.backend.run(false, async (tx) => {
    if (expectedCommunityGeneration !== undefined) checkCommunity(await root(tx), expectedCommunityGeneration);
    const state = await tx.get("lifecycle", [partition]);
    if (expectedCommunityGeneration !== undefined && state?.communityGeneration !== expectedCommunityGeneration) {
      return undefined;
    }
    return state && publicState(state);
  });
}

/** Atomically fence this exact generation. */
export function closePartition(ctx: EngineContext, lease: PartitionLease, stillCurrent?: () => boolean): Promise<void> {
  return write(ctx.backend, async (tx, changes) => {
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
export async function erasePartition(ctx: EngineContext, lease: PartitionLease): Promise<void> {
  while (
    !await write(ctx.backend, async (tx, changes) => {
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
export function partitions(
  ctx: EngineContext,
  page: Page,
  expectedCommunityGeneration?: string,
): Promise<PageResult<PartitionState>> {
  return ctx.backend.run(false, async (tx) => {
    const global = await root(tx);
    checkCommunity(global, expectedCommunityGeneration);
    const revision = global?.revision ?? 0;
    const query = binding("partitions", ctx.identity, expectedCommunityGeneration);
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

/** Fence and erase account/community content while retaining durable generation records. */
export async function drop(ctx: EngineContext, expectedGeneration?: string): Promise<void> {
  const generation = expectedGeneration ?? (await communityState(ctx)).generation;
  await closeCommunity(ctx, generation);
  let after: Key = [ROOT];
  while (true) {
    const next = await write(ctx.backend, async (tx, changes) => {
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
