import "fake-indexeddb/auto";
import { expect } from "@std/expect";
import { it } from "@std/testing/bdd";
import { filter, firstValueFrom, timeout } from "rxjs";
import { type EnvelopeChange, StalePartitionLeaseError } from "@/client/storage/envelopes/database.ts";
import { createIndexedDBEnvelopeDatabaseFactory } from "@/client/storage/envelopes/indexeddb/database.ts";

const account = "ab".repeat(32);

it("IndexedDB factories are lazy and isolate each account and community, preserving history on close", async () => {
  const prefix = crypto.randomUUID();
  const factory = createIndexedDBEnvelopeDatabaseFactory({ prefix });
  const owner = factory(account, 'one:"two"');
  const same = factory(account, 'one:"two"');
  const otherAccount = factory("cd".repeat(32), 'one:"two"');
  const otherCommunity = factory(account, "one");
  const opened = async () => (await indexedDB.databases()).filter((row) => row.name?.startsWith(prefix));
  try {
    expect(await opened()).toHaveLength(0);
    expect(owner.identity).toEqual({ accountPubkey: account, communityId: 'one:"two"' });
    const lease = await owner.openPartition("channels");
    const privateLease = await owner.openPartition("channel:private");
    await owner.setCheckpoint("cursor", 10, lease);
    await owner.setCheckpoint("cursor", 20, privateLease);
    expect(await opened()).toHaveLength(1);

    await owner.close();
    expect(await same.checkpoint("cursor", lease)).toBe(10);
    expect(await same.checkpoint("cursor", privateLease)).toBe(20);
    expect(await otherAccount.checkpoint("cursor", { partition: lease.partition })).toBeUndefined();
    expect(await otherCommunity.checkpoint("cursor", { partition: lease.partition })).toBeUndefined();
    expect(await opened()).toHaveLength(3);
  } finally {
    await Promise.all([owner.close(), same.close(), otherAccount.close(), otherCommunity.close()]);
  }
});

it("IndexedDB fences generation changes across live connections and across restart", async () => {
  const factory = createIndexedDBEnvelopeDatabaseFactory({ prefix: crypto.randomUUID() });
  const writer = factory(account, "community");
  const cleaner = factory(account, "community");
  const restarted = factory(account, "community");
  try {
    const [lease, sameLease] = await Promise.all([
      writer.openPartition("channel:private"),
      cleaner.openPartition("channel:private"),
    ]);
    expect(sameLease).toEqual(lease);
    const publicLease = await writer.openPartition("channels");
    await writer.setCheckpoint("saved", "public", publicLease);

    const close = cleaner.closePartition(sameLease);
    const write = writer.setCheckpoint("late", "private", lease);
    const [closed] = await Promise.allSettled([close, write]);
    expect(closed.status).toBe("fulfilled");
    await cleaner.erasePartition(sameLease);
    await cleaner.close();
    const persisted = await restarted.partitionState(lease.partition);
    expect(persisted?.state).toBe("erased");
    expect(persisted?.generation).toBe(lease.generation);

    const fresh = await restarted.openPartition(lease.partition, true);
    expect(fresh.generation).not.toBe(lease.generation);
    await expect(writer.setCheckpoint("late", "private", lease)).rejects.toBeInstanceOf(StalePartitionLeaseError);
    expect(await restarted.checkpoint("late", fresh)).toBeUndefined();
    expect(await restarted.checkpoint("saved", publicLease)).toBe("public");

    await restarted.drop();
    await expect(writer.setCheckpoint("late", "private", fresh)).rejects.toBeInstanceOf(StalePartitionLeaseError);
    expect((await writer.partitionState(publicLease.partition))?.state).toBe("erased");
  } finally {
    await Promise.all([writer.close(), cleaner.close(), restarted.close()]);
  }
});

it("IndexedDB invalidates subscribed peers after a commit but not other accounts or closed peers", async () => {
  const factory = createIndexedDBEnvelopeDatabaseFactory({ prefix: crypto.randomUUID() });
  const writer = factory(account, "community");
  const peer = factory(account, "community");
  const outsider = factory("cd".repeat(32), "community");
  const seen: EnvelopeChange[] = [];
  let completed = false;
  const subscription = peer.changes$.subscribe({
    next: (change) => seen.push(change),
    complete: () => completed = true,
  });
  const unexpected: EnvelopeChange[] = [];
  const foreign = outsider.changes$.subscribe((change) => unexpected.push(change));
  const partition = "channel:private";
  try {
    const lease = await writer.openPartition(partition);
    const next = firstValueFrom(peer.changes$.pipe(filter((change) => change.partition === partition), timeout(1000)));
    const close = writer.closePartition(lease);
    // The peer may react before the mutator returns, but must be able to read the committed fence.
    const state = next.then(() => peer.partitionState(partition));
    await close;
    expect((await state)?.state).toBe("closing");
    const count = seen.length;
    await peer.close();
    expect(completed).toBe(true);
    await writer.erasePartition(lease);
    expect(seen).toHaveLength(count);
    expect(unexpected).toEqual([]);
  } finally {
    subscription.unsubscribe();
    foreign.unsubscribe();
    await Promise.all([writer.close(), peer.close(), outsider.close()]);
  }
});
