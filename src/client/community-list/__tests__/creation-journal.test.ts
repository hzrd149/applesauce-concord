import { expect } from "@std/expect";
import { it } from "@std/testing/bdd";
import { PrivateKeySigner } from "applesauce-signers";
import { CreationJournal } from "@/client/community-list/creation-journal.ts";
import { memoryStorage } from "@/client/storage/key-value/memory.ts";
import { pendingCreationsKey } from "@/client/storage/key-value/keys.ts";
import { createCommunity } from "@/helpers/community.ts";
import { getEventHash } from "@/helpers/crypto-provider.ts";

const check = () => {};

async function fixture() {
  const signer = new PrivateKeySigner();
  const owner = await signer.getPublicKey();
  const storage = memoryStorage();
  const journal = new CreationJournal(storage, owner);
  await journal.load();
  const record = await journal.add(
    await createCommunity({
      ownerPubkey: owner,
      name: "Private",
      description: "Sensitive",
      relays: ["wss://relay"],
    }),
    check,
  );
  return { signer, owner, storage, journal, record };
}

it("stores fixed rumor ids before signing and the exact signed envelope before it can be dispatched", async () => {
  const f = await fixture();
  const step = f.record.steps[0];
  const before = JSON.parse((await f.storage.getItem(pendingCreationsKey(f.owner)))!)[0];
  expect(before.steps[0].rumor.id).toBe(getEventHash(step.rumor));
  expect(before.steps[0].wrap).toBeUndefined();
  const prepared = await f.journal.preparation(f.record, f.signer, check).prepare(
    { plane: "control" },
    step.rumor,
    check,
  );
  const after = JSON.parse((await f.storage.getItem(pendingCreationsKey(f.owner)))!)[0];
  expect(JSON.stringify(after.steps[0].wrap)).toBe(JSON.stringify(prepared.wrap));
  const restored = new CreationJournal(f.storage, f.owner);
  await restored.load();
  const [record] = restored.all();
  const noSigner = {
    getPublicKey: () => f.signer.getPublicKey(),
    signEvent: () => Promise.reject(new Error("must not resign")),
  };
  const retry = await restored.preparation(record, noSigner, check).prepare(
    { plane: "control" },
    record.steps[0].rumor,
    check,
  );
  expect(JSON.stringify(retry.wrap)).toBe(JSON.stringify(prepared.wrap));
});

for (const tamper of ["owner", "root", "plane", "rumor", "signature", "stage"] as const) {
  it(`refuses ${tamper} corruption before offering a stored envelope for retry`, async () => {
    const f = await fixture();
    await f.journal.preparation(f.record, f.signer, check).prepare(
      { plane: "control" },
      f.record.steps[0].rumor,
      check,
    );
    const key = pendingCreationsKey(f.owner);
    const records = JSON.parse((await f.storage.getItem(key))!);
    const record = records[0];
    if (tamper === "owner") record.material.owner = "11".repeat(32);
    if (tamper === "root") record.material.community_root = "22".repeat(32);
    if (tamper === "plane") record.steps[0].plane = "guestbook";
    if (tamper === "rumor") {
      record.steps[0].rumor.content = "{}";
      record.steps[0].rumor.id = getEventHash(record.steps[0].rumor);
    }
    if (tamper === "signature") record.steps[0].wrap.sig = "00".repeat(64);
    if (tamper === "stage") record.steps[1].confirmed = true;
    await f.storage.setItem(key, JSON.stringify(records));
    const restored = new CreationJournal(f.storage, f.owner);
    await expect(restored.load()).rejects.toThrow();
    expect(restored.all()).toEqual([]);
  });
}

it("a write rejected after applying is reread, not overwritten from a stale in-memory journal", async () => {
  const f = await fixture();
  let fail = true;
  const storage = {
    ...f.storage,
    setItem: async (key: string, value: string) => {
      await f.storage.setItem(key, value);
      if (fail) throw new Error("unknown outcome");
    },
  };
  const journal = new CreationJournal(storage, f.owner);
  await journal.load();
  const [record] = journal.all();
  await expect(journal.preparation(record, f.signer, check).prepare({ plane: "control" }, record.steps[0].rumor, check))
    .rejects.toThrow();
  fail = false;
  await journal.load();
  expect(journal.all()[0].steps[0].wrap).toBeDefined();
});

it("an unknown write fences sibling updates and removals until a fresh validated read", async () => {
  const f = await fixture();
  await f.journal.add(
    await createCommunity({
      ownerPubkey: f.owner,
      name: "Sibling",
      relays: ["wss://relay"],
    }),
    check,
  );
  let fail = true;
  const storage = {
    ...f.storage,
    setItem: async (key: string, value: string) => {
      await f.storage.setItem(key, value);
      if (fail) throw new Error("unknown outcome");
    },
  };
  const journal = new CreationJournal(storage, f.owner);
  await journal.load();
  const [first, sibling] = journal.all();
  await expect(
    journal.preparation(first, f.signer, check).prepare(
      { plane: "control" },
      first.steps[0].rumor,
      check,
    ),
  ).rejects.toThrow();
  fail = false;
  const durable = await storage.getItem(pendingCreationsKey(f.owner));
  await expect(
    journal.preparation(sibling, f.signer, check).prepare(
      { plane: "control" },
      sibling.steps[0].rumor,
      check,
    ),
  ).rejects.toThrow("fresh read");
  await expect(journal.remove(sibling, check)).rejects.toThrow("fresh read");
  expect(await storage.getItem(pendingCreationsKey(f.owner))).toBe(durable);
  await journal.load();
  expect(journal.all()[0].steps[0].wrap).toBeDefined();
  expect(journal.all().length).toBe(2);
});
