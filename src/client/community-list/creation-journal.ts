// Private founding intent, outside the membership document (CORD-02 §1/§8).
import type { NostrEvent } from "applesauce-core/helpers/event";
import type { ISigner } from "applesauce-signers";
import { EditionFactory } from "../../factories/control.ts";
import { JoinLeaveFactory } from "../../factories/guestbook.ts";
import { verifyOwner } from "../../helpers/community.ts";
import { assertByteCap, DESCRIPTION_MAX_BYTES, NAME_MAX_BYTES } from "../../helpers/caps.ts";
import { getEventHash, verifyWrappedEvent } from "../../helpers/crypto-provider.ts";
import { canonicalJson } from "../../helpers/community-list.ts";
import { decodeWrap } from "../../helpers/gift-wrap.ts";
import { deriveConcordKeys, planeKeyFor } from "../../helpers/keys.ts";
import { pinsLocator } from "../../helpers/crypto.ts";
import { rumorMs } from "../../helpers/stream.ts";
import { hexToBytes } from "@noble/hashes/utils.js";
import { sealRumor, wrapSeal } from "../../operations/gift-wrap.ts";
import type { Genesis } from "../../helpers/community.ts";
import type { JoinMaterial, Rumor } from "../../types.ts";
import type { PublicationJournal } from "../runtime/publisher.ts";
import { pendingCreationsKey } from "../storage/key-value/keys.ts";
import type { NormalizedConcordStorage } from "../storage/key-value/storage.ts";

/** One exact setup event and its write-ahead envelope. */
export interface CreationStep {
  plane: "control" | "guestbook";
  rumor: Rumor;
  wrap?: NostrEvent;
  confirmed: boolean;
}

/** Sensitive account-local intent, not a membership or a new public API. */
export interface PendingCreation {
  material: JoinMaterial;
  generalId: string;
  targets: string[];
  steps: CreationStep[];
}

/** Serializes the enumerable account record; the adapter owns at-rest encryption and durability. */
export class CreationJournal {
  private tail: Promise<unknown> = Promise.resolve();
  private records = new Map<string, PendingCreation>();
  private loaded = false;
  constructor(private readonly storage: NormalizedConcordStorage, private readonly owner: string) {}

  has(cid: string): boolean {
    return this.records.has(cid);
  }

  all(): PendingCreation[] {
    return [...this.records.values()];
  }

  async load(): Promise<void> {
    await this.serial(async () => {
      if (this.loaded) return;
      const raw = await this.storage.getItem(pendingCreationsKey(this.owner));
      const records: PendingCreation[] = raw === null ? [] : JSON.parse(raw);
      if (!Array.isArray(records) || records.length > 256) throw new Error("Invalid creation journal");
      const loaded = new Map<string, PendingCreation>();
      for (const record of records) {
        await validateCreation(record, this.owner);
        if (loaded.has(record.material.community_id)) throw new Error("Duplicate creation intent");
        loaded.set(record.material.community_id, record);
      }
      this.records = loaded;
      this.loaded = true;
    });
  }

  async add(
    genesis: Genesis,
    assertLive: () => void,
    targets: string[] = genesis.material.relays,
  ): Promise<PendingCreation> {
    const steps = [...genesis.controlRumors, ...genesis.guestbookRumors].map((draft, index): CreationStep => {
      const event = { ...draft, created_at: draft.created_at ?? Math.floor(Date.now() / 1000), pubkey: this.owner };
      const rumor = { ...event, id: getEventHash(event) } as Rumor;
      return { plane: index < 3 ? "control" : "guestbook", rumor, confirmed: false };
    });
    const record = { material: genesis.material, generalId: genesis.generalChannelId, targets: [...targets], steps };
    await validateCreation(record, this.owner);
    await this.serial(async () => {
      assertLive();
      if (!this.loaded) throw new Error("Creation journal unavailable");
      if (this.records.size >= 256) throw new Error("Creation journal capacity exhausted");
      const next = new Map(this.records).set(record.material.community_id, record);
      await this.write(next);
      assertLive();
    });
    return record;
  }

  async update(
    record: PendingCreation,
    index: number,
    patch: Partial<CreationStep>,
    assertLive: () => void,
  ): Promise<void> {
    await this.serial(async () => {
      assertLive();
      if (!this.loaded) throw new Error("Creation journal requires a fresh read");
      if (this.records.get(record.material.community_id) !== record) throw new Error("Creation intent retired");
      const steps = record.steps.map((step, i) => i === index ? { ...step, ...patch } : step);
      const next = { ...record, steps };
      await validateCreation(next, this.owner);
      await this.write(new Map(this.records).set(record.material.community_id, next));
      // Keep the invocation's identity, but never mutate it before the durable write completes.
      record.steps = steps;
      this.records.set(record.material.community_id, record);
      assertLive();
    });
  }

  async remove(record: PendingCreation, assertLive: () => void): Promise<void> {
    await this.serial(async () => {
      assertLive();
      if (!this.loaded) throw new Error("Creation journal requires a fresh read");
      if (this.records.get(record.material.community_id) !== record) throw new Error("Creation intent retired");
      const next = new Map(this.records);
      next.delete(record.material.community_id);
      await this.write(next);
      assertLive();
    });
  }

  preparation(record: PendingCreation, signer: ISigner, assertLive: () => void): PublicationJournal {
    return {
      targets: record.targets,
      confirmed: (target, draft) =>
        record.steps.some((step) => step.rumor === draft && step.plane === target.plane && step.confirmed),
      prepare: async (target, draft, assertCurrent) => {
        const check = () => {
          assertLive();
          assertCurrent();
          if (!this.loaded) throw new Error("Creation journal requires a fresh read");
          if (this.records.get(record.material.community_id) !== record) throw new Error("Creation intent retired");
        };
        check();
        const index = record.steps.findIndex((step) => step.rumor === draft && step.plane === target.plane);
        if (index < 0) throw new Error("Not an owned genesis draft");
        const step = record.steps[index];
        const key = planeKeyFor(deriveConcordKeys(record.material, []), target);
        if (step.wrap) return { wrap: step.wrap, rumorId: step.rumor.id };
        const seal = await sealRumor(key.convKey, signer, { plaintext: target.plane === "control" })(step.rumor);
        check();
        const wrap = await wrapSeal(key.sk, key.convKey)(seal);
        check();
        await this.update(record, index, { wrap }, check);
        check();
        return { wrap, rumorId: step.rumor.id };
      },
    };
  }

  private serial<T>(work: () => Promise<T>): Promise<T> {
    const result = this.tail.then(work);
    this.tail = result.catch(() => {});
    return result;
  }

  private async write(records: Map<string, PendingCreation>): Promise<void> {
    try {
      await this.storage.setItem(pendingCreationsKey(this.owner), JSON.stringify([...records.values()]));
    } catch {
      // A rejected adapter write may have applied: only a fresh read can authorize a later mutation.
      this.loaded = false;
      throw new Error("Creation journal persistence failed");
    }
    this.records = records;
  }
}

async function validateCreation(record: PendingCreation, owner: string): Promise<void> {
  const invalid = () => {
    throw new Error("Invalid creation intent");
  };
  if (!record || !record.material || record.material.owner !== owner || !verifyOwner(record.material)) invalid();
  const { material, generalId, steps } = record;
  if (
    material.root_epoch !== 0 || material.channels.length !== 0 || material.held_roots?.length ||
    !/^[0-9a-f]{64}$/.test(material.community_root) || !/^[0-9a-f]{64}$/.test(material.control_root ?? "") ||
    Object.keys(material).some((key) =>
      ![
        "community_id",
        "owner",
        "owner_salt",
        "community_root",
        "control_root",
        "control_pk",
        "root_epoch",
        "channels",
        "held_roots",
        "relays",
        "name",
      ].includes(key)
    ) ||
    !/^[0-9a-f]{64}$/.test(generalId) || !Array.isArray(steps) || steps.length !== 4 ||
    !Array.isArray(record.targets) || !record.targets.length ||
    record.targets.some((relay) => typeof relay !== "string") ||
    !Array.isArray(material.relays) || !material.relays.length ||
    material.relays.some((relay) => typeof relay !== "string")
  ) invalid();
  const keys = deriveConcordKeys(material, []);
  if (material.control_pk !== keys.control.pk) invalid();
  const metadata = JSON.parse(steps[0].rumor.content);
  if (
    typeof metadata.name !== "string" ||
    (metadata.description !== undefined && typeof metadata.description !== "string")
  ) invalid();
  assertByteCap(metadata.name, NAME_MAX_BYTES, "community name");
  if (metadata.description !== undefined) {
    assertByteCap(metadata.description, DESCRIPTION_MAX_BYTES, "community description");
  }
  if (canonicalJson(metadata.relays) !== canonicalJson(material.relays)) invalid();
  if (
    material.name !== metadata.name ||
    Object.keys(metadata).some((key) => !["name", "description", "relays"].includes(key))
  ) invalid();
  const expected = [
    await EditionFactory.create({ vsk: 0, eid: material.community_id, version: 1, content: JSON.stringify(metadata) }),
    await EditionFactory.create({
      vsk: 11,
      eid: pinsLocator(hexToBytes(material.community_id), generalId),
      version: 1,
      content: JSON.stringify({ entries: [] }),
    }),
    await EditionFactory.create({
      vsk: 2,
      eid: generalId,
      version: 1,
      content: JSON.stringify({ name: "general", private: false }),
    }),
    await JoinLeaveFactory.create("join", { ms: rumorMs(steps[3].rumor) }),
  ];
  for (const [index, step] of steps.entries()) {
    const { rumor, wrap } = step;
    if (
      step.plane !== (index < 3 ? "control" : "guestbook") || typeof step.confirmed !== "boolean" ||
      rumor.pubkey !== owner || rumor.id !== getEventHash(rumor) || !Number.isSafeInteger(rumor.created_at) ||
      rumor.created_at < 0 || rumor.kind !== expected[index].kind ||
      canonicalJson(rumor.tags) !== canonicalJson(expected[index].tags) || rumor.content !== expected[index].content ||
      (step.confirmed && !wrap)
    ) invalid();
    if (wrap) {
      const key = planeKeyFor(keys, { plane: step.plane });
      const decoded = decodeWrap(wrap, key.convKey);
      if (
        wrap.kind !== 1059 || wrap.pubkey !== key.pk || wrap.id !== getEventHash(wrap) || !verifyWrappedEvent(wrap) ||
        !decoded || decoded.author !== owner || canonicalJson(decoded.rumor) !== canonicalJson(rumor) ||
        decoded.sealKind !== (index < 3 ? 20014 : 20013)
      ) invalid();
    }
  }
}
