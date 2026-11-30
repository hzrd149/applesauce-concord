import { describe, it } from "@std/testing/bdd";
import { expect } from "@std/expect";
import { bytesToHex, hexToBytes, randomBytes } from "@noble/hashes/utils.js";
import { controlKeyFor, type ControlKeyMaterial, controlSignerGroupKey } from "@/helpers/crypto.ts";
import { controlPkFor, createControlPk } from "@/helpers/keys.ts";

const hex = () => bytesToHex(randomBytes(32));

function counting(capacity = 8) {
  const counter = { derivations: 0 };
  const pk = createControlPk((material) => {
    counter.derivations++;
    return controlKeyFor(material).pk;
  }, capacity);
  return { counter, pk };
}

describe("controlPkFor", () => {
  const legacy: ControlKeyMaterial = { community_id: hex(), community_root: hex(), root_epoch: 3 };
  const controlRoot = hex();
  const split: ControlKeyMaterial = {
    ...legacy,
    control_root: controlRoot,
    control_pk: controlSignerGroupKey(hexToBytes(controlRoot), hexToBytes(legacy.community_id), 3).pk,
  };

  it("derives each pair's Control address once, even for rebuilt material objects", () => {
    const { counter, pk } = counting();
    const first = pk(legacy);
    for (let i = 0; i < 20; i++) expect(pk({ ...legacy })).toBe(first);
    expect(counter.derivations).toBe(1);
    expect(first).toBe(controlKeyFor(legacy).pk);
    expect(controlPkFor({ ...legacy })).toBe(first);
    expect(pk(split)).toBe(split.control_pk);
    expect(pk({ ...split })).toBe(split.control_pk);
    expect(counter.derivations).toBe(2);
  });

  it("keeps distinct inputs distinct, including split-field presence", () => {
    const { counter, pk } = counting();
    const heldPk = { ...legacy, control_pk: controlKeyFor({ ...legacy, community_root: hex() }).pk };
    const addresses = new Set([
      pk(legacy),
      pk({ ...legacy, root_epoch: 4 }),
      pk({ ...legacy, community_root: hex() }),
      pk({ ...legacy, community_id: hex() }),
      pk(heldPk),
    ]);
    expect(addresses.size).toBe(5);
    expect(counter.derivations).toBe(5);
    expect(pk(heldPk)).toBe(heldPk.control_pk);
    expect(counter.derivations).toBe(5);
  });

  it("never caches a rejected pair and stays bounded", () => {
    const { counter, pk } = counting(2);
    const mismatched = { ...split, control_pk: controlKeyFor(legacy).pk };
    expect(() => pk(mismatched)).toThrow("control_root does not match control_pk");
    expect(() => pk(mismatched)).toThrow();
    expect(counter.derivations).toBe(2);
    counter.derivations = 0;
    pk(legacy);
    pk({ ...legacy, root_epoch: 10 });
    pk({ ...legacy, root_epoch: 11 });
    expect(counter.derivations).toBe(3);
    pk(legacy);
    expect(counter.derivations).toBe(4);
  });

  it("retains no root secret in its cache", () => {
    const cache = new Map<string, string>();
    const pk = createControlPk(undefined, 8, cache);
    pk(legacy);
    pk(split);
    expect(cache.size).toBe(2);
    for (const [key, value] of cache) {
      for (const secret of [legacy.community_root, controlRoot]) {
        expect(key).not.toContain(secret);
        expect(value).not.toContain(secret);
      }
    }
    expect([...cache.values()].sort()).toEqual([controlKeyFor(legacy).pk, split.control_pk].sort());
  });
});
