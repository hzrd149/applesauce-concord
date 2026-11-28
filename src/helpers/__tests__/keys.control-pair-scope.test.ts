import { describe, it } from "@std/testing/bdd";
import { expect } from "@std/expect";
import { bytesToHex, hexToBytes, randomBytes } from "@noble/hashes/utils.js";
import { controlKeyFor, type ControlKeyMaterial, controlSignerGroupKey } from "@/helpers/crypto.ts";
import { controlPairScope, createControlPairScope } from "@/helpers/keys.ts";

const hex = () => bytesToHex(randomBytes(32));

function counting(capacity = 8) {
  const counter = { derivations: 0 };
  const scope = createControlPairScope((material) => {
    counter.derivations++;
    return controlKeyFor(material).pk;
  }, capacity);
  return { counter, scope };
}

describe("controlPairScope", () => {
  const legacy: ControlKeyMaterial = { community_id: hex(), community_root: hex(), root_epoch: 3 };

  it("derives each Control pair's address once, even for rebuilt material objects", () => {
    const { counter, scope } = counting();
    const first = scope(legacy);
    for (let i = 0; i < 20; i++) expect(scope({ ...legacy })).toBe(first);
    expect(counter.derivations).toBe(1);
    expect(first).toBe(controlPairScope(legacy));
  });

  it("gives distinct pairs distinct scopes", () => {
    const { counter, scope } = counting();
    const split = { ...legacy, control_pk: controlKeyFor({ ...legacy, community_root: hex() }).pk };
    const scopes = new Set([
      scope(legacy),
      scope({ ...legacy, root_epoch: 4 }),
      scope({ ...legacy, community_root: hex() }),
      scope({ ...legacy, community_id: hex() }),
      scope(split),
    ]);
    expect(scopes.size).toBe(5);
    expect(counter.derivations).toBe(5);
    // A held control_pk with no root names a different pair from the same root's derived address.
    expect(scope(split)).not.toBe(scope(legacy));
    expect(counter.derivations).toBe(5);
  });

  it("never caches a rejected pair and stays bounded", () => {
    const { counter, scope } = counting(4);
    const invalid = { ...legacy, control_pk: "not-hex" };
    expect(() => scope(invalid)).toThrow();
    expect(() => scope(invalid)).toThrow();
    expect(counter.derivations).toBe(2);
    counter.derivations = 0;
    const first = scope(legacy);
    for (let epoch = 10; epoch < 14; epoch++) scope({ ...legacy, root_epoch: epoch });
    expect(counter.derivations).toBe(5);
    // Capacity 4: the least recently used pair was evicted and is derived again, with the same result.
    expect(scope(legacy)).toBe(first);
    expect(counter.derivations).toBe(6);
    // A hit refreshes its pair: epoch 11 survives the next insertion while the untouched epoch 12 is evicted.
    scope({ ...legacy, root_epoch: 11 });
    scope({ ...legacy, root_epoch: 20 });
    counter.derivations = 0;
    scope({ ...legacy, root_epoch: 11 });
    expect(counter.derivations).toBe(0);
    scope({ ...legacy, root_epoch: 12 });
    expect(counter.derivations).toBe(1);
  });

  it("retains no root secret in its cache", () => {
    const cache = new Map<string, string>();
    const scope = createControlPairScope(undefined, 8, cache);
    const controlRoot = hex();
    const split = {
      ...legacy,
      control_root: controlRoot,
      control_pk: controlSignerGroupKey(hexToBytes(controlRoot), hexToBytes(legacy.community_id), 3).pk,
    };
    scope(legacy);
    scope(split);
    expect(cache.size).toBe(2);
    for (const [key, value] of cache) {
      for (const secret of [legacy.community_root, controlRoot]) {
        expect(key).not.toContain(secret);
        expect(value).not.toContain(secret);
      }
    }
  });
});
