// Cache regressions use authenticated-wire fixtures, not signature-verification shortcuts.
import { expect } from "@std/expect";
import { describe, it } from "@std/testing/bdd";
import { getCryptoBackend, resetCryptoBackend, setCryptoBackend } from "@/helpers/crypto-backend.ts";
import { CACHE_BYTES, CACHE_ENTRIES, readEditionWire, readEditionWire64 } from "@/helpers/edition-wire.ts";
import type { DecodedEvent } from "@/types.ts";

const AUTHOR = "11".repeat(32);
const OTHER = "22".repeat(32);
const BINDING = "ab".repeat(32);

function fixture(): DecodedEvent {
  return {
    rumor: {
      id: "33".repeat(32),
      pubkey: AUTHOR,
      kind: 3308,
      created_at: 1000,
      content: '{"name":"Synthetic"}',
      tags: [
        ["vsk", "0"],
        ["eid", "44".repeat(32)],
        ["ev", "1"],
        ["vac", "55".repeat(32), "2", "66".repeat(32)],
        ["eh", "2"],
        ["eb", BINDING],
      ],
    },
    author: AUTHOR,
    wrapId: "77".repeat(32),
    sealKind: 20014,
    ms: 1_000_000,
  };
}

function tag(input: DecodedEvent, name: string): string[] {
  return input.rumor.tags.find(([key]) => key === name)!;
}

function counted(run: (calls: () => number) => void): void {
  const original = getCryptoBackend();
  let hashes = 0;
  setCryptoBackend({
    ...original,
    sha256: (bytes) => {
      hashes++;
      return original.sha256(bytes);
    },
  });
  try {
    run(() => hashes);
  } finally {
    setCryptoBackend(original);
  }
}

describe("bounded edition wire parsing cache", () => {
  it("reuses actual wire content across clones and IDs, never sources or time", () =>
    counted((calls) => {
      const input = fixture();
      const first = readEditionWire64(input, BINDING)!;
      expect(first.version).toBe(1n);
      expect(calls()).toBe(1);
      const other = structuredClone(input);
      other.rumor.id = OTHER;
      other.rumor.created_at++;
      other.wrapId = OTHER;
      other.wrapAuthor = OTHER;
      other.ms++;
      other.sealKind = 20013;
      other.readSource = { address: OTHER, epoch: 7, beforeMs: 1 };
      expect(readEditionWire64(other, BINDING)).toEqual(first);
      expect(calls()).toBe(1);
      expect(Object.keys(first).sort()).toEqual(
        ["vsk", "eid", "version", "prevHash", "hash", "marked", "binding", "vac"].sort(),
      );
    }));

  it("does not key by mutable object identity or rumor ID", () =>
    counted((calls) => {
      const input = fixture();
      const first = readEditionWire64(input)!;
      input.rumor.content = '{"name":"Changed"}';
      expect(readEditionWire64(input)!.hash).not.toBe(first.hash);
      expect(calls()).toBe(2);
      tag(input, "eid")[1] = OTHER;
      expect(readEditionWire64(input)!.eid).toBe(OTHER);
      tag(input, "ev")[1] = "18446744073709551615";
      expect(readEditionWire64(input)!.version).toBe(18446744073709551615n);
      tag(input, "ev")[1] = "18446744073709551616";
      expect(readEditionWire64(input)).toBeUndefined();
      tag(input, "ev")[1] = "01";
      expect(readEditionWire64(input)).toBeUndefined();
      tag(input, "ev")[1] = "0";
      expect(readEditionWire64(input)!.version).toBe(0n);
      tag(input, "ev")[1] = "1";
      tag(input, "vsk")[1] = "3";
      tag(input, "vac")[2] = "3";
      input.rumor.tags.push(["ep", OTHER]);
      const changed = readEditionWire64(input)!;
      expect(changed.vsk).toBe(3);
      expect(changed.vac?.[1]).toBe("3");
      expect(changed.prevHash).toBe(OTHER);
    }));

  it("separates author, rumor pubkey, marking and expected binding on every read", () =>
    counted(() => {
      const input = fixture();
      expect(readEditionWire64(input, BINDING)).toBeDefined();
      expect(readEditionWire64(input, OTHER)).toBeUndefined();
      input.author = OTHER;
      expect(readEditionWire64(input, BINDING)).toBeUndefined();
      input.rumor.pubkey = OTHER;
      const changedSigner = readEditionWire64(input, BINDING)!;
      expect(changedSigner).toBeDefined();
      input.author = AUTHOR;
      input.rumor.pubkey = AUTHOR;
      expect(readEditionWire64(input, BINDING)!.hash).not.toBe(changedSigner.hash);
      tag(input, "eb")[1] = OTHER;
      expect(readEditionWire64(input, BINDING)).toBeUndefined();
      expect(readEditionWire64(input, OTHER)).toBeDefined();
      tag(input, "eh")[1] = "3";
      expect(readEditionWire64(input, OTHER)).toBeUndefined();
      input.rumor.tags = input.rumor.tags.filter(([name]) => name !== "eh" && name !== "eb");
      expect(readEditionWire64(input)?.marked).toBe(false);
      tag(input, "vsk")[1] = "18";
      expect(readEditionWire64(input)).toBeUndefined();
    }));

  it("preserves tag order, duplicates, defaults, case and malformed-to-valid mutations", () =>
    counted((calls) => {
      const input = fixture();
      const first = readEditionWire64(input)!;
      input.rumor.tags.reverse();
      expect(readEditionWire64(input)).toEqual(first);
      expect(calls()).toBe(2);
      input.rumor.tags.push(["ev", "1"]);
      expect(readEditionWire64(input)).toBeUndefined();
      input.rumor.tags.pop();
      expect(readEditionWire64(input)).toEqual(first);
      input.rumor.tags = input.rumor.tags.filter(([name]) => name !== "ev");
      expect(readEditionWire64(input)!.version).toBe(1n);
      input.rumor.tags.push(["ev"]);
      expect(readEditionWire64(input)).toBeUndefined();
      tag(input, "ev").push("1");
      tag(input, "eid")[1] = "CD".repeat(32);
      expect(readEditionWire64(input)!.eid).toBe("cd".repeat(32));
      tag(input, "vac")[2] = "01";
      expect(readEditionWire64(input)!.vac).toBeUndefined();
      tag(input, "vac")[2] = "2";
      expect(readEditionWire64(input)!.vac?.[1]).toBe("2");
      input.rumor.kind = 1;
      expect(readEditionWire64(input)).toBeUndefined();
      input.rumor.kind = 3308;
      expect(readEditionWire64(input)).toBeDefined();
    }));

  it("does not serialize malformed runtime objects or trust array toJSON", () =>
    counted(() => {
      const input = fixture();
      const cyclic: unknown[] = [];
      cyclic.push(cyclic);
      input.rumor.tags = [cyclic] as string[][];
      expect(readEditionWire64(input)).toBeUndefined();
      input.rumor.tags = [[1n]] as unknown as string[][];
      expect(readEditionWire64(input)).toBeUndefined();
      input.rumor.tags = fixture().rumor.tags;
      Object.assign(input.rumor.tags, { toJSON: () => [] });
      const first = readEditionWire64(input)!;
      tag(input, "ev")[1] = "2";
      expect(readEditionWire64(input)!.version).toBe(2n);
      expect(readEditionWire64(input)!.hash).not.toBe(first.hash);
      expect(readEditionWire64(input, null as unknown as string)).toBeUndefined();
      expect(readEditionWire64(input)).toBeDefined();
    }));

  it("validates ignored tags before lookup and includes them in the wire identity", () =>
    counted((calls) => {
      const input = fixture();
      const first = readEditionWire64(input);
      input.rumor.tags.push(["ignored", "valid"]);
      expect(readEditionWire64(input)).toEqual(first);
      expect(calls()).toBe(2);
      input.rumor.tags.at(-1)![1] = null as unknown as string;
      expect(readEditionWire64(input)).toBeUndefined();
      input.rumor.tags.at(-1)![1] = "valid";
      expect(readEditionWire64(input)).toEqual(first);
      expect(calls()).toBe(2);
    }));

  it("bypasses out-of-type null/undefined/NaN values without aliasing accepted wire", () =>
    counted(() => {
      const input = fixture();
      const omitted = { rumor: input.rumor };
      expect(readEditionWire64(omitted)).toBeDefined();
      expect(readEditionWire64(omitted, null as unknown as string)).toBeUndefined();
      expect(readEditionWire64(omitted, NaN as unknown as string)).toBeUndefined();
      input.author = null as unknown as string;
      expect(readEditionWire64(input)).toBeDefined();
      input.author = NaN as unknown as string;
      expect(readEditionWire64(input)).toBeUndefined();
      input.author = AUTHOR;
      input.rumor.pubkey = null as unknown as string;
      expect(readEditionWire64(input)).toBeUndefined();
      input.rumor.pubkey = AUTHOR;
      input.rumor.content = { toJSON: () => '{"name":"Synthetic"}' } as unknown as string;
      expect(readEditionWire64(input)).toBeUndefined();
      input.rumor.content = fixture().rumor.content;
      expect(readEditionWire64(input)).toBeDefined();
      // Legacy parsing does not consume the signer; bypassing malformed runtime types must not reject it.
      input.rumor.tags = input.rumor.tags.filter(([name]) => name !== "eh");
      input.author = NaN as unknown as string;
      expect(readEditionWire64(input)?.marked).toBe(false);
    }));

  it("does not retain failed parses or let them evict successful wire", () =>
    counted((calls) => {
      const input = fixture();
      readEditionWire64(input);
      for (let i = 0; i < 2048; i++) {
        const invalid = fixture();
        tag(invalid, "ev")[1] = `invalid-${i}`;
        expect(readEditionWire64(invalid)).toBeUndefined();
      }
      readEditionWire64(input);
      expect(calls()).toBe(1);
    }));

  it("returns fresh mutable results and citation tuples on both APIs, including misses", () =>
    counted((calls) => {
      const input = fixture();
      const first = readEditionWire64(input)!;
      const expected = structuredClone(first);
      first.eid = OTHER;
      first.version = 9n;
      first.binding = OTHER;
      first.vac![0] = OTHER;
      const second = readEditionWire64(input)!;
      expect(second).toEqual(expected);
      expect(second).not.toBe(first);
      expect(second.vac).not.toBe(first.vac);
      const legacy = readEditionWire(input)!;
      legacy.vac![1] = "9";
      expect(readEditionWire(input)!.vac?.[1]).toBe("2");
      expect(calls()).toBe(1);
    }));

  it("invalidates on backend installation and reset, even when capabilities are identical", () => {
    const original = getCryptoBackend();
    let hashes = 0;
    const backend = {
      ...original,
      sha256: (bytes: Uint8Array) => {
        hashes++;
        return original.sha256(bytes);
      },
    };
    try {
      const input = fixture();
      setCryptoBackend(backend);
      readEditionWire64(input);
      readEditionWire64(input);
      expect(hashes).toBe(1);
      setCryptoBackend(backend);
      readEditionWire64(input);
      expect(hashes).toBe(2);
      resetCryptoBackend();
      const reset = readEditionWire64(input);
      setCryptoBackend(backend);
      expect(readEditionWire64(input)).toEqual(reset);
      expect(hashes).toBe(3);
    } finally {
      setCryptoBackend(original);
    }
  });

  it("evicts by count independently of the payload budget", () =>
    counted((calls) => {
      const first = fixture();
      readEditionWire64(first);
      for (let i = 0; i < CACHE_ENTRIES; i++) {
        const input = fixture();
        input.rumor.content = String(i);
        readEditionWire64(input);
      }
      expect(calls()).toBe(CACHE_ENTRIES + 1);
      readEditionWire64(first);
      expect(calls()).toBe(CACHE_ENTRIES + 2);
    }));

  it("evicts by payload budget before the count cap and bypasses oversized entries", () =>
    counted((calls) => {
      const first = fixture();
      readEditionWire64(first);
      const body = "x".repeat(64 * 1024);
      // Each entry retains more than its UTF-16 body, so this overflows the budget well under the count cap.
      const fill = Math.ceil(CACHE_BYTES / (body.length * 2)) + 1;
      expect(fill).toBeLessThan(CACHE_ENTRIES);
      for (let i = 0; i < fill; i++) {
        const input = fixture();
        input.rumor.content = `${i}${body}`;
        readEditionWire64(input);
      }
      expect(calls()).toBe(fill + 1);
      readEditionWire64(first);
      expect(calls()).toBe(fill + 2);
      const huge = fixture();
      huge.rumor.content = "x".repeat(256 * 1024);
      expect(readEditionWire64(huge)).toEqual(readEditionWire64(huge));
      expect(calls()).toBe(fill + 4);
      readEditionWire64(first);
      expect(calls()).toBe(fill + 4);
    }));
});
