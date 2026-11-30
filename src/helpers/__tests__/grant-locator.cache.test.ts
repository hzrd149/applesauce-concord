import { expect } from "@std/expect";
import { describe, it } from "@std/testing/bdd";
import { concordHkdf, grantLocator } from "@/helpers/crypto.ts";
import { getCryptoBackend, setCryptoBackend } from "@/helpers/crypto-backend.ts";
import { bytesToHex, hexToBytes } from "@noble/hashes/utils.js";

describe("public Grant coordinate reuse", () => {
  it("keys by byte values, isolates communities and invalidates on backend changes", () => {
    const original = getCryptoBackend();
    let calls = 0;
    const backend = {
      ...original,
      hkdf: (...args: Parameters<typeof original.hkdf>) => {
        calls++;
        return original.hkdf(...args);
      },
    };
    const cid = new Uint8Array(32).fill(1);
    const member = "ab".repeat(32);
    const expected = bytesToHex(concordHkdf(cid, "concord/grant", hexToBytes(member)));
    try {
      setCryptoBackend(backend);
      expect(grantLocator(cid, member)).toBe(expected);
      expect(grantLocator(cid.slice(), member.toUpperCase())).toBe(expected);
      expect(calls).toBe(1);
      cid[0] = 2;
      expect(grantLocator(cid, member)).not.toBe(expected);
      expect(calls).toBe(2);
      expect(() => grantLocator(cid, "ff")).toThrow();
      expect(() => grantLocator(cid, "zz".repeat(32))).toThrow();
      setCryptoBackend({ ...backend });
      expect(grantLocator(new Uint8Array(32).fill(1), member)).toBe(expected);
      expect(calls).toBe(3);
    } finally {
      setCryptoBackend(original);
    }
  });

  it("bounds retained coordinates and keeps recently used entries", () => {
    const original = getCryptoBackend();
    let calls = 0;
    const cid = new Uint8Array(32).fill(3);
    const member = (n: number) => n.toString(16).padStart(64, "0");
    try {
      setCryptoBackend({
        ...original,
        hkdf: (...args) => {
          calls++;
          return original.hkdf(...args);
        },
      });
      const first = grantLocator(cid, member(0));
      for (let n = 1; n < 4096; n++) grantLocator(cid, member(n));
      expect(calls).toBe(4096);
      expect(grantLocator(cid, member(0))).toBe(first);
      grantLocator(cid, member(4096));
      expect(grantLocator(cid, member(0))).toBe(first);
      expect(calls).toBe(4097);
      grantLocator(cid, member(1));
      expect(calls).toBe(4098);
    } finally {
      setCryptoBackend(original);
    }
  });
});
