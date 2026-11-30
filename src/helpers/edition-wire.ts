import { hexToBytes, utf8ToBytes } from "@noble/hashes/utils.js";
import type { DecodedEvent, EditionVersion } from "../types.ts";
import { editionHash } from "./crypto.ts";
import { getCryptoBackend } from "./crypto-backend.ts";
import { parseEditionVersion } from "./edition-version.ts";

const HEX = /^[0-9a-f]{64}$/i;
const UNSIGNED = /^(0|[1-9][0-9]*)$/;
const TAGS = new Set(["vsk", "eid", "ev", "ep", "vac", "eh", "eb"]);

/** Canonical edition headers and the hash of the exact signed content. */
export interface EditionWire {
  vsk: number;
  eid: string;
  version: EditionVersion;
  prevHash?: string;
  hash: string;
  marked: boolean;
  binding?: string;
  vac?: [string, string, string];
}

/** Lossless structural wire representation for u64 chain counters. */
export type EditionWire64 = Omit<EditionWire, "version"> & { version: bigint };

const U64_MAX = (1n << 64n) - 1n;
/** Entry cap of the shared parse cache; shared across communities, so it leaves room for repeated scans of large rosters. */
export const CACHE_ENTRIES: number = 16384;
/** Retained-byte budget of the shared parse cache: UTF-16 key storage plus a conservative allowance per result. */
export const CACHE_BYTES: number = 64 * 1024 * 1024;
const CACHE_ENTRY_BYTES = 256 * 1024;
const RESULT_BYTES = 2048;
const wires = new Map<string, EditionWire64>();
let retainedBytes = 0;
let provider = getCryptoBackend();

function copyWire(wire: EditionWire64): EditionWire64 {
  return { ...wire, vac: wire.vac && [...wire.vac] };
}

/**
 * Key only ordinary wire values, preserving tag order, duplicates and exact spellings.
 * Oversized or non-wire runtime inputs use the uncached parser, without new refusal rules.
 */
function cacheKey(
  input: Pick<DecodedEvent, "rumor"> & Partial<Pick<DecodedEvent, "author">>,
  expectedBinding: string | undefined,
): string | undefined {
  const r = input?.rumor;
  if (
    !r || r.kind !== 3308 || typeof r.content !== "string" || !Array.isArray(r.tags) ||
    typeof r.pubkey !== "string" || (input.author !== undefined && typeof input.author !== "string") ||
    (expectedBinding !== undefined && typeof expectedBinding !== "string") ||
    r.content.length * 2 > CACHE_ENTRY_BYTES || r.tags.length > CACHE_ENTRY_BYTES / 16
  ) return;
  let characters = r.content.length + r.pubkey.length + (input.author?.length ?? 0) +
    (expectedBinding?.length ?? 0);
  if (characters * 2 > CACHE_ENTRY_BYTES) return;
  const tags: string[][] = [];
  for (const tag of r.tags) {
    if (!Array.isArray(tag) || tag.length > CACHE_ENTRY_BYTES / 16) return;
    for (const value of tag) {
      if (typeof value !== "string") return;
      characters += value.length + 3;
    }
    if (characters * 2 > CACHE_ENTRY_BYTES) return;
    // Do not invoke a caller-supplied array toJSON while building the identity.
    tags.push(Array.from(tag));
  }
  const key = JSON.stringify([expectedBinding, input.author, r.kind, r.pubkey, tags, r.content]);
  return key.length * 2 + RESULT_BYTES <= CACHE_ENTRY_BYTES ? key : undefined;
}

/**
 * Read CORD-04 §1 from a previously authenticated rumor. An optional expected binding
 * restricts marked editions to the community being folded; standalone chain readers
 * can recompute the hash without assuming where the edition was delivered.
 */
export function readEditionWire(
  input: Pick<DecodedEvent, "rumor"> & Partial<Pick<DecodedEvent, "author">>,
  expectedBinding?: string,
): EditionWire | undefined {
  const wire = readEditionWire64(input, expectedBinding);
  if (wire) return { ...wire, version: parseEditionVersion(wire.version)! };
  return undefined;
}

/** Read the exact wire counter rather than projecting it to the legacy number API. */
export function readEditionWire64(
  input: Pick<DecodedEvent, "rumor"> & Partial<Pick<DecodedEvent, "author">>,
  expectedBinding?: string,
): EditionWire64 | undefined {
  const current = getCryptoBackend();
  if (current !== provider) {
    wires.clear();
    retainedBytes = 0;
    provider = current;
  }
  const key = cacheKey(input, expectedBinding);
  if (key === undefined) return parseEditionWire64(input, expectedBinding);
  let parsed = wires.get(key);
  if (!parsed) {
    parsed = parseEditionWire64(input, expectedBinding);
    if (!parsed) return;
    const bytes = key.length * 2 + RESULT_BYTES;
    while (wires.size && (wires.size >= CACHE_ENTRIES || retainedBytes + bytes > CACHE_BYTES)) {
      const first = wires.keys().next().value!;
      wires.delete(first);
      retainedBytes -= first.length * 2 + RESULT_BYTES;
    }
    wires.set(key, parsed);
    retainedBytes += bytes;
  }
  // Never retain caller-owned source objects or expose the cache's mutable vac tuple.
  return copyWire(parsed);
}

function parseEditionWire64(
  input: Pick<DecodedEvent, "rumor"> & Partial<Pick<DecodedEvent, "author">>,
  expectedBinding?: string,
): EditionWire64 | undefined {
  const r = input?.rumor;
  if (!r || r.kind !== 3308 || typeof r.content !== "string" || !Array.isArray(r.tags)) return;
  const tags = new Map<string, string[]>();
  for (const t of r.tags) {
    if (!Array.isArray(t) || t.some((value) => typeof value !== "string")) return;
    if (!TAGS.has(t[0])) continue;
    if (tags.has(t[0])) return;
    tags.set(t[0], t);
  }
  const rawVsk = tags.get("vsk")?.[1];
  const rawEid = tags.get("eid")?.[1];
  const rawVersion = tags.get("ev")?.[1] ?? (tags.has("ev") ? "" : "1");
  const rawPrev = tags.get("ep")?.[1] ?? (tags.has("ep") ? "" : undefined);
  if (
    !rawVsk || !UNSIGNED.test(rawVsk) || !rawEid || !HEX.test(rawEid) ||
    !UNSIGNED.test(rawVersion) || (rawPrev !== undefined && !HEX.test(rawPrev))
  ) return;
  const vsk = Number(rawVsk);
  if (!Number.isSafeInteger(vsk) || rawVersion.length > 20) return;
  const version = BigInt(rawVersion);
  if (version > U64_MAX) return;
  const marked = tags.has("eh");
  const binding = marked ? tags.get("eb")?.[1]?.toLowerCase() : undefined;
  const signer = input.author ?? r.pubkey;
  if (marked) {
    if (
      tags.get("eh")?.[1] !== "2" || !binding || !HEX.test(binding) ||
      (expectedBinding !== undefined && binding !== expectedBinding) ||
      typeof signer !== "string" || !HEX.test(signer) || r.pubkey !== signer
    ) return;
  } else if (vsk >= 13) return;
  const eid = rawEid.toLowerCase();
  const prevHash = rawPrev?.toLowerCase();
  const vac = tags.get("vac");
  return {
    vsk,
    eid,
    version,
    prevHash,
    hash: editionHash(
      hexToBytes(eid),
      version,
      prevHash ? hexToBytes(prevHash) : undefined,
      utf8ToBytes(r.content),
      marked ? hexToBytes(signer) : undefined,
    ),
    marked,
    binding,
    vac: vac && vac.length >= 4 && HEX.test(vac[1]) && UNSIGNED.test(vac[2]) &&
        vac[2].length <= 20 && BigInt(vac[2]) <= U64_MAX && HEX.test(vac[3])
      ? [vac[1].toLowerCase(), vac[2], vac[3].toLowerCase()]
      : undefined,
  };
}
