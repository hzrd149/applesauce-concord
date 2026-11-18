import { hexToBytes, utf8ToBytes } from "@noble/hashes/utils.js";
import type { DecodedEvent, EditionVersion } from "../types.ts";
import { editionHash } from "./crypto.ts";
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
