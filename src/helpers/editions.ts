// CORD-04 Control-Plane edition hashing.
//
// An edition is a kind 3308 rumor carrying the edition machinery in tags (built
// by ../operations/control.ts + ../factories/control.ts). It rides a PLAINTEXT
// seal (kind 20014) so a Refounding can re-wrap the signed edition into a new
// epoch with its signature intact.

import { hexToBytes, utf8ToBytes } from "@noble/hashes/utils.js";
import { isHexKey } from "applesauce-core/helpers/string";
import { editionHash } from "./crypto.ts";
import type { DecodedEvent, EditionVersion } from "../types.ts";
import { readEditionWire } from "./edition-wire.ts";
import { parseEditionVersion } from "./edition-version.ts";

/** The fields an edition's hash is computed over. `vac` is authority machinery
 *  that rides the rumor's tags rather than the hash preimage, which is why
 *  {@link computeEditionHash} takes an `Omit<EditionInput, "vac">`. */
export interface EditionInput {
  /** The entity's value-schema kind — which document this edition carries. */
  vsk: number;
  /** The entity coordinate this edition versions: 32-byte hex. */
  eid: string;
  /** This edition's version, counting from 1. Highest wins, downgrades refused. */
  version: EditionVersion;
  /** The previous edition_hash, hex. Omitted on the first edition, which is what
   *  roots the per-entity hash chain. */
  prevHash?: string;
  /** The entity's state as a JSON string. Hashed verbatim, so re-serializing the
   *  same state differently yields a different edition hash. */
  content: string;
  /** For a marked edition, the verified signer whose key is hashed after the content (CORD-04 §1). */
  signer?: string;
  /** Community ID; when supplied, the draft carries the marked-edition tags (CORD-04 §1). */
  communityId?: string;
  /** The author's Grant citation `[eid, version, edition hash]` — omitted for the
   *  owner, whose authority the community_id already proves. */
  vac?: [string, string, string];
}

/** Compute an edition's hash — what the next edition's `ep` will cite. */
export function computeEditionHash(input: Omit<EditionInput, "vac">): string {
  if ((input.communityId !== undefined || input.vsk >= 13) && !input.signer) {
    throw new Error("the marked edition hash requires the signer");
  }
  const version = parseEditionVersion(input.version);
  if (version === undefined) throw new RangeError("edition version is outside u64");
  return editionHash(
    hexToBytes(input.eid),
    BigInt(version),
    input.prevHash ? hexToBytes(input.prevHash) : undefined,
    utf8ToBytes(input.content),
    input.signer === undefined ? undefined : hexToBytes(input.signer),
  );
}

/** A citation of one exact edition: `[eid, version, edition_hash]`. All three are
 *  strings because the citation travels as a `vac` tag's values. */
export type EditionPin = [eid: string, version: string, hash: string];

/** The outcome of resolving an {@link EditionPin}. Total by construction — an
 *  unresolvable citation is classified rather than thrown, so one bad citation
 *  cannot abort a fold. `missing` may still resolve once more history syncs;
 *  `mismatch` means that version exists but hashes differently, which is why the
 *  two are distinguished rather than collapsed into one failure. */
export type EditionPinResult =
  | { kind: "matched"; edition: DecodedEvent }
  | { kind: "missing"; eid: string; version: EditionVersion }
  | { kind: "mismatch"; eid: string; version: EditionVersion }
  | { kind: "malformed" };

/** Resolve an exact CORD-04 `(coordinate, version, edition_hash)` citation. */
export function resolveEditionPin(
  editions: Iterable<DecodedEvent>,
  pin: EditionPin,
  expectedBinding?: string,
): EditionPinResult {
  if (!Array.isArray(pin) || pin.length !== 3) return { kind: "malformed" };
  const [eid, versionText, expectedHash] = pin;
  if (
    typeof eid !== "string" || !isHexKey(eid) || typeof versionText !== "string" ||
    !/^[1-9][0-9]*$/.test(versionText) || typeof expectedHash !== "string" || !isHexKey(expectedHash)
  ) return { kind: "malformed" };
  const version = parseEditionVersion(versionText);
  if (version === undefined) return { kind: "malformed" };

  let foundVersion = false;
  for (const edition of editions) {
    const wire = readEditionWire(edition, expectedBinding);
    if (!wire || wire.eid !== eid.toLowerCase() || wire.version !== version) continue;
    foundVersion = true;
    if (wire.hash === expectedHash.toLowerCase()) return { kind: "matched", edition };
  }
  return foundVersion ? { kind: "mismatch", eid, version } : { kind: "missing", eid, version };
}
