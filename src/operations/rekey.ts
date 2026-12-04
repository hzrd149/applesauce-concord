// CORD-06 Rekey rumor operations: one chunk of per-recipient rekey blobs.
// Composed into kind 3303 rumor templates by buildRekeyRumors in ../helpers/rekey.ts.

import type { EventOperation } from "applesauce-core/factories";
import { modifyPublicTags } from "applesauce-core/operations";
import { addNameValueTag, setSingletonTag } from "applesauce-core/operations/tag/common";
import { bytesToHex } from "@noble/hashes/utils.js";
import type { RekeyBlob, RekeyRotation } from "../helpers/rekey.ts";
import { rekeyScopeId } from "../helpers/rekey.ts";
import { splitTime } from "../helpers/stream.ts";

/** Guard the 1-based `chunk` index contract (CORD-06 §1). */
function assertChunkIndex(index: number, count: number): void {
  if (!Number.isInteger(index) || !Number.isInteger(count) || count < 1 || index < 1 || index > count) {
    throw new RangeError(`chunk index must be 1-based within 1..${count} (got ${index})`);
  }
}

/**
 * Fill one chunk of a rotation: its blobs + the rotation-machinery tags. `created_at` and
 * the `ms` tag come from one clock read via {@link splitTime}, so every chunk's
 * `created_at * 1000 + ms` is the same true time (CORD-02 §4, CORD-06 §1).
 */
export function includeRekeyChunk(
  rotation: RekeyRotation,
  blobs: RekeyBlob[],
  index: number,
  count: number,
  ms: number = Date.now(),
): EventOperation {
  assertChunkIndex(index, count);
  if (rotation.sever && rotation.scope.kind !== "root") {
    throw new Error("only base rotations can sever invite links");
  }
  const { created_at, ms: remainder } = splitTime(ms);
  const scopeHex = bytesToHex(rekeyScopeId(rotation.scope));
  const tags = modifyPublicTags(
    setSingletonTag(["scope", scopeHex]),
    setSingletonTag(["newepoch", rotation.newEpoch.toString()]),
    setSingletonTag(["prevepoch", rotation.prevEpoch.toString()]),
    setSingletonTag(["prevcommit", rotation.prevCommit]),
    addNameValueTag(["chunk", String(index), String(count)], false),
    setSingletonTag(["ms", String(remainder)]),
    // A non-owner rotation cites the Grant it acts under (CORD-04 `vac`, D-08),
    // mirroring includeKickTarget/vacFor; the owner omits it entirely.
    rotation.vac ? addNameValueTag(["vac", ...rotation.vac], false) : undefined,
    rotation.sever ? setSingletonTag(["sever", "1"]) : undefined,
  );
  return async (draft) => ({ ...(await tags(draft)), created_at, content: JSON.stringify(blobs) });
}
