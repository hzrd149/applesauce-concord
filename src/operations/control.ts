// CORD-04 Control-Plane rumor operations: editions and the dissolution
// tombstone. Composed into kind 3308 rumor templates by ../factories/control.ts.

import type { EventOperation } from "applesauce-core/factories";
import { modifyPublicTags } from "applesauce-core/operations";
import { addNameValueTag, setSingletonTag } from "applesauce-core/operations/tag/common";
import type { EditionInput } from "../helpers/editions.ts";
import { hexToBytes } from "@noble/hashes/utils.js";
import { editionBinding } from "../helpers/crypto.ts";

/** Fill an edition rumor's content + edition-machinery tags (CORD-04). */
export function includeEdition(input: EditionInput): EventOperation {
  if (input.vsk >= 13 && !input.communityId) throw new Error("this edition kind requires a community binding");
  const tags = modifyPublicTags(
    setSingletonTag(["vsk", String(input.vsk)]),
    setSingletonTag(["eid", input.eid]),
    setSingletonTag(["ev", String(input.version)]),
    input.prevHash ? setSingletonTag(["ep", input.prevHash]) : undefined,
    input.vac ? addNameValueTag(["vac", ...input.vac], false) : undefined,
    input.communityId ? setSingletonTag(["eh", "2"]) : undefined,
    input.communityId ? setSingletonTag(["eb", editionBinding(hexToBytes(input.communityId))]) : undefined,
  );
  return async (draft) => ({ ...(await tags(draft)), content: input.content });
}

/** The chainless dissolution tombstone (vsk 10), published at dissolved_pk. */
export function setDissolution(communityId: string): EventOperation {
  if (!/^[0-9a-f]{64}$/.test(communityId) || communityId === "00".repeat(32)) {
    throw new Error("dissolution requires a nonzero community id");
  }
  return async (draft) => ({ ...draft, kind: 3308, tags: [["vsk", "10"], ["eid", communityId]], content: "" });
}
