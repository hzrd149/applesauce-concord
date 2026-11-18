// CORD-04 Control-Plane rumor operations: editions and the dissolution
// tombstone. Composed into kind 3308 rumor templates by ../factories/control.ts.

import type { EventOperation } from "applesauce-core/factories";
import { modifyPublicTags } from "applesauce-core/operations";
import { addNameValueTag, setSingletonTag } from "applesauce-core/operations/tag/common";
import type { EditionInput } from "../helpers/editions.ts";
import { hexToBytes } from "@noble/hashes/utils.js";
import { editionBinding } from "../helpers/crypto.ts";
import { parseEditionVersion } from "../helpers/edition-version.ts";

/** Fill an edition rumor's content + edition-machinery tags (CORD-04). */
export function includeEdition(input: EditionInput): EventOperation {
  const version = parseEditionVersion(input.version);
  if (version === undefined || version === 0) throw new Error("invalid edition version");
  if (input.vsk >= 13 && !input.communityId) throw new Error("this edition kind requires a community binding");
  if (input.communityId) {
    const binding = editionBinding(hexToBytes(input.communityId));
    if (
      !/^[0-9a-f]{64}$/i.test(input.communityId) || !/^[0-9a-f]{64}$/i.test(input.eid) ||
      (input.prevHash !== undefined && !/^[0-9a-f]{64}$/i.test(input.prevHash))
    ) throw new Error("invalid marked edition headers");
    return async (draft) => ({
      ...draft,
      content: input.content,
      tags: [
        ["vsk", String(input.vsk)],
        ["eid", input.eid.toLowerCase()],
        ["ev", String(input.version)],
        ...(input.prevHash ? [["ep", input.prevHash.toLowerCase()]] : []),
        ...(input.vac ? [["vac", input.vac[0].toLowerCase(), input.vac[1], input.vac[2].toLowerCase()]] : []),
        ["eh", "2"],
        ["eb", binding],
      ],
    });
  }
  const tags = modifyPublicTags(
    setSingletonTag(["vsk", String(input.vsk)]),
    setSingletonTag(["eid", input.eid]),
    setSingletonTag(["ev", String(input.version)]),
    input.prevHash ? setSingletonTag(["ep", input.prevHash]) : undefined,
    input.vac ? addNameValueTag(["vac", ...input.vac], false) : undefined,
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
