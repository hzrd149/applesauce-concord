import type { JoinMaterial } from "../../types.ts";

/** Compare the whole accepted read coordinate, independent of locally enriched credentials. */
export function sameMaterialCoordinate(left: JoinMaterial, right: JoinMaterial): boolean {
  const fields = ["community_id", "owner", "owner_salt", "community_root", "root_epoch", "control_pk"] as const;
  return fields.every((field) => left[field] === right[field]);
}
