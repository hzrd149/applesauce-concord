import type { CommunityState, JoinMaterial } from "../../types.ts";

/** Current Control projection and lifecycle gates for actions that disclose or mutate capabilities. */
export interface ActionAuthority {
  ready(): Promise<void>;
  current(): CommunityState;
  assertActive(): void;
  assertEffect(): void;
}

/** Local key enrichment does not move the accepted root/Control coordinate. */
export function sameActionCoordinate(a: JoinMaterial, b: JoinMaterial): boolean {
  return a.community_id === b.community_id && a.owner === b.owner && a.owner_salt === b.owner_salt &&
    a.community_root === b.community_root && a.root_epoch === b.root_epoch && a.control_pk === b.control_pk;
}
