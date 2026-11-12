import type { Model } from "applesauce-core/event-store";
import type { Rumor } from "applesauce-core/helpers/event";
import { map } from "rxjs";

import { foldMembers, JOIN_LEAVE_KIND, KICK_KIND, SNAPSHOT_KIND, snapshotAuthorities } from "../helpers/guestbook.ts";
import { resolveStanding, vacVerifier } from "../helpers/permissions.ts";
import { PERM } from "../types.ts";
import type { CommunityState, JoinMaterial, Role } from "../types.ts";
import { decodedFromRumor } from "./utils.ts";

/** Fold a Guestbook Plane RumorStore against the supplied control snapshot.
 * For continuous control/bans/citation updates, use ConcordCommunityStateModel. */
export function ConcordMembersModel(
  material: JoinMaterial,
  control: CommunityState,
  observed: Map<string, number> = new Map(),
  nowMs: number = Date.now(),
): Model<Set<string>, Rumor> {
  return (store) =>
    store.timeline([{ kinds: [JOIN_LEAVE_KIND, KICK_KIND, SNAPSHOT_KIND] }], { batchWindow: false }).pipe(
      map((rumors) => {
        const roles = new Map<string, Role>(control.roles.map((role) => [role.role_id, role]));
        const standing = (member: string) => resolveStanding(member, material.owner, roles, control.grants);
        return foldMembers(
          rumors.map((rumor) => decodedFromRumor(rumor)),
          observed,
          control.banlist,
          standing,
          nowMs,
          snapshotAuthorities(material),
          vacVerifier(control, PERM.KICK),
          control.bannedAt,
        );
      }),
    );
}
