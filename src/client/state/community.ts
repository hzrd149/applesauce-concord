import { combineLatest, distinctUntilChanged, map, type Observable } from "rxjs";
import { foldMembers, snapshotAuthorities } from "../../helpers/guestbook.ts";
import { foldGuestbookPolicy } from "../../helpers/guestbook-policy.ts";
import { resolveStanding, vacVerifier } from "../../helpers/permissions.ts";
import { type CommunityState, type DecodedEvent, type JoinMaterial, PERM, type Role } from "../../types.ts";

/** Memoize the legacy display fold and Guestbook policy for one material coordinate. */
export function membershipFold(
  material: JoinMaterial,
  nowMs: number = Date.now(),
): (control: CommunityState, guestbook: DecodedEvent[], observed: ReadonlyMap<string, number>) => CommunityState {
  let previous: {
    control: CommunityState;
    guestbook: DecodedEvent[];
    observed: ReadonlyMap<string, number>;
    state: CommunityState;
  } | undefined;

  return (control, guestbook, observed) => {
    // CORD-02 §5: newer activity cannot remove an already-present author.
    // Refold whenever authority/Guestbook changes, an author disappears, or a
    // previously absent author might cross their latest departure time.
    if (previous && previous.control === control && previous.guestbook === guestbook) {
      const changed = (author: string): boolean => {
        const before = previous!.observed.get(author);
        const after = observed.get(author);
        return before !== after && (after === undefined || (before !== undefined && after < before) ||
          (!previous!.state.members.has(author) && (author === material.owner || !control.banlist.has(author))));
      };
      const needsFold = [...previous.observed.keys()].some(changed) || [...observed.keys()].some(changed);
      if (!needsFold) {
        previous.observed = observed;
        return previous.state;
      }
    }
    const roles = new Map<string, Role>(control.roles.map((role) => [role.role_id, role]));
    const standing = (member: string) =>
      resolveStanding(member, material.owner, roles, control.grants, BigInt(control.everyone?.permissions ?? "0"));
    const state = {
      ...control,
      ...foldGuestbookPolicy(control, guestbook, Date.now()),
      members: foldMembers(
        guestbook,
        new Map(observed),
        control.banlist,
        standing,
        nowMs,
        control.everyone ? material.root_epoch > 0 ? material.refounder : undefined : snapshotAuthorities(material),
        vacVerifier(control, PERM.KICK),
        control.bannedAt,
      ),
    };
    previous = { control, guestbook, observed, state };
    return state;
  };
}

/** Compose membership from validated Control, uncropped Guestbook fold inputs and eligible activity. */
export function observeMembership(
  material: JoinMaterial,
  control$: Observable<CommunityState>,
  decodedGuestbook$: Observable<DecodedEvent[]>,
  observed$: Observable<Map<string, number>>,
  nowMs: number = Date.now(),
): Observable<CommunityState> {
  const fold = membershipFold(material, nowMs);
  return combineLatest([control$, decodedGuestbook$, observed$]).pipe(
    map(([control, guestbook, observed]) => fold(control, guestbook, observed)),
    distinctUntilChanged(),
  );
}
