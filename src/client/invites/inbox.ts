import type { Model } from "applesauce-core/event-store";
import { kinds, type NostrEvent } from "applesauce-core/helpers/event";
import { unixNow } from "applesauce-core/helpers/time";
import { watchEventsUpdates } from "applesauce-core/observable";
import { isGiftWrapUnlocked } from "applesauce-common/helpers/gift-wrap";
import { isInviteBundleExpired } from "../../helpers/invite-bundle.ts";
import { combineLatest, map, type Observable, of } from "rxjs";

import {
  type DirectInviteRumor,
  getDirectInviteBundle,
  isValidDirectInvite,
  readDirectInviteRumor,
} from "../../helpers/direct-invite.ts";

/** The user's CORD-05 §6 Direct Invites, folded from the gift wraps addressed to them. */
export interface DirectInviteInbox {
  /** Locked wraps indexed as Direct Invites (`k:3313`) that are not dismissed, newest first: invites waiting to be
   *  unlocked. Untagged wraps only show up once decrypted, because their kind is unknown until then. */
  pending: NostrEvent[];
  /** Decrypted invites with a valid bundle that are neither dismissed nor expired, newest first. */
  invites: DirectInviteRumor[];
  /** Every decrypted invite with a valid bundle, including dismissed and expired ones, newest first. */
  all: DirectInviteRumor[];
  /** The dismissed wrap and invite ids this inbox was folded with. */
  dismissed: ReadonlySet<string>;
}

/** Newest first, with the wrap id breaking ties so equal timestamps keep a stable order across reloads. */
function newestFirst(a: NostrEvent, b: NostrEvent): number {
  return b.created_at - a.created_at || a.id.localeCompare(b.id);
}

/**
 * Folds the gift wraps addressed to `pubkey` in an encrypted-envelope store into the user's Direct Invites (CORD-05
 * §6). A wrap counts once any reader, such as a shared gift wrap receiver, has decrypted it: its rumor must be a valid
 * kind 3313 invite within the CORD-02 Appendix B plaintext ceiling. Every wrap is re-checked locally, since relays and
 * other store writers are not trusted to honor filters. A dismissal matches either the wrap id or the invite (rumor)
 * id, so dismissing an invite also hides it when it arrives again in another wrap. Emits rumors; cast them with
 * `castEvent(rumor, ConcordDirectInvite, store)` for the inviter profile and bundle accessors.
 * @param pubkey The recipient whose inbox to fold.
 * @param dismissed The current dismissed wrap and invite ids, defaulting to none.
 */
export function ConcordDirectInvitesModel(
  pubkey: string,
  dismissed: Observable<ReadonlySet<string>> = of(new Set<string>()),
): Model<DirectInviteInbox, NostrEvent> {
  return (store) => {
    const wraps$ = store
      .timeline({ kinds: [kinds.GiftWrap], "#p": [pubkey] }, { batchWindow: false })
      .pipe(watchEventsUpdates(store));

    // Unlocked wraps that are not valid invites (ordinary NIP-17 messages) never become invites; skip them on later
    // emissions instead of re-reading their plaintext.
    const ignored = new Set<string>();
    return combineLatest([wraps$, dismissed]).pipe(
      map(([wraps, hidden]) => {
        const pending: NostrEvent[] = [];
        const all: DirectInviteRumor[] = [];
        const invites: DirectInviteRumor[] = [];
        const now = unixNow();
        const seen = new Set<string>();
        const candidates: { wrap: NostrEvent; rumor?: DirectInviteRumor }[] = [];

        for (const wrap of wraps) {
          if (ignored.has(wrap.id)) continue;
          // A locked wrap waits for an unlock; an unlocked one that is not a valid invite never becomes one.
          // Armada's id-less invite rumors leave applesauce's unlock flag unset even once both layers are open.
          const rumor = readDirectInviteRumor(wrap);
          if (!rumor && !isGiftWrapUnlocked(wrap)) {
            if (isValidDirectInvite(wrap)) candidates.push({ wrap });
            continue;
          }
          if (!rumor || !getDirectInviteBundle(rumor)) {
            ignored.add(wrap.id);
            continue;
          }
          candidates.push({ wrap, rumor });
        }

        for (const { wrap, rumor } of candidates.sort((a, b) => newestFirst(a.wrap, b.wrap))) {
          if (!rumor) {
            if (!hidden.has(wrap.id)) pending.push(wrap);
            continue;
          }
          if (seen.has(rumor.id)) continue;
          seen.add(rumor.id);
          const bundle = getDirectInviteBundle(rumor)!;

          all.push(rumor);
          const isDismissed = hidden.has(wrap.id) || hidden.has(rumor.id);
          const isExpired = isInviteBundleExpired(bundle, now);
          if (!isDismissed && !isExpired) invites.push(rumor);
        }

        return { pending, invites, all, dismissed: hidden };
      }),
    );
  };
}
