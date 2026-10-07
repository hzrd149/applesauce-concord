// Example-only User getter types: JSR forbids ambient augmentations in published
// source. `session.ts` imports this; @applesauce/concord/casts registers the runtime getters.
import type { ChainableObservable } from "applesauce-core/observable";
import type { ConcordCommunityList, ConcordInviteList } from "@applesauce/concord/casts";

declare module "applesauce-core/casts" {
  interface User {
    /** The user's Concord Community List event (kind 13302), if present in the event store. */
    readonly concordCommunityList$: ChainableObservable<ConcordCommunityList | undefined>;
    /** The user's Concord Invite List event (kind 13303), if present in the event store. */
    readonly concordInviteList$: ChainableObservable<ConcordInviteList | undefined>;
  }
}
