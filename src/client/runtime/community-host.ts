// What a managing client lends each community engine it builds, beside the public options. Internal: not exported from
// any barrel; a standalone community omits it.

import type { JoinMaterial } from "../../types.ts";
import type { ConcordInviteLink } from "../invites/types.ts";
import type { AccountCleanupCoordinator } from "../storage/cleanup-coordinator.ts";
import type { CommunityClock } from "./clock.ts";
import type { CommunityLifecycle } from "./community-lifecycle.ts";
import type { CommunityEnvironment } from "./environment.ts";
import type { RekeyDecryptionCache } from "./rekey-decryption.ts";
import type { PublicationJournal } from "./publisher.ts";
import type { Observable } from "rxjs";

/** The internal second constructor parameter of `ConcordCommunity`. */
export interface CommunityHost {
  /** The account's shared cleanup owner; omitted, the community builds its own with the same policy. */
  cleanup?: AccountCleanupCoordinator;
  /** The resolved environment, read instead of the matching options and never released by the community. */
  environment?: CommunityEnvironment;
  /** Only a private, unregistered founding engine receives this persistence boundary. */
  creationJournal?: PublicationJournal;
  /** Base-rekey decryptions shared for the owning client's current session. */
  rekeyDecryptions?: RekeyDecryptionCache;
  /** Expose accepted account material after the ledger revalidates the save. */
  materialInstalled?: (material: JoinMaterial) => void;
  /** `"owner"`: after a removal the community leaves its local data to the owner, which deletes it inside its
   *  membership commit. Defaults to `"automatic"`. */
  removalCleanup?: "automatic" | "owner";
  /** The user's invite links for a community, signer secrets included; after adopting a Refounding the community
   *  re-posts the live ones' bundles from the fresh material (CORD-05 §2). */
  inviteLinks?: (communityId: string) => readonly ConcordInviteLink[];
  /** Emits when account links become available, including after a late unlock. */
  inviteLinks$?: Observable<readonly ConcordInviteLink[]>;
  /** A test may pass the lifecycle to observe teardown. */
  lifecycle?: CommunityLifecycle;
  /** The one clock every Control fold of this community judges time-bounded evidence against; the wall clock. */
  clock?: CommunityClock;
}
