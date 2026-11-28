import type { ConcordCommunityAdminOptions } from "@/client/administration/admin.ts";

/** A Control-edition fixture must fail if it reaches an unrelated effect. */
export function unusedAdminEffects(): Pick<
  ConcordCommunityAdminOptions,
  "actions" | "publishGuestbook" | "publishDissolution"
> {
  const unexpected = (): never => {
    throw new Error("Unexpected administration action");
  };
  return {
    actions: {
      setChannelPrivacy: unexpected,
      rotateChannel: unexpected,
      banMembers: unexpected,
      ban: unexpected,
      unban: unexpected,
      createInvite: unexpected,
      revokeInvite: unexpected,
      grantChannelAccess: unexpected,
      refound: unexpected,
      discardPendingRefounding: unexpected,
    },
    publishGuestbook: unexpected,
    publishDissolution: unexpected,
  };
}
