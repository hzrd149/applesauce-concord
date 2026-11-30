import { describe, it } from "@std/testing/bdd";
import { expect } from "@std/expect";

import { mintInvite, revokeInvite } from "@/operations/invite-list.ts";
import type { InviteListInvite } from "@/types.ts";

const entry = (token: string): InviteListInvite => ({
  token,
  signer_sk: "sk-" + token,
  community_id: "cid",
  url: "https://x/invite/" + token,
  created_at: 1,
});

describe("invite list operations", () => {
  it("mintInvite merges an entry, leaving tombstones untouched", () => {
    const next = mintInvite(entry("a"))([], []);
    expect(next.invites.map((e) => e.token)).toEqual(["a"]);
    expect(next.tombstones).toEqual([]);
  });

  it("revokeInvite unions a terminal tombstone, leaving entries untouched", () => {
    const invites = mintInvite(entry("a"))([], []).invites;
    const next = revokeInvite("a", "cid")(invites, []);
    expect(next.invites.map((e) => e.token)).toEqual(["a"]);
    expect(next.tombstones).toEqual([{ token: "a", community_id: "cid" }]);
  });
});
