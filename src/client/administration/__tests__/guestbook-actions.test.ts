import { expect } from "@std/expect";
import { it } from "@std/testing/bdd";
import { createLegacyCommunity } from "../../../helpers/__tests__/test-utils.ts";
import { foldControl } from "../../../helpers/control.ts";
import { NICKNAME_KIND } from "../../../helpers/guestbook-policy.ts";
import { deriveBaseKeys, deriveChannelPlanes } from "../../../helpers/keys.ts";
import type { JoinMaterial } from "../../../types.ts";
import { deferred } from "../../__tests__/test-utils.ts";
import { GuestbookActions } from "../guestbook-actions.ts";

it("Guestbook nickname is bound to its accepted scope at the publication boundary", async () => {
  const { material } = await createLegacyCommunity({ ownerPubkey: "01".repeat(32), name: "Example", relays: [] });
  let current: JoinMaterial = material;
  const sent = deferred<void>(), release = deferred<void>();
  const actions = new GuestbookActions({
    get current() {
      return {
        revision: current.root_epoch,
        material: current,
        baseKeys: deriveBaseKeys(current),
        planes: deriveChannelPlanes(current, []),
        state: foldControl([], current),
      };
    },
  }, {
    pubkey: material.owner,
    vacFor: () => Promise.reject(new Error("self-rename does not need a VAC")),
  }, {
    publish: async (target, draft, opts) => {
      expect(target).toEqual({ plane: "guestbook" });
      expect(draft).toMatchObject({ kind: NICKNAME_KIND, content: "Alice" });
      sent.resolve();
      await release.promise;
      opts?.assertCurrent?.();
      return "rumor";
    },
  });
  const result = expect(actions.setNickname("  Alice ")).rejects.toThrow("Guestbook scope changed");
  await sent.promise;
  current = { ...material, community_root: "23".repeat(32), root_epoch: 1 };
  release.resolve();
  await result;
});
