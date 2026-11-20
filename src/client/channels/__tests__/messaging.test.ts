import { expect } from "@std/expect";
import { it } from "@std/testing/bdd";
import { createLegacyCommunity } from "../../../helpers/__tests__/test-utils.ts";
import { foldControl } from "../../../helpers/control.ts";
import { deriveBaseKeys, deriveChannelPlanes } from "../../../helpers/keys.ts";
import type { JoinMaterial } from "../../../types.ts";
import { deferred } from "../../__tests__/test-utils.ts";
import { CommunityMessaging } from "../messaging.ts";
import { of } from "rxjs";

it("an upload finished after rotation cannot publish under a new root or epoch", async () => {
  const { material, generalChannelId: id } = await createLegacyCommunity({
    ownerPubkey: "01".repeat(32),
    name: "coordinate",
    relays: [],
  });
  let selected: JoinMaterial = material;
  const started = deferred<void>();
  const release = deferred<void>();
  let sent = 0;
  const messaging = new CommunityMessaging({
    authority: {
      get current() {
        const channels = [{ channel_id: id, name: "General", private: false }];
        return {
          revision: selected.root_epoch,
          material: selected,
          baseKeys: deriveBaseKeys(selected),
          planes: deriveChannelPlanes(selected, channels),
          state: { ...foldControl([], selected), channels },
        };
      },
    },
    channels: {
      forChannel: () => ({
        effects: () => Promise.resolve({ rumors: [], complete: true }),
        effects$: () => of({ rumors: [], complete: true }),
        retainedTargets: () => Promise.resolve([]),
      }),
    },
    editions: { pubkey: material.owner, vacFor: () => Promise.resolve(undefined) },
    privateWrites: { assertPrivateWrite() {} },
    publisher: {
      publish: async (_target, _draft, opts) => {
        opts?.assertCurrent?.();
        sent++;
        return "rumor";
      },
    },
    uploader: {
      upload: async () => {
        started.resolve();
        await release.promise;
        return { url: "https://media.invalid/test" };
      },
    },
  });
  const operation = messaging.sendMessage(id, "attachment", undefined, [new Blob(["test"])]);
  const result = expect(operation).rejects.toThrow("channel binding changed before publication");
  await started.promise;
  selected = { ...material, community_root: "23".repeat(32), root_epoch: 1 };
  release.resolve();
  await result;
  expect(sent).toBe(0);
});
