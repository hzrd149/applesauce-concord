import { it } from "@std/testing/bdd";
import { expect } from "@std/expect";
import { PrivateKeySigner } from "applesauce-signers";
import { generateSecretKey } from "applesauce-core/helpers/keys";
import { ConcordCommunityListSync } from "@/client/community-list/sync.ts";
import { encodeCommunityListFragment } from "@/helpers/community-list-wire.ts";

it("cached fragments remain locked until requested and never replace authentication or relay read evidence", async () => {
  const signer = new PrivateKeySigner(generateSecretKey());
  const plaintext = encodeCommunityListFragment({ frags: 1, entries: [], tombstones: [] });
  const event = await signer.signEvent({
    kind: 33302,
    tags: [["d", "0"]],
    created_at: 1,
    content: await signer.nip44!.encrypt(await signer.getPublicKey(), plaintext),
  });
  let reads = 0;
  let decrypts = 0;
  signer.nip44!.decrypt = () => {
    decrypts++;
    throw new Error("signer must not be called");
  };
  const sync = new ConcordCommunityListSync(signer, () => Promise.resolve(), {
    requireCompletedRead: true,
    decryptionCache: {
      getItem: () => {
        reads++;
        return plaintext;
      },
      setItem: () => {},
    },
  });
  await sync.restore([event]);
  expect(sync.locked).toBe(true);
  await sync.receive(event, false);
  expect(reads).toBe(0);
  expect(await sync.receive({ ...event, sig: "0".repeat(128) }, true)).toBe(false);
  expect(reads).toBe(0);
  await sync.receive(event, true);
  expect(sync.locked).toBe(false);
  expect(sync.status.knowledge).toBe("unknown");
  expect(decrypts).toBe(0);
  expect(reads).toBe(1);
});
