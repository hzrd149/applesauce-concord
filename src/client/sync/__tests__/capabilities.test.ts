import { expect } from "@std/expect";
import { it } from "@std/testing/bdd";
import type { JoinMaterial } from "@/types.ts";
import { acceptedPredecessor } from "@/client/sync/capabilities.ts";

const material: JoinMaterial = {
  name: "Sparse accepted epochs",
  community_id: "01".repeat(32),
  community_root: "03".repeat(32),
  root_epoch: 3,
  owner: "04".repeat(32),
  owner_salt: "05".repeat(32),
  channels: [],
  relays: [],
};

it("sparse accepted epochs do not mistake epoch 1 for epoch 3's predecessor", () => {
  expect(acceptedPredecessor({
    ...material,
    prev_root: "02".repeat(32),
    held_roots: [{ epoch: 1, key: "01".repeat(32) }],
  })).toBeUndefined();
});

it("an exact adjacent accepted predecessor is readable without an older chain", () => {
  const previous = acceptedPredecessor({
    ...material,
    prev_root: "02".repeat(32),
    held_roots: [{ epoch: 2, key: "02".repeat(32), prev_root: "01".repeat(32) }],
  });
  expect(previous?.root_epoch).toBe(2);
  expect(previous?.community_root).toBe("02".repeat(32));
  expect(previous?.prev_root).toBe("01".repeat(32));
});

it("tentative and conflicting predecessor pairs cannot become authority", () => {
  expect(acceptedPredecessor({
    ...material,
    held_roots: [{ epoch: 2, key: "02".repeat(32), candidate_id: "candidate" }],
  })).toBeUndefined();
  expect(acceptedPredecessor({
    ...material,
    held_roots: [
      { epoch: 2, key: "02".repeat(32), control_pk: "06".repeat(32) },
      { epoch: 2, key: "02".repeat(32), control_pk: "07".repeat(32) },
    ],
  })).toBeUndefined();
});
