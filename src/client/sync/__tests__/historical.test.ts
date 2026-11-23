import { expect } from "@std/expect";
import { it } from "@std/testing/bdd";
import { generateSecretKey } from "applesauce-core/helpers/keys";
import { PrivateKeySigner } from "applesauce-signers";
import { bytesToHex, hexToBytes } from "@noble/hashes/utils.js";
import { anchoredLegacyCommunity } from "../../../helpers/__tests__/test-utils.ts";
import { foldControl } from "../../../helpers/control.ts";
import { controlKeyFor, controlSignerGroupKey } from "../../../helpers/crypto.ts";
import { controlPairScope } from "../../../helpers/keys.ts";
import { decodeReceivedWrap } from "../receive.ts";
import {
  archiveDisplacedTip,
  continuingControlVerification,
  controlBranchScope,
  controlDependencyRoots,
  explicitAncestors,
} from "../historical.ts";

it("scopes accepted same-epoch pair conflicts by exact public Control address, not field presence", async () => {
  const { material } = await anchoredLegacyCommunity(new PrivateKeySigner(generateSecretKey()), {
    name: "fork scope",
    relays: [],
  });
  const pk = controlKeyFor(material).pk;
  const equivalent = {
    ...material,
    held_roots: [{ epoch: material.root_epoch, key: material.community_root, control_pk: pk }],
  };
  expect(controlBranchScope(equivalent)).toBeUndefined();
  const split = controlSignerGroupKey(generateSecretKey(), hexToBytes(material.community_id), material.root_epoch);
  const conflicting = { ...equivalent, held_roots: [{ ...equivalent.held_roots[0], control_pk: split.pk }] };
  expect(controlBranchScope(conflicting)).toBe(controlPairScope(material));
  const forward = {
    ...material,
    root_epoch: material.root_epoch + 1,
    community_root: bytesToHex(generateSecretKey()),
    prev_root: material.community_root,
  };
  expect(controlBranchScope(archiveDisplacedTip({ ...forward, held_roots: conflicting.held_roots }, material)))
    .toBe(controlPairScope(forward));
  const otherRoot = { ...equivalent.held_roots[0], key: bytesToHex(generateSecretKey()), control_pk: split.pk };
  expect(controlBranchScope(archiveDisplacedTip({ ...forward, held_roots: [otherRoot] }, material)))
    .toBe(controlPairScope(material));
  expect(controlPairScope({ ...material, control_pk: split.pk }))
    .not.toBe(controlPairScope({ ...material, community_root: otherRoot.key, control_pk: split.pk }));
});

it("does not use array order to traverse contradictory linkage from the same parent pair", async () => {
  const { material } = await anchoredLegacyCommunity(new PrivateKeySigner(generateSecretKey()), {
    name: "contradictory lineage",
    relays: [],
  });
  const a = bytesToHex(generateSecretKey());
  const b = bytesToHex(generateSecretKey());
  const parent = bytesToHex(generateSecretKey());
  const roots = [
    { epoch: 2, key: parent, prev_root: a },
    { epoch: 2, key: parent, prev_root: b },
    { epoch: 1, key: a },
    { epoch: 1, key: b },
  ];
  for (const held_roots of [roots, [...roots].reverse()]) {
    const ancestors = explicitAncestors({ ...material, root_epoch: 3, prev_root: parent, held_roots });
    expect(ancestors.map((item) => [item.root_epoch, item.community_root, item.prev_root]))
      .toEqual([[2, parent, undefined]]);
  }
  // Even without a duplicate at the grandparent epoch (and therefore no
  // separate branch scope), neither contradictory link proves the sole root.
  const unscoped = { ...material, root_epoch: 3, prev_root: parent, held_roots: roots.slice(0, 3) };
  expect(controlBranchScope(unscoped)).toBeUndefined();
  expect(controlDependencyRoots(unscoped).map((root) => root.epoch)).toEqual([2, 2]);
});

it("rejects a positively contradicted exact dependency root without mistaking a sparse archive for it", async () => {
  const { material } = await anchoredLegacyCommunity(new PrivateKeySigner(generateSecretKey()), {
    name: "sparse dependency",
    relays: [],
  });
  const unrelated = { epoch: 2, key: bytesToHex(generateSecretKey()) };
  const sparse = { epoch: 1, key: bytesToHex(generateSecretKey()) };
  const current = {
    ...material,
    root_epoch: 3,
    prev_root: bytesToHex(generateSecretKey()),
    held_roots: [unrelated, sparse],
  };
  expect(controlBranchScope(current)).toBeUndefined();
  expect(controlDependencyRoots(current)).toEqual([sparse]);
});

it("keeps canonical verified floors and parks both losing sightings and unattributed floors", async () => {
  const { material, anchor } = await anchoredLegacyCommunity(new PrivateKeySigner(generateSecretKey()), {
    name: "fork floors",
    relays: [],
  });
  const key = controlKeyFor(material);
  const events = anchor.map((wrap) => decodeReceivedWrap(wrap, { type: "control", convKey: key.convKey })!);
  const verification = foldControl(events, material).controlVerification!;
  const tracked = [...verification.heads.values()];
  const ancestor = tracked[0];
  const losing = tracked[1];
  const unbound = tracked[2];
  expect(unbound).toBeDefined();
  const restoredUnbound = { ...unbound, edition: { ...unbound.edition, wrapAuthor: undefined } };
  const restored = {
    ...verification,
    heads: new Map([ancestor, losing, restoredUnbound].map((head) => [head.eid, head])),
  };
  const outcome = continuingControlVerification(
    restored,
    new Set([ancestor.edition.rumor.id]),
  );
  expect([...outcome.verification!.heads.keys()]).toEqual([ancestor.eid]);
  expect(outcome.unresolved.map((head) => head.eid)).toEqual([losing.eid, unbound.eid]);
});
