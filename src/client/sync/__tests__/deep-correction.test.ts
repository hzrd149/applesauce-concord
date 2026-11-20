import { expect } from "@std/expect";
import { it } from "@std/testing/bdd";
import { stub } from "@std/testing/mock";
import { PrivateKeySigner } from "applesauce-signers";
import { DissolutionFactory } from "../../../factories/control.ts";
import { createCommunity } from "../../../helpers/community.ts";
import { foldControl } from "../../../helpers/control.ts";
import { buildRefounding, deriveConcordKeys, readRekey, wrapForTarget } from "../../../helpers/keys.ts";
import { refoundAuthority, vacVerifier } from "../../../helpers/permissions.ts";
import { giftWrap } from "../../../operations/gift-wrap.ts";
import { type JoinMaterial, PERM } from "../../../types.ts";
import { acceptedForkEdges, type DeepCorrectionOptions, stageDeepCorrection } from "../deep-correction.ts";
import { decodeReceivedWrap } from "../receive.ts";

async function branchFixture() {
  const ownerSigner = new PrivateKeySigner(new Uint8Array(32).fill(1));
  const owner = await ownerSigner.getPublicKey();
  const signer = new PrivateKeySigner(new Uint8Array(32).fill(2));
  const self = await signer.getPublicKey();
  const genesis = await createCommunity({ ownerPubkey: owner, name: "Test", relays: [] });
  let now = 1_760_000_000_000;
  // Start the local enrollment at a genuine stepped split pair, without a genesis capability.
  const first = await rotate(genesis.material, 0x11);
  const { prev_root: _previous, held_roots: _history, ...anchor } = first.next.material;
  async function rotate(prior: JoinMaterial, n: number, control = n + 1, keepMember = true) {
    now += 1000;
    using _clock = stub(Date, "now", () => now);
    const state = foldControl([], prior);
    return await buildRefounding(deriveConcordKeys(prior, []), ownerSigner, {
      state,
      recipients: keepMember ? [owner, self] : [owner],
      self: owner,
      heads: [],
      channels: [],
      newRoot: new Uint8Array(32).fill(n),
      newControlRoot: new Uint8Array(32).fill(control),
    });
  }
  const two = await rotate(anchor, 0x70);
  const three = await rotate(two.next.material, 0x40);
  const lowTwo = await rotate(anchor, 0x20);
  const highThree = await rotate(lowTwo.next.material, 0x90);
  const original = [two, three];
  const available = [two, three, lowTwo, highThree];
  const { control_root: _staffRoot, ...memberTip } = three.next.material;
  const tip = {
    ...memberTip,
    held_roots: memberTip.held_roots?.map(({ control_root: _staffRoot, ...read }) => read),
  };
  const controller = new AbortController();
  let revision = 0;
  const readProofs = new Map<number, number>();
  const reads: number[] = [];
  const projections: number[] = [];
  const options: DeepCorrectionOptions<number> = {
    accepted: tip,
    signer,
    self,
    signal: controller.signal,
    revision: () => revision,
    verifyAcceptedEdge: async ({ parent, child }) => {
      const keys = deriveConcordKeys(parent, []);
      const author = keys.nextBaseRekey.key.pk;
      const candidates = original.filter((plan) =>
        plan.rekeyKey.pk === author && plan.next.material.community_root === child.community_root
      );
      const events = candidates.flatMap((plan) =>
        plan.rekeyWraps.flatMap((wrap) => {
          const decoded = decodeReceivedWrap(wrap, keys.planes.get(author)!);
          return decoded ? [decoded] : [];
        })
      );
      const state = foldControl([], parent);
      const verified = await readRekey(
        keys,
        events,
        refoundAuthority(state),
        self,
        signer,
        [],
        undefined,
        vacVerifier(state, PERM.BAN),
      );
      if (
        verified.kind !== "adopt" || verified.next.material.community_root !== child.community_root ||
        verified.next.material.control_pk !== child.control_pk ||
        verified.next.material.control_root !== child.control_root
      ) return;
      return { id: events.map((event) => event.wrapId).join(","), current: () => true };
    },
    projectTip: ({ keys }) => {
      projections.push(keys.material.root_epoch);
      // Owner-signed fixtures require no Grant; staging still runs the real authority fold.
      return Promise.resolve({
        kind: "ready",
        state: foldControl([], keys.material),
        value: keys.material.root_epoch,
        proof: { id: `control:${keys.control.pk}`, current: () => true },
      });
    },
    readRekeys: ({ keys }) => {
      const epoch = keys.material.root_epoch;
      reads.push(epoch);
      const wraps = available.filter((plan) => plan.rekeyKey.pk === keys.nextBaseRekey.key.pk)
        .flatMap((plan) => plan.rekeyWraps);
      const version = readProofs.get(epoch) ?? 0;
      return Promise.resolve({
        wraps,
        proof: { id: `rekey:${epoch}:${version}`, current: () => (readProofs.get(epoch) ?? 0) === version },
      });
    },
  };
  return {
    options,
    ownerSigner,
    controller,
    anchor,
    two,
    tip,
    lowTwo,
    highThree,
    available,
    reads,
    projections,
    readProofs,
    rotate,
    advance: () => revision++,
  };
}

it("deep correction ranks signed sibling at divergence, not higher-root replacement at captured tip", async () => {
  const fixture = await branchFixture();
  const result = await stageDeepCorrection(fixture.options);
  if (result.kind !== "ready") throw new Error(`expected staged branch, got ${result.kind}`);
  expect(result.divergence.parent.root_epoch).toBe(1);
  expect(result.divergence.child.root_epoch).toBe(2);
  expect(result.path.map(({ successor }) => successor.material.community_root)).toEqual([
    fixture.lowTwo.next.material.community_root,
    fixture.highThree.next.material.community_root,
  ]);
  expect(result.path[0].evidence).toHaveLength(2);
  expect(result.path[0].selectedEvidence.map((event) => event.wrapId)).toEqual(
    fixture.lowTwo.rekeyWraps.map((wrap) => wrap.id),
  );
  expect(result.final.material.community_root > fixture.tip.community_root).toBe(true);
  expect(result.final.material.root_epoch).toBe(3);
  expect(result.final.material.held_roots?.map((root) => root.epoch)).toEqual([2, 1]);
  expect(fixture.reads).toEqual([1, 2]);
  expect(fixture.projections).toEqual([1, 2, 3]);
  expect(result.evidenceDigest).toMatch(/^[0-9a-f]{64}$/);
  expect(result.proofCurrent()).toBe(true);
  fixture.readProofs.set(1, 1);
  expect(result.proofCurrent()).toBe(false);
});

it("deep correction parks a signed lower sibling without a verified successor to captured height", async () => {
  const fixture = await branchFixture();
  fixture.available.pop();
  expect(await stageDeepCorrection(fixture.options)).toEqual({ kind: "parked", reason: "rekey" });
  expect(fixture.reads).toEqual([1, 2]);
});

it("deep correction parks an unrankable authorized exclusion beside a readable successor", async () => {
  const fixture = await branchFixture();
  // Both rotations are owner-signed and extend the lower epoch-2 sibling.
  // The hidden one actually has the lower root, but the subject received no blob.
  const excluded = await fixture.rotate(fixture.lowTwo.next.material, 0x12, 0x13, false);
  expect(excluded.next.material.community_root < fixture.highThree.next.material.community_root).toBe(true);
  const predecessor = fixture.lowTwo.next;
  const state = foldControl([], predecessor.material);
  const events = excluded.rekeyWraps.map((wrap) =>
    decodeReceivedWrap(wrap, predecessor.planes.get(excluded.rekeyKey.pk)!)!
  );
  expect(
    (await readRekey(
      predecessor,
      events,
      refoundAuthority(state),
      fixture.options.self,
      fixture.options.signer,
      [],
      refoundAuthority(state, PERM.BAN, fixture.options.self),
      vacVerifier(state, PERM.BAN),
    )).kind,
  ).toBe("removed");
  fixture.available.push(excluded);
  expect(await stageDeepCorrection(fixture.options)).toEqual({ kind: "parked", reason: "rekey" });
  expect(fixture.reads).toEqual([1, 2]);
  expect(fixture.projections).toEqual([1, 2]);
});

it("deep correction parks an incomplete signed lower generation beside a complete higher successor", async () => {
  const f = await branchFixture();
  const lower = await f.rotate(f.lowTwo.next.material, 0x12);
  const keys = f.lowTwo.next;
  const address = keys.nextBaseRekey.key;
  const source = decodeReceivedWrap(lower.rekeyWraps[0], keys.planes.get(address.pk)!)!;
  const incomplete = await giftWrap(address.sk, address.convKey, f.ownerSigner)({
    kind: source.rumor.kind,
    content: source.rumor.content,
    created_at: source.rumor.created_at,
    tags: [...source.rumor.tags.filter(([name]) => name !== "chunk"), ["chunk", "1", "2"]],
  });
  const readRekeys = f.options.readRekeys;
  f.options.readRekeys = async (input) => {
    const read = (await readRekeys(input))!;
    return input.keys.nextBaseRekey.key.pk === address.pk ? { ...read, wraps: [...read.wraps, incomplete] } : read;
  };
  expect(await stageDeepCorrection(f.options)).toEqual({ kind: "parked", reason: "rekey" });
  expect(f.projections).toEqual([1, 2]);
});

it("deep correction refuses valid signed rival Control pairs for the lower sibling", async () => {
  const fixture = await branchFixture();
  fixture.available.push(await fixture.rotate(fixture.anchor, 0x20, 0x29));
  expect(await stageDeepCorrection(fixture.options)).toEqual({ kind: "parked", reason: "pair" });
  expect(fixture.reads).toEqual([1]);
});

it("deep correction parks conflicting recipient blobs in distinct signed chunks regardless of read order", async () => {
  const f = await branchFixture();
  const keys = deriveConcordKeys(f.anchor, []);
  const address = keys.nextBaseRekey.key;
  const seal = giftWrap(address.sk, address.convKey, f.ownerSigner);
  const chunks = [];
  const stamp = 1_760_000_001;
  for (const [index, plan] of [f.lowTwo, f.two].entries()) {
    const source = decodeReceivedWrap(plan.rekeyWraps[0], keys.planes.get(address.pk)!)!;
    chunks.push(
      await seal({
        kind: source.rumor.kind,
        content: source.rumor.content,
        created_at: stamp,
        tags: [...source.rumor.tags.filter(([name]) => name !== "ms" && name !== "chunk"), ["ms", "0"], [
          "chunk",
          String(index + 1),
          "2",
        ]],
      }),
    );
  }
  const state = foldControl([], keys.material);
  const ordinary = await readRekey(
    keys,
    chunks.map((wrap) => decodeReceivedWrap(wrap, keys.planes.get(address.pk)!)!),
    refoundAuthority(state),
    f.options.self,
    f.options.signer,
    [],
    undefined,
    vacVerifier(state, PERM.BAN),
  );
  expect(ordinary.kind).toBe("none"); // A contradictory recipient ciphertext also parks the ordinary owner fold.
  const selection = f.options.readRekeys;
  for (const wraps of [chunks, [...chunks].reverse()]) {
    f.options.readRekeys = (input) =>
      input.keys.material.root_epoch === 1
        ? Promise.resolve({ wraps, proof: { id: "two-chunk", current: () => true } })
        : selection(input);
    expect(await stageDeepCorrection(f.options)).toEqual({ kind: "parked", reason: "rekey" });
  }
  expect(f.reads).toEqual([]);
});

it("deep correction honors real dissolution before producing a candidate", async () => {
  const fixture = await branchFixture();
  const { projectTip } = fixture.options;
  const keys = fixture.lowTwo.next;
  const { wrap } = await wrapForTarget(
    keys,
    { plane: "dissolved" },
    fixture.ownerSigner,
    await DissolutionFactory.create(keys.material.community_id),
  );
  fixture.options.projectTip = (input) =>
    input.keys.material.root_epoch === 2 ? Promise.resolve({ kind: "dissolved", wrap }) : projectTip(input);
  const outcome = await stageDeepCorrection(fixture.options);
  expect(outcome.kind).toBe("dissolved");
  expect(fixture.reads).toEqual([1, 2]);
  fixture.options.projectTip = (input) =>
    input.keys.material.root_epoch === 2
      ? Promise.resolve({ kind: "dissolved", wrap: { ...wrap, content: "" } })
      : projectTip(input);
  expect(await stageDeepCorrection(fixture.options)).toEqual({ kind: "parked", reason: "control" });
});

it("deep correction hands only authenticated exact outgoing evidence to the per-hop Control barrier", async () => {
  const fixture = await branchFixture();
  const { projectTip, readRekeys } = fixture.options;
  fixture.options.readRekeys = async (input) => {
    const read = (await readRekeys(input))!;
    const genuine = fixture.highThree.rekeyWraps[0];
    return { ...read, wraps: [{ ...genuine, content: "forged" }, ...fixture.lowTwo.rekeyWraps, ...read.wraps] };
  };
  fixture.options.projectTip = (input) => {
    if (input.keys.material.root_epoch !== 2) return projectTip(input);
    expect(input.rekeys.map((rekey) => rekey.wrapId)).toEqual(fixture.highThree.rekeyWraps.map((wrap) => wrap.id));
    return Promise.resolve({ kind: "parked" });
  };
  expect(await stageDeepCorrection(fixture.options)).toEqual({ kind: "parked", reason: "control" });
});

it("deep correction never crosses conflicting exact pairs, predecessor links, or an independent enrollment", async () => {
  const f = await branchFixture();
  const parent = f.tip.held_roots!.find((root) => root.epoch === 2)!;
  const siblingPair = f.lowTwo.next.material.control_pk!;
  for (
    const competing of [
      { ...parent, control_pk: siblingPair, control_root: undefined },
      { ...parent, prev_root: "be".repeat(32) },
    ]
  ) {
    const accepted = { ...f.tip, held_roots: [...f.tip.held_roots!, competing] };
    expect(acceptedForkEdges(accepted)).toEqual([]);
    expect(await stageDeepCorrection({ ...f.options, accepted })).toEqual({ kind: "none" });
  }
  const accepted = { ...f.tip, prev_root: undefined };
  expect(await stageDeepCorrection({ ...f.options, accepted })).toEqual({ kind: "none" });
  expect(f.reads).toEqual([]);
});

it("deep correction cancels before candidate exposure and rejects an evidence revision change in flight", async () => {
  const cancelled = await branchFixture();
  const cancel = cancelled.options.readRekeys;
  cancelled.options.readRekeys = async (input) => {
    const read = await cancel(input);
    cancelled.controller.abort();
    return read;
  };
  expect(await stageDeepCorrection(cancelled.options)).toEqual({ kind: "cancelled" });
  const stale = await branchFixture();
  const read = stale.options.projectTip;
  stale.options.projectTip = async (input) => {
    const projection = await read(input);
    if (input.keys.material.root_epoch === 3) stale.advance();
    return projection;
  };
  expect(await stageDeepCorrection(stale.options)).toEqual({ kind: "parked", reason: "stale" });
});
