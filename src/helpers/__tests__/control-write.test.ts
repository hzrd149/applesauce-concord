import { describe, it } from "@std/testing/bdd";
import { expect } from "@std/expect";
import { hexToBytes } from "@noble/hashes/utils.js";

import { createCommunity } from "@/helpers/community.ts";
import { foldControl } from "@/helpers/control.ts";
import {
  assertControlWrite,
  controlCanDo,
  controlStanding,
  type ControlWriteView,
  selectedControlHead,
} from "@/helpers/control-write.ts";
import { banlistLocator, grantLocator } from "@/helpers/crypto.ts";
import { type CommunityState, PERM, type RumorTemplate, VSK } from "@/types.ts";
import { decoded } from "./test-utils.ts";

const OWNER = "12".repeat(32);
const OUTSIDER = "34".repeat(32);
const NOW = 1_700_000_000_000;

function tag(rumor: RumorTemplate, name: string): string {
  return rumor.tags.find((t) => t[0] === name)![1];
}

/** A freshly founded community folded from its genesis editions, plus its metadata entity and content. */
async function founded(): Promise<{ state: CommunityState; metadataEid: string; metadata: string }> {
  const genesis = await createCommunity({ ownerPubkey: OWNER, name: "T", relays: ["wss://r"] });
  const state = foldControl(genesis.controlRumors.map((rumor) => decoded(rumor, OWNER)), genesis.material);
  const metadata = genesis.controlRumors.find((rumor) => Number(tag(rumor, "vsk")) === VSK.METADATA)!;
  return { state, metadataEid: tag(metadata, "eid"), metadata: metadata.content };
}

function view(state: CommunityState, actor: string = OWNER): ControlWriteView {
  return { state, material: state.material, actor };
}

describe("Control write checks (CORD-04 §§1–5)", () => {
  it("lets the owner edit a verified entity and refuses an actor without authority", async () => {
    const { state, metadataEid, metadata } = await founded();
    expect(selectedControlHead(state, metadataEid)?.vsk).toBe(VSK.METADATA);
    expect(() => assertControlWrite(view(state), VSK.METADATA, metadataEid, metadata, NOW)).not.toThrow();
    expect(() => assertControlWrite(view(state, OUTSIDER), VSK.METADATA, metadataEid, metadata, NOW)).toThrow(
      "missing current permission or verified authority",
    );
    expect(controlStanding(view(state), OWNER).isOwner).toBe(true);
    expect(controlCanDo(view(state), PERM.MANAGE_METADATA)).toBe(true);
    expect(controlCanDo(view(state, OUTSIDER), PERM.MANAGE_METADATA)).toBe(false);
  });

  it("refuses every write in a dissolved community", async () => {
    const { state, metadataEid, metadata } = await founded();
    const dissolved = { ...state, dissolved: true } as CommunityState;
    expect(controlCanDo(view(dissolved), PERM.MANAGE_METADATA)).toBe(false);
    expect(() => assertControlWrite(view(dissolved), VSK.METADATA, metadataEid, metadata, NOW)).toThrow(
      "community dissolved",
    );
  });

  it("refuses a document type that differs from the verified head or is unsupported", async () => {
    const { state, metadataEid, metadata } = await founded();
    expect(() => assertControlWrite(view(state), VSK.CHANNEL, metadataEid, metadata, NOW)).toThrow(
      "entity type does not match verified head",
    );
    expect(() => assertControlWrite(view(state), 999, "ab".repeat(32), "{}", NOW)).toThrow(
      "unsupported Control document",
    );
  });

  it("refuses a write to a suspended entity or while Roles v2 evidence is incomplete", async () => {
    const { state, metadataEid, metadata } = await founded();
    const verification = state.controlVerification!;
    const suspended = {
      ...state,
      controlVerification: { ...verification, suspended: new Set([metadataEid]) },
    } as CommunityState;
    expect(() => selectedControlHead(suspended, metadataEid)).toThrow("is suspended");
    expect(() => assertControlWrite(view(suspended), VSK.METADATA, metadataEid, metadata, NOW)).toThrow(
      "is suspended",
    );
    const incomplete = { ...state, controlVerification: { ...verification, incomplete: true } } as CommunityState;
    expect(() => assertControlWrite(view(incomplete), VSK.ROLE_V2, "ab".repeat(32), "{}", NOW)).toThrow(
      "Control evidence is incomplete",
    );
  });

  it("applies the per-document target rules even for the owner", async () => {
    const { state } = await founded();
    const cid = hexToBytes(state.material.community_id);
    expect(() => assertControlWrite(view(state), VSK.BANLIST, banlistLocator(cid), JSON.stringify([OWNER]), NOW))
      .toThrow("cannot ban a member you do not outrank");
    const grant = JSON.stringify({ member: OUTSIDER, role_ids: ["56".repeat(32)] });
    expect(() => assertControlWrite(view(state), VSK.GRANT, grantLocator(cid, OUTSIDER), grant, NOW)).toThrow(
      "cannot grant an unsupported or senior Role",
    );
    expect(() => assertControlWrite(view(state), VSK.GRANT, grantLocator(cid, OWNER), grant, NOW)).toThrow(
      "Grant coordinate mismatch",
    );
  });
});
