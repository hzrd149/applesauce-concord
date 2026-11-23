// CommunityPins wiring on a fake authority (CORD-04 §7): the maintainer's channel inputs must answer every source
// retirement, including for a watched list none of whose entries verify for its channel.

import { it } from "@std/testing/bdd";
import { expect } from "@std/expect";
import { hexToBytes } from "@noble/hashes/utils.js";
import { BehaviorSubject, Subject } from "rxjs";
import { PrivateKeySigner } from "applesauce-signers";
import type { Debugger } from "applesauce-core";
import { getEventHash } from "applesauce-core/helpers/event";

import { pinsLocator } from "../../../helpers/crypto.ts";
import { createPinProof, encodePinList, type PinEntry } from "../../../helpers/pins.ts";
import { sealRumor } from "../../../operations/gift-wrap.ts";
import { VSK } from "../../../types.ts";
import { DiagnosticsSink } from "../../runtime/diagnostics.ts";
import { DutyScope } from "../../runtime/lifecycle.ts";
import { valueStream } from "../../runtime/value-stream.ts";
import type { ChannelSourceRetirement } from "../../sync/channel-retirement.ts";
import { ManualClock } from "../../__tests__/test-utils.ts";
import { CommunityPins } from "../pins.ts";

const COMMUNITY = "cd".repeat(32);
const CHANNEL = "ab".repeat(32);
const ELSEWHERE = "ef".repeat(32);
const CONV_KEY = new Uint8Array(32).fill(2);

/** A pin entry proven for another channel, so it never verifies in {@link CHANNEL}'s list. */
async function foreignEntry(): Promise<PinEntry> {
  const signer = new PrivateKeySigner(new Uint8Array(32).fill(3));
  const rumor = {
    pubkey: await signer.getPublicKey(),
    id: "",
    kind: 9,
    content: "elsewhere",
    tags: [["channel", ELSEWHERE], ["epoch", "0"]],
    created_at: 10,
  };
  rumor.id = getEventHash(rumor);
  return createPinProof(await sealRumor(CONV_KEY, signer)(rumor), CONV_KEY) as PinEntry;
}

it("a source retirement on a watched list with no verifiable targets re-emits its channel inputs", async () => {
  const clock = new ManualClock({ now: 1_700_000_000_000, random: 0 });
  const log = Object.assign(() => {}, { extend: () => log }) as unknown as Debugger;
  const sink = new DiagnosticsSink(log, () => {});
  const duties = new DutyScope({ clock, report: (report) => sink.reportDuty(report) });
  const eid = pinsLocator(hexToBytes(COMMUNITY), CHANNEL);
  const view = {
    material: { community_id: COMMUNITY, channels: [] },
    baseKeys: { control: { signing: true } },
    state: {
      channels: [{ channel_id: CHANNEL, private: false }],
      banlist: new Set<string>(),
      controlVerification: {
        heads: new Map([[eid, {
          hash: "h1",
          vsk: VSK.PINS,
          edition: { rumor: { content: encodePinList([await foreignEntry()]) } },
        }]]),
        suspended: new Set<string>(),
      },
    },
  };
  const retirements = new Subject<ChannelSourceRetirement>();
  const pins = new CommunityPins(
    {
      authority: {
        current: view,
        view$: valueStream(() => view, new BehaviorSubject(view)),
        controlRows: [],
        controlEvidenceReady: true,
      },
      channels: {
        forChannel: () => {
          throw new Error("a list with no verifiable targets reads no channel evidence");
        },
      },
      editions: { canDo: () => true, pubkey: "11".repeat(32) },
      phase: valueStream(() => "live", new BehaviorSubject("live")),
      privateWrites: { assertPrivateWrite: () => {} },
      sourceRetirements$: retirements,
      duties,
      diagnostics: sink,
      upkeep: true,
    } as unknown as ConstructorParameters<typeof CommunityPins>[0],
  );
  try {
    const watched = (pins as unknown as {
      maintainer: { watched: Map<string, { waitingForInputs: boolean }> };
    }).maintainer.watched;
    expect(watched.get(CHANNEL)?.waitingForInputs).toBe(false);
    retirements.next({ channelId: CHANNEL, source: "31".repeat(32), cutoff: 1_000 });
    // Non-vacuity: a one-shot empty input stream never answers the retirement and leaves the watch waiting forever.
    expect(watched.get(CHANNEL)?.waitingForInputs).toBe(false);
  } finally {
    pins.dispose();
    duties.dispose();
  }
});
