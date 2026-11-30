import { expect } from "@std/expect";
import { it } from "@std/testing/bdd";

import type { PlaneInfo } from "@/helpers/keys.ts";
import type { DecodedEvent } from "@/types.ts";
import {
  foldIncomingRead,
  type IncomingReadEvent,
  type IncomingReadState,
} from "@/client/sync/current-authority-read.ts";

const plane = (type: PlaneInfo["type"]) => ({ type, convKey: new Uint8Array(32) }) as PlaneInfo;
const event = {} as DecodedEvent;

it("folds incoming ingress signals into one revisioned read state", () => {
  const steps: Array<[IncomingReadEvent, Partial<IncomingReadState>]> = [
    [{ type: "replay-drained" }, { revision: 1, replayDrained: true }],
    [{ type: "admitted", info: plane("control"), event }, { revision: 1 }],
    [{ type: "admitted", info: plane("rekey"), event }, { revision: 2, pendingRekeys: 1 }],
    [{ type: "clean-relay", relay: "wss://a", pendingPeers: false }, { revision: 2 }],
    [{ type: "clean-relay", relay: "wss://b", pendingPeers: true }, { revision: 3 }],
    [{ type: "progress", batch: {} as never }, { revision: 3 }],
    [{ type: "rekey-routed" }, { revision: 4, pendingRekeys: 0 }],
    [{ type: "rekey-evidence" }, { revision: 5 }],
    [{ type: "admitted", info: plane("dissolved"), event }, { revision: 6, tombstone: true }],
    [{ type: "overflow" }, { revision: 7, overflow: true }],
    [{ type: "settled" }, { revision: 8, settled: true }],
  ];
  let state: IncomingReadState = {
    revision: 0,
    settled: false,
    tombstone: false,
    pendingRekeys: 0,
    replayDrained: false,
    overflow: false,
  };
  for (const [input, expected] of steps) {
    const next = foldIncomingRead(state, input);
    expect(next).toMatchObject(expected);
    // A signal that cannot change a decision keeps the same state and does not wake the read.
    if (next.revision === state.revision) expect(next).toBe(state);
    state = next;
  }
});
