import { expect } from "@std/expect";
import { it } from "@std/testing/bdd";
import { decoded } from "../../../helpers/__tests__/test-utils.ts";
import { type WritersEdition, type WritersLedgerState } from "../../../helpers/writers.ts";
import {
  type ChannelChatJudgment,
  judgeChannelChat,
  type OpenChannelChat,
  writerTakeBackFrom,
} from "../writer-chat.ts";

const owner = "01".repeat(32);
const author = "02".repeat(32);
const address = "03".repeat(32);
const writer = "04".repeat(32);
const channelId = "05".repeat(32);
const communityId = "06".repeat(32);
const source = { channelId, read: { address, epoch: 0, convKey: new Uint8Array(32) } };
const mintRaw = { at: 1_000, epoch: 1, writer, root: 0, by: owner };
const mint = { ...mintRaw, kind: "writer", raw: mintRaw } as const;
const reopen = { at: 3_000, kind: "open", raw: { at: 3_000, open: true } } as const;
const stop = {
  at: 2_500,
  from: 1_500,
  kind: "stop",
  member: author,
  raw: { at: 2_500, from: 1_500, stop: author },
} as const;

function head(hash: string, ledger: WritersEdition["ledger"], version: bigint): WritersEdition {
  return {
    channelId,
    hash,
    version,
    ledger,
    retired: [],
    rawChannel: channelId,
    rawRetired: [],
    rawBody: {},
    source: decoded({ kind: 3308, content: "", tags: [] }, owner, 1000, hash),
  };
}

const initial = head("11".repeat(32), [mint], 1n);
const openHead = head("22".repeat(32), [mint, reopen], 2n);
const judgment: ChannelChatJudgment = {
  communityId,
  owner,
  nowMs: 4_000,
  rootEpoch: 0,
  ledger: {
    head: openHead,
    chain: [initial, openHead],
    windows: [{ epoch: 1, writer, root: 0, from: 1_000, to: 3_000, stops: new Map() }],
    openWindows: [{ from: 0, to: 1_000 }, { from: 3_000 }],
  },
  canSend: () => true,
  manages: () => false,
  isMember: () => true,
  isBanned: () => false,
  departures: () => [],
};

function chat(at: number, route = source): OpenChannelChat {
  return {
    event: decoded({ kind: 9, content: "retained post", tags: [] }, author, at, "aa".repeat(32)),
    source: route,
  };
}

it("take-back after reopening retains the current Roster vouch without reassigning the original route", () => {
  // Arrived on the read address in the in-flight grace period of the first writer move.
  const inFlight = chat(2_000);
  expect(judgeChannelChat(inFlight, judgment)).toBe("held");
  expect(judgeChannelChat(inFlight, { ...judgment, takeBack: true })).toBe("standing");
  expect(judgeChannelChat(inFlight, { ...judgment, takeBack: true, isMember: () => false })).toBe("held");
  expect(judgeChannelChat(
    { ...inFlight, source: { ...source, writer: { writer: "07".repeat(32), epoch: 2 } } },
    { ...judgment, takeBack: true },
  )).toBe("held");
  // Unlike a missing key to open the original, a successfully opened post >1h ahead is not preserved.
  expect(judgeChannelChat(chat(judgment.nowMs + 3_600_001), { ...judgment, takeBack: true })).toBe("drop");
});

it("take-back scan excludes an appended open but starts from a backdated stop even when a fork drops it", () => {
  const open: WritersLedgerState = {
    head: openHead,
    chain: [initial, openHead],
    windows: [],
    openWindows: [],
  };
  const active = { ...open, head: initial, chain: [initial], activeWriter: mint };
  const stoppedHead = head("33".repeat(32), [mint, stop], 2n);
  const stopped = { ...active, head: stoppedHead, chain: [initial, stoppedHead] };
  expect(writerTakeBackFrom(active, open)).toBeUndefined();
  expect(writerTakeBackFrom(active, stopped)).toBe(stop.from);
  expect(writerTakeBackFrom(stopped, open)).toBe(stop.from);
});
