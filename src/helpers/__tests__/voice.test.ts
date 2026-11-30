import { describe, it } from "@std/testing/bdd";
import { expect } from "@std/expect";
import { getEventHash, type Rumor } from "applesauce-core/helpers/event";

import { activeVoiceParticipants, parseVoicePresence, VOICE_PRESENCE_KIND, VOICE_STALE_MS } from "@/helpers/voice.ts";

const A = "aa".repeat(32);
const B = "bb".repeat(32);

function presence(author: string, content: string, ms: number, tags: string[][] = []): Rumor {
  const event = {
    id: "",
    pubkey: author,
    kind: VOICE_PRESENCE_KIND,
    created_at: Math.floor(ms / 1000),
    content,
    tags: [["ms", String(ms % 1000)], ...tags],
  };
  event.id = getEventHash(event);
  return event;
}

describe("voice presence (CORD-07 §4)", () => {
  it("parses Armada's joined presence with screen-share identity, broker and raised hand", () => {
    const parsed = parseVoicePresence(presence(A, "joined", 1_000, [
      ["identity", "id-a"],
      ["identity", "id-a-screen", "screen-share"],
      ["broker", "https://broker.example"],
      ["hand", "1"],
    ]));
    expect(parsed).toMatchObject({
      status: "joined",
      identity: "id-a",
      identities: ["id-a", "id-a-screen"],
      broker: "https://broker.example",
      hand: true,
      ms: 1_000,
    });
    expect(parseVoicePresence(presence(A, "joined", 1_000))).toBeUndefined();
    expect(parseVoicePresence(presence(A, "maybe", 1_000, [["identity", "x"]]))).toBeUndefined();
  });

  // Non-vacuity: without the latest-wins and staleness rules A's earlier join and B's old join would both show.
  it("keeps each author's latest presence and drops stale or left members", () => {
    const now = 1_000_000;
    const rumors = [
      presence(A, "joined", now - 20_000, [["identity", "a"]]),
      presence(A, "left", now - 10_000),
      presence(B, "joined", now - VOICE_STALE_MS - 1, [["identity", "b"]]),
    ];
    expect(activeVoiceParticipants(rumors, now)).toEqual([]);
    const fresh = presence(B, "joined", now - 1_000, [["identity", "b"]]);
    expect(activeVoiceParticipants([...rumors, fresh], now).map((p) => p.author)).toEqual([B]);
  });
});
