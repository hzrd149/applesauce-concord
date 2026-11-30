// A Concord channel message is now built with the applesauce-common
// `ChatMessageFactory` (kind 9, NIP-C7), bound to a channel with `bindToChannel`,
// and its imeta tags decorated with per-file encryption keys by
// `includeMediaEncryption`. These tests exercise that composition end to end.

import { describe, it } from "@std/testing/bdd";
import { expect } from "@std/expect";
import { ChatMessageFactory } from "applesauce-common/factories";

import { kinds } from "applesauce-core/helpers/event";
import { bindToChannel } from "@/operations/channel.ts";
import { checkChatBinding } from "@/helpers/chat.ts";

describe("channel message composition", () => {
  it("binds channel/epoch, p-tags mentions, emoji-tags shortcodes", async () => {
    const emoji = { shortcode: "cat", url: "https://x/cat.png" };
    const message = await ChatMessageFactory.create(`hi nostr:${npub()} :cat:`, { emojis: [emoji] });
    const t = await bindToChannel("chan", 2)(message);

    expect(t.kind).toBe(kinds.ChatMessage);
    expect(checkChatBinding(t.tags, "chan", 2)).toBe(true);
    expect(t.tags.some((tag) => tag[0] === "p")).toBe(true);
    expect(t.tags).toContainEqual(["emoji", "cat", "https://x/cat.png"]);
  });
});

/** A throwaway npub for mention testing. */
function npub(): string {
  return "npub1sg6plzptd64u62a878hep2kev88swjh3tw00gjsfl8f237lmu63q0uf63m";
}
