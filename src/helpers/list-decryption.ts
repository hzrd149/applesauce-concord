import type { EncryptedContentCache } from "applesauce-core/helpers/encrypted-content-cache";
import type { NostrEvent } from "applesauce-core/helpers/event";
import { verifyEvent } from "./crypto-provider.ts";

/** Read validated list plaintext by authenticated event id; cache failures are misses, not unlock failures. */
export async function decryptListContent(
  event: NostrEvent,
  cache: EncryptedContentCache | undefined,
  decrypt: () => Promise<string>,
  validate: (plaintext: string) => unknown,
): Promise<string> {
  const trusted = cache && verifyEvent(event);
  if (trusted) {
    try {
      const cached = await cache.getItem(event.id);
      if (typeof cached === "string") {
        validate(cached);
        return cached;
      }
    } catch {
      // An unavailable or malformed cache must not prevent an explicit unlock.
    }
  }
  const plaintext = await decrypt();
  validate(plaintext);
  if (trusted) {
    try {
      await cache.setItem(event.id, plaintext);
    } catch {
      // Successful decryption remains usable even when the optional cache is full.
    }
  }
  return plaintext;
}
