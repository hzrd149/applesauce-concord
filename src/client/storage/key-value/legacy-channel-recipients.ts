// Local delivery evidence for legacy channels (CORD-05 §6, CORD-06 §3), never a claim from a joiner's Guestbook.
import { bytesToHex, hexToBytes, utf8ToBytes } from "@noble/hashes/utils.js";
import { sha256 } from "../../../helpers/crypto-provider.ts";
import type { ChannelKey } from "../../../types.ts";
import { legacyChannelRecipientsKey } from "./keys.ts";
import type { NormalizedConcordStorage } from "./storage.ts";

function coordinate(channel: ChannelKey): string {
  return bytesToHex(sha256(utf8ToBytes(JSON.stringify([
    channel.id,
    channel.epoch,
    bytesToHex(sha256(hexToBytes(channel.key))),
  ]))));
}

/**
 * Account-local records of explicit legacy deliveries. An epoch/key change invalidates the evidence:
 * old delivery is never authorization to receive an unrelated successor. Same at-rest trust boundary as the mirror.
 */
export class LegacyChannelRecipients {
  private loaded?: Promise<void>;
  private entries: Record<string, Array<{ coordinate: string; members: string[] }>> = {};
  private writing: Promise<void> = Promise.resolve();

  constructor(
    private readonly storage: Pick<NormalizedConcordStorage, "getItem" | "setItem">,
    private readonly account: string,
    private readonly communityId: string,
  ) {}

  /** Load once; malformed local evidence fails closed rather than inventing recipients. */
  load(): Promise<void> {
    return this.loaded ??= (async () => {
      const raw = await this.storage.getItem(legacyChannelRecipientsKey(this.account, this.communityId));
      if (!raw) return;
      const parsed: unknown = JSON.parse(raw);
      if (!parsed || typeof parsed !== "object" || Array.isArray(parsed)) {
        throw new Error("invalid channel delivery evidence");
      }
      for (const [id, entries] of Object.entries(parsed)) {
        if (
          !/^[0-9a-f]{64}$/.test(id) || !Array.isArray(entries) || entries.length > 4 ||
          !entries.every((entry) =>
            entry && typeof entry === "object" &&
            /^[0-9a-f]{64}$/.test(entry.coordinate) && Array.isArray(entry.members) &&
            entry.members.every((member: unknown) => typeof member === "string" && /^[0-9a-f]{64}$/.test(member))
          )
        ) {
          throw new Error("invalid channel delivery evidence");
        }
      }
      this.entries = parsed as Record<string, Array<{ coordinate: string; members: string[] }>>;
    })();
  }

  /** Exact held-key recipients only; call load before planning. */
  get(channel: ChannelKey): readonly string[] {
    return this.entries[channel.id]?.find((entry) => entry.coordinate === coordinate(channel))?.members ?? [];
  }

  /** Record an explicitly authorized delivery, serialized against other deliveries on this device. */
  record(channels: readonly ChannelKey[], members: readonly string[], check: () => void): Promise<void> {
    const work = this.writing.then(async () => {
      await this.load();
      check();
      const entries = { ...this.entries };
      for (const channel of channels) {
        const current = coordinate(channel);
        const prior = entries[channel.id] ?? [];
        const retained = prior.find((entry) => entry.coordinate === current)?.members ?? [];
        // Keep the current key and a prepared successor simultaneously so a cold resume never loses its evidence.
        entries[channel.id] = [
          { coordinate: current, members: [...new Set([...retained, ...members])].sort() },
          ...prior.filter((entry) => entry.coordinate !== current),
        ].slice(0, 4);
      }
      await this.storage.setItem(legacyChannelRecipientsKey(this.account, this.communityId), JSON.stringify(entries));
      this.entries = entries;
      check();
    });
    this.writing = work.catch(() => {});
    return work;
  }
}
