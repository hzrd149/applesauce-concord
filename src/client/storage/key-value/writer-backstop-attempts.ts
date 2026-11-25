// The persisted last attempts of an account's event-driven writer backstop, per channel. Internal: not exported from
// any barrel.
import { writerBackstopAttemptsKey, writerBackstopChannelsKey } from "./keys.ts";
import type { NormalizedConcordStorage } from "./storage.ts";

/** When each kind of backstop action was last attempted for one channel, in milliseconds. */
export interface WriterBackstopAttemptRecord {
  /** The last ledger mint or open attempt. */
  ledger?: number;
  /** The last self-requested mint attempt. */
  self?: number;
  /** The last serve attempt. */
  serve?: number;
  /** The last stop attempt per member pubkey. */
  stop?: Record<string, number>;
}

/** Most member stop attempts a record keeps. */
const MAX_STOPS = 256;

/** Reads and replaces backstop attempt records; kept in memory for the session when no storage is configured. */
export class WriterBackstopAttempts {
  private readonly memory = new Map<string, WriterBackstopAttemptRecord>();
  private tail: Promise<void> = Promise.resolve();

  /** @param storage The account's key/value store; omitted, records last for this session only. */
  constructor(private readonly storage?: Pick<NormalizedConcordStorage, "getItem" | "setItem"> | undefined) {}

  /** The record of one account's channel; empty when nothing was attempted. Throws on a malformed record. */
  async load(account: string, communityId: string, channelId: string): Promise<WriterBackstopAttemptRecord> {
    const key = writerBackstopAttemptsKey(account, communityId, channelId);
    if (!this.storage) return this.memory.get(key) ?? {};
    const raw = await this.storage.getItem(key);
    if (raw === null) return {};
    const stored: unknown = JSON.parse(raw);
    if (!stored || typeof stored !== "object" || Array.isArray(stored)) {
      throw new Error("Invalid writer backstop attempts");
    }
    const data = stored as Record<string, unknown>;
    const valid = (value: unknown): value is number =>
      typeof value === "number" && Number.isSafeInteger(value) && value >= 0;
    const stop = data.stop && typeof data.stop === "object" && !Array.isArray(data.stop)
      ? Object.fromEntries(
        Object.entries(data.stop).slice(-MAX_STOPS).filter(([member, value]) =>
          /^[0-9a-f]{64}$/.test(member) && valid(value)
        ),
      )
      : undefined;
    return {
      ledger: valid(data.ledger) ? data.ledger : undefined,
      self: valid(data.self) ? data.self : undefined,
      serve: valid(data.serve) ? data.serve : undefined,
      stop,
    };
  }

  /** Replace the record of one account's channel, indexing the channel first so community erasure can find it. */
  save(
    account: string,
    communityId: string,
    channelId: string,
    record: WriterBackstopAttemptRecord,
  ): Promise<void> {
    const key = writerBackstopAttemptsKey(account, communityId, channelId);
    const storage = this.storage;
    if (!storage) {
      this.memory.set(key, record);
      return Promise.resolve();
    }
    // Serialized so two channels first saved together cannot drop each other from the shared index.
    const write = this.tail.then(async () => {
      const index = writerBackstopChannelsKey(account, communityId);
      const channels = readChannels(await storage.getItem(index));
      if (!channels.includes(channelId)) await storage.setItem(index, JSON.stringify([...channels, channelId]));
      await storage.setItem(key, JSON.stringify(record));
    });
    this.tail = write.catch(() => {});
    return write;
  }
}

/** The indexed channel ids; a malformed index reads as empty. */
function readChannels(raw: string | null): string[] {
  if (raw === null) return [];
  try {
    const stored: unknown = JSON.parse(raw);
    return Array.isArray(stored) ? stored.filter((id): id is string => typeof id === "string") : [];
  } catch {
    return [];
  }
}

/**
 * Erase an account's backstop records for one channel, or for every indexed channel of a Community and the index
 * itself. Records go before the index, so an interrupted erasure is found again on retry.
 */
export async function eraseWriterBackstopAttempts(
  storage: Pick<NormalizedConcordStorage, "getItem" | "removeItem">,
  account: string,
  communityId: string,
  channelId?: string,
): Promise<void> {
  if (channelId !== undefined) {
    await storage.removeItem(writerBackstopAttemptsKey(account, communityId, channelId));
    return;
  }
  const index = writerBackstopChannelsKey(account, communityId);
  const channels = readChannels(await storage.getItem(index));
  await Promise.all(channels.map((id) => storage.removeItem(writerBackstopAttemptsKey(account, communityId, id))));
  await storage.removeItem(index);
}
