// The persisted last attempts of an account's event-driven writer backstop, per channel. Internal: not exported from
// any barrel.
import { writerBackstopAttemptsKey, writerBackstopChannelsKey } from "./keys.ts";
import type { NormalizedConcordStorage } from "./storage.ts";
import { memoryStorage } from "./memory.ts";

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

/**
 * Backstop index/record writes and erasures, serialized per account and community (keyed by the index key) so an
 * erasure never interleaves with a save's index-then-record write. An idle lane is dropped.
 */
const lanes = new Map<string, Promise<void>>();

/** Erasures per scope key; a save started before an erasure of its community or channel is dropped. */
const erasures = new Map<string, number>();

function serialized(index: string, run: () => Promise<void>): Promise<void> {
  const next = (lanes.get(index) ?? Promise.resolve()).then(run);
  const settled = next.catch(() => {}).then(() => {
    if (lanes.get(index) === settled) lanes.delete(index);
  });
  lanes.set(index, settled);
  return next;
}

function erasureMark(account: string, communityId: string, channelId: string): [string, string] {
  return [writerBackstopChannelsKey(account, communityId), writerBackstopAttemptsKey(account, communityId, channelId)];
}

/** Reads and replaces backstop attempt records; kept in memory for the session when no storage is configured. */
export class WriterBackstopAttempts {
  private readonly storage: Pick<NormalizedConcordStorage, "getItem" | "setItem">;

  /** @param storage The account's key/value store; omitted, records last for this session only. */
  constructor(storage?: Pick<NormalizedConcordStorage, "getItem" | "setItem"> | undefined) {
    this.storage = storage ?? memoryStorage();
  }

  /** The record of one account's channel; empty when nothing was attempted. Throws on a malformed record. */
  async load(account: string, communityId: string, channelId: string): Promise<WriterBackstopAttemptRecord> {
    const key = writerBackstopAttemptsKey(account, communityId, channelId);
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

  /**
   * Replace the record of one account's channel, indexing the channel first so community erasure can find it. A save
   * still waiting when its community or channel is erased is dropped rather than written back afterwards.
   */
  save(
    account: string,
    communityId: string,
    channelId: string,
    record: WriterBackstopAttemptRecord,
  ): Promise<void> {
    const storage = this.storage;
    const [index, key] = erasureMark(account, communityId, channelId);
    const seen = [erasures.get(index) ?? 0, erasures.get(key) ?? 0];
    return serialized(index, async () => {
      if ((erasures.get(index) ?? 0) !== seen[0] || (erasures.get(key) ?? 0) !== seen[1]) return;
      const channels = readChannels(await storage.getItem(index));
      if (!channels.includes(channelId)) await storage.setItem(index, JSON.stringify([...channels, channelId]));
      await storage.setItem(key, JSON.stringify(record));
    });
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
export function eraseWriterBackstopAttempts(
  storage: Pick<NormalizedConcordStorage, "getItem" | "removeItem">,
  account: string,
  communityId: string,
  channelId?: string,
): Promise<void> {
  const index = writerBackstopChannelsKey(account, communityId);
  const scope = channelId === undefined ? index : writerBackstopAttemptsKey(account, communityId, channelId);
  // Fence saves already issued for this scope before the erasure takes its turn.
  erasures.set(scope, (erasures.get(scope) ?? 0) + 1);
  return serialized(index, async () => {
    if (channelId !== undefined) return await storage.removeItem(scope);
    const channels = readChannels(await storage.getItem(index));
    await Promise.all(channels.map((id) => storage.removeItem(writerBackstopAttemptsKey(account, communityId, id))));
    await storage.removeItem(index);
  });
}
