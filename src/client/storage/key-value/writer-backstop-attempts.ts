// The persisted last attempts of an account's event-driven writer backstop, per channel. Internal: not exported from
// any barrel.
import { writerBackstopAttemptsKey } from "./keys.ts";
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

  /** Replace the record of one account's channel. */
  async save(
    account: string,
    communityId: string,
    channelId: string,
    record: WriterBackstopAttemptRecord,
  ): Promise<void> {
    const key = writerBackstopAttemptsKey(account, communityId, channelId);
    if (this.storage) await this.storage.setItem(key, JSON.stringify(record));
    else this.memory.set(key, record);
  }
}
