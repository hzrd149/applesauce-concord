import type { ChannelKeys } from "../../../helpers/keys.ts";
import type { ChannelKey } from "../../../types.ts";

/**
 * The lifecycle flags and accepted key of one private channel engine. The engine facade is the single writer of the
 * lifecycle flags; key adoption is the single writer of the key. Every part reads the same instance, so a decision
 * rechecked after an await sees the latest fence.
 */
export class PrivateChannelState {
  /** Disposed; terminal. */
  disposed = false;
  /** Converted to read-only private history (CORD-03 §2), or started from it. */
  historical: boolean;
  /** A verified removal is being committed; reads and writes stay fenced until it settles. */
  removalPending = false;
  /** The generation's durable lease was last read as open. */
  leaseOpen = false;
  /** Bumped on each lease recheck, so a stale read cannot reopen the lease. */
  leaseRevision = 0;
  /** start() admitted the engine. */
  started = false;
  /** Access was fenced ahead of leave or revocation cleanup. */
  accessFenced = false;
  /** Bumped on every authority change, conversion and fence, discarding decisions made against the earlier authority. */
  authorityRevision = 0;
  /** The accepted active key, absent for read-only history. */
  activeChannelKey?: ChannelKey;
  /** Keys derived from {@link activeChannelKey} at the last derivation. */
  activeKeys?: ChannelKeys;

  /**
   * @param historical Whether the engine starts from read-only private history.
   * @param cleanupBlocked The owner's synchronous account-recovery or cleanup fence, when supplied.
   */
  constructor(historical: boolean, private readonly cleanupBlocked?: () => boolean) {
    this.historical = historical;
  }

  /** The accepted active key; throws for read-only history. */
  get channelKey(): ChannelKey {
    if (!this.activeChannelKey) throw new Error("Private channel has only historical capabilities");
    return this.activeChannelKey;
  }

  set channelKey(value: ChannelKey) {
    this.activeChannelKey = value;
  }

  /** Keys of the accepted active key; throws for read-only history. */
  get keys(): ChannelKeys {
    if (!this.activeKeys) throw new Error("Private channel has only historical capabilities");
    return this.activeKeys;
  }

  set keys(value: ChannelKeys) {
    this.activeKeys = value;
  }

  /** Whether reads may run: not disposed, not mid-removal, the lease is open and cleanup does not block it. */
  readable(): boolean {
    return !this.disposed && !this.removalPending && this.leaseOpen && this.cleanupBlocked?.() !== true;
  }

  /** Whether the owner's cleanup fence currently blocks this generation. */
  blocked(): boolean {
    return this.cleanupBlocked?.() === true;
  }
}
