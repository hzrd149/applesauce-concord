import type { ChannelKeys } from "../../../helpers/keys.ts";
import type { ChannelKey } from "../../../types.ts";

/**
 * The lifecycle flags of one private channel engine. Only the engine facade holds this writable object; every other
 * part reads the flags through {@link PrivateChannelState}.
 */
export class PrivateChannelLifecycle {
  /** Disposed; terminal. */
  disposed = false;
  /** Converted to read-only private history (CORD-03 §2), or started from it. */
  historical: boolean;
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

  /** @param historical Whether the engine starts from read-only private history. */
  constructor(historical: boolean) {
    this.historical = historical;
  }
}

/**
 * The accepted key of one private channel and whether a verified removal is being committed. Only key adoption holds
 * this writable object after construction; every other part reads it through {@link PrivateChannelState}.
 */
export class PrivateChannelKeyCell {
  /** The accepted active key, absent for read-only history. */
  activeChannelKey?: ChannelKey;
  /** Keys derived from {@link activeChannelKey} at the last derivation. */
  activeKeys?: ChannelKeys;
  /** A verified removal is being committed; reads and writes stay fenced until it settles. */
  removalPending = false;

  /**
   * @param key The accepted active key, absent for read-only history.
   * @param keys Its derived keys.
   */
  constructor(key?: ChannelKey, keys?: ChannelKeys) {
    this.activeChannelKey = key;
    this.activeKeys = keys;
  }
}

/**
 * A read-only view of one private channel's lifecycle flags and accepted key. The facade writes the flags through its
 * {@link PrivateChannelLifecycle}, key adoption writes the key and `removalPending` through its
 * {@link PrivateChannelKeyCell}; every part reads the same view, so a decision rechecked after an await sees the latest
 * fence.
 */
export class PrivateChannelState {
  /**
   * @param lifecycle The facade's flags.
   * @param key Key adoption's cell.
   * @param cleanupBlocked The owner's synchronous account-recovery or cleanup fence, when supplied.
   */
  constructor(
    private readonly lifecycle: PrivateChannelLifecycle,
    private readonly key: PrivateChannelKeyCell,
    private readonly cleanupBlocked?: () => boolean,
  ) {}

  /** Disposed; terminal. */
  get disposed(): boolean {
    return this.lifecycle.disposed;
  }

  /** Converted to read-only private history, or started from it. */
  get historical(): boolean {
    return this.lifecycle.historical;
  }

  /** The generation's durable lease was last read as open. */
  get leaseOpen(): boolean {
    return this.lifecycle.leaseOpen;
  }

  /** Bumped on each lease recheck. */
  get leaseRevision(): number {
    return this.lifecycle.leaseRevision;
  }

  /** start() admitted the engine. */
  get started(): boolean {
    return this.lifecycle.started;
  }

  /** Access was fenced ahead of leave or revocation cleanup. */
  get accessFenced(): boolean {
    return this.lifecycle.accessFenced;
  }

  /** Bumped on every authority change, conversion and fence. */
  get authorityRevision(): number {
    return this.lifecycle.authorityRevision;
  }

  /** A verified removal is being committed. */
  get removalPending(): boolean {
    return this.key.removalPending;
  }

  /** The accepted active key, absent for read-only history. */
  get activeChannelKey(): ChannelKey | undefined {
    return this.key.activeChannelKey;
  }

  /** The accepted active key; throws for read-only history. */
  get channelKey(): ChannelKey {
    if (!this.key.activeChannelKey) throw new Error("Private channel has only historical capabilities");
    return this.key.activeChannelKey;
  }

  /** Keys of the accepted active key; throws for read-only history. */
  get keys(): ChannelKeys {
    if (!this.key.activeKeys) throw new Error("Private channel has only historical capabilities");
    return this.key.activeKeys;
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
