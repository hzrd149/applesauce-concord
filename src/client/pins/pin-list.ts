// CORD-04 §7 Pins: the read and publication sides of one community's Pin Lists, shared by the explicit pin surface
// (./pins.ts) and automatic upkeep (./pin-maintainer.ts). Internal: not exported from any barrel.
import { sha256 } from "../../helpers/crypto-provider.ts";
import { bytesToHex, hexToBytes, utf8ToBytes } from "@noble/hashes/utils.js";

import { channelGroupKey, pinsLocator } from "../../helpers/crypto.ts";
import { type PinEntry, type PinListRead, readPinList, type VerifiedPin, verifyPinEntry } from "../../helpers/pins.ts";
import { VSK } from "../../types.ts";
import type { ControlEditionWriter, EditionGuard } from "../administration/edition-writer.ts";
import { sameActionCoordinate } from "../runtime/community-runtime.ts";
import type { Authority, ConcordCommunityView } from "../state/authority.ts";

/**
 * Bounded memo of {@link verifyPinEntry}, keyed by channel and the exact entry bytes (CORD-04 §7 caching). It keeps its
 * own copy of each result and returns a fresh copy on every call, so a caller (or an app reading `pins()` and `pins$`)
 * that mutates a returned pin never changes a later result without re-verification.
 */
export class PinVerificationCache {
  private readonly cache = new Map<string, VerifiedPin | undefined>();

  /**
   * @param max Most entries retained; the oldest is evicted beyond it.
   * @param run The verifier to memoize.
   */
  constructor(
    private readonly max: number = 1_024,
    private readonly run: (entry: PinEntry, channelId: string) => VerifiedPin | undefined = verifyPinEntry,
  ) {}

  /** Verify an entry once per (channel, entry); undefined results are remembered too. Each call returns a fresh copy. */
  verify(entry: PinEntry, channelId: string): VerifiedPin | undefined {
    const key = `${channelId}:${bytesToHex(sha256(utf8ToBytes(JSON.stringify(entry))))}`;
    if (!this.cache.has(key)) {
      const result = this.run(entry, channelId);
      this.cache.set(key, result && structuredClone(result));
      while (this.cache.size > this.max) this.cache.delete(this.cache.keys().next().value as string);
    }
    const cached = this.cache.get(key);
    return cached && structuredClone(cached);
  }

  /** Forget every memoized result. */
  clear(): void {
    this.cache.clear();
  }
}

/**
 * Why {@link ConcordCommunity.setPins} could not plan a Pin List write: `"not-synced"` (the community is not live yet),
 * `"suspended"` (the list's chain is unresolved), `"unreadable"` (a list exists but its sealed epoch key is not held,
 * or the channel is private and its current key, which a new list is sealed under, is not held),
 * `"changed"` (the list moved while the call was signing) or `"unverified-edition"` (the community is live, but a
 * known Pin List edition for the channel is not verified yet and could still verify once the Grant it cites syncs, so a
 * first list is not written over it; retrying while nothing changes will not help). An edition whose author was banned
 * or demoted after their cited Grant synced does not block: the new list is written over it.
 */
export type PinListNotReadyReason = "not-synced" | "suspended" | "unreadable" | "changed" | "unverified-edition";

/**
 * Thrown by `setPins` instead of writing when a Pin List write would be built from state it cannot trust (CORD-04 §7:
 * never rebuild a list from one that could not be read). Retry after the community sync is live, or re-read the pins with
 * `pins(channelId, { showBanned: true })`.
 */
export class PinListNotReadyError extends Error {
  /** The channel whose Pin List was not writable. */
  readonly channelId: string;
  /** Why the write was refused. */
  readonly reason: PinListNotReadyReason;

  /**
   * @param channelId The channel whose Pin List was not writable.
   * @param reason Why the write was refused.
   */
  constructor(channelId: string, reason: PinListNotReadyReason) {
    super(
      reason === "not-synced"
        ? `Pin List for channel ${channelId} is not ready: the community sync is not live or the list is not proven absent; retry after the community is live`
        : reason === "suspended"
        ? `Pin List for channel ${channelId} is suspended: its edition chain is unresolved`
        : reason === "unreadable"
        ? `Pin List for channel ${channelId} cannot be read or sealed with the keys held; refusing to write it`
        : reason === "unverified-edition"
        ? `Pin List for channel ${channelId} has an unverified edition whose cited Grant has not synced; refusing to write a first list over it`
        : `Pin List for channel ${channelId} changed while the write was being signed; re-read the pins with showBanned: true and retry`,
    );
    this.name = "PinListNotReadyError";
    this.channelId = channelId;
    this.reason = reason;
  }
}

/** The epoch and conversation key a private channel's Pin List is sealed with. */
export interface PinListSealKey {
  /** The channel key epoch. */
  readonly epoch: number;
  /** The conversation key derived from that epoch's channel key. */
  readonly convKey: Uint8Array;
}

/**
 * Reads one community's Pin Lists from the current authority view: per-channel locators, the bounded verification
 * memo, the selected verified head, the opened list and the channel keys it is sealed with.
 */
export class PinListReader {
  private readonly cache = new PinVerificationCache();
  private readonly locators = new Map<string, string>();

  /** @param authority The current authority view the reads project from. */
  constructor(private readonly authority: Pick<Authority, "current">) {}

  /** The CORD-04 §7 entity coordinate of a channel's Pin List. */
  locator(channelId: string): string {
    let eid = this.locators.get(channelId);
    if (eid === undefined) {
      this.locators.set(
        channelId,
        eid = pinsLocator(hexToBytes(this.authority.current.material.community_id), channelId),
      );
    }
    return eid;
  }

  /** The epochs of every key held for a channel, current first, as a fingerprint of which sealed lists can open. */
  keyEpochs(channelId: string, view: ConcordCommunityView = this.authority.current): string {
    const channel = view.material.channels.find((key) => key.id === channelId);
    return channel
      ? [channel, ...(channel.held ?? [])].map(({ epoch, key }) =>
        `${epoch}:${channelGroupKey(hexToBytes(key), hexToBytes(channelId), epoch).pk}`
      ).join(",")
      : "";
  }

  /** The selected verified, unsuspended Pin List head of a channel, when there is one. */
  private head(channelId: string) {
    const eid = this.locator(channelId);
    const verified = this.authority.current.state.controlVerification;
    const head = verified?.heads.get(eid);
    return !head || verified?.suspended.has(eid) || head.vsk !== VSK.PINS ? undefined : head;
  }

  /** The hash of the selected verified Pin List head of a channel. */
  headHash(channelId: string): string | undefined {
    return this.head(channelId)?.hash;
  }

  /** The exact content of the selected verified Pin List head of a channel. */
  headContent(channelId: string): string | undefined {
    return this.head(channelId)?.edition.rumor.content;
  }

  /** Verify a Pin List entry for a channel through the bounded memo. */
  verify(entry: PinEntry, channelId: string): VerifiedPin | undefined {
    return this.cache.verify(entry, channelId);
  }

  /** Open a verified Pin List; an absent head or unavailable private epoch is not an empty list. */
  pinList(channelId: string): PinListRead {
    return this.readList(channelId, this.authority.current);
  }

  /** Open a channel's verified Pin List as of `view`. */
  readList(channelId: string, view: ConcordCommunityView): PinListRead {
    const eid = this.locator(channelId);
    const verified = view.state.controlVerification;
    const head = verified?.heads.get(eid);
    if (!head || verified?.suspended.has(eid) || head.vsk !== VSK.PINS) return { available: false };
    return readPinList(head.edition.rumor.content, (epoch) => {
      const channel = view.material.channels.find((key) => key.id === channelId);
      const held = channel && [channel, ...(channel.held ?? [])].find((key) => String(key.epoch) === epoch);
      return held && channelGroupKey(hexToBytes(held.key), hexToBytes(channelId), held.epoch).convKey;
    });
  }

  /** The held current key a private channel's Pin List is sealed with; throws when none is held. */
  privateKey(channelId: string): PinListSealKey {
    const key = this.authority.current.material.channels.find(({ id }) => id === channelId);
    if (!key) throw new Error("missing private Channel key");
    return {
      epoch: key.epoch,
      convKey: channelGroupKey(hexToBytes(key.key), hexToBytes(channelId), key.epoch).convKey,
    };
  }

  /** {@link privateKey}, or undefined when no key is held for the channel. */
  privateChannelKey(channelId: string): PinListSealKey | undefined {
    try {
      return this.privateKey(channelId);
    } catch {
      // No held key for this channel: the planner then refuses a sealed rewrite instead of guessing an epoch.
      return undefined;
    }
  }

  /** Release the verification memo. */
  clear(): void {
    this.cache.clear();
  }
}

/** The lower-layer dependencies of {@link PinListPublisher}. */
export interface PinListPublisherOptions {
  /** The current authority view a publication is fenced against. */
  readonly authority: Pick<Authority, "current">;
  /** The Control edition writer every Pin List goes through. */
  readonly editions: Pick<ControlEditionWriter, "publishEdition">;
  /** Refuses a private-channel write the local device may not make. */
  readonly privateWrites: { assertPrivateWrite(channelId: string): void };
  /** Locates each channel's Pin List. */
  readonly reader: Pick<PinListReader, "locator">;
}

/** Publishes Pin List editions, fenced on the action coordinate, the channel's privacy and its write key. */
export class PinListPublisher {
  /** @param options The edition writer, authority view and fences. */
  constructor(private readonly options: PinListPublisherOptions) {}

  /**
   * Publish a Pin List edition for a channel. The edition is refused with {@link PinListNotReadyError} `"changed"` when
   * the root, the channel's privacy or its write key moved since the call began.
   */
  publish(
    channelId: string,
    content: string,
    required?: boolean | string,
    guard?: EditionGuard,
    options?: import("../runtime/write-operation.ts").ConcordWriteOptions,
  ): Promise<void> {
    const { authority, editions, privateWrites, reader } = this.options;
    const initial = authority.current;
    const privateChannel = (view: ConcordCommunityView) =>
      view.state.channels.find(({ channel_id }) => channel_id === channelId)?.private === true;
    const writeKey = (view: ConcordCommunityView) =>
      privateChannel(view) ? view.material.channels.find(({ id }) => id === channelId) : undefined;
    const key = writeKey(initial);
    return editions.publishEdition(VSK.PINS, reader.locator(channelId), content, required, {
      ...guard,
      check: () => {
        const current = authority.current;
        const currentKey = writeKey(current);
        if (
          !sameActionCoordinate(initial.material, current.material) ||
          privateChannel(initial) !== privateChannel(current) ||
          key?.epoch !== currentKey?.epoch || key?.key !== currentKey?.key
        ) throw new PinListNotReadyError(channelId, "changed");
        if (privateChannel(current)) privateWrites.assertPrivateWrite(channelId);
        guard?.check?.();
      },
    }, options);
  }
}
