import { bytesToHex, hexToBytes } from "@noble/hashes/utils.js";
import { deriveChannelKeys, type PlaneInfo } from "../../../helpers/keys.ts";
import type { JoinMaterial } from "../../../types.ts";
import type { ValueStream } from "../../runtime/value-stream.ts";
import type { EnvelopeSource, StoredEnvelope } from "../../storage/envelopes/database.ts";
import { sourceAdmission } from "../channel-visibility.ts";
import type { PrivateChannelAuthority, PrivateChannelWriterChat } from "../private-channel.ts";
import type { ChannelChatReadKey, ChannelChatSource } from "../writer-chat.ts";
import type { PrivateChannelState } from "./state.ts";

/** What {@link PrivateReadKeys} derives read capabilities from. */
export interface PrivateReadKeysOptions {
  readonly channelId: string;
  /** The community authority; `.value` is read at every resolution. */
  readonly authority: ValueStream<PrivateChannelAuthority>;
  /** Roles v2 writer policy and delivered decryption-only history; absent for a plain channel. */
  readonly writerChat?: Pick<PrivateChannelWriterChat, "policy" | "readHistory">;
  /** The engine's mode and accepted key. */
  readonly state: Readonly<Pick<PrivateChannelState, "historical" | "channelKey" | "readable">>;
}

/**
 * Resolves the decryption-only read capabilities one private channel holds right now: the current and held epochs,
 * delivered writer history and archived `private_history` grants. Holds no state; every answer reads the live
 * authority, so a retired capability stops resolving as soon as the authority drops it.
 */
export class PrivateReadKeys {
  private readonly channelId: string;
  private readonly options: PrivateReadKeysOptions;

  /** @param options What the read capabilities derive from. */
  constructor(options: PrivateReadKeysOptions) {
    this.channelId = options.channelId;
    this.options = options;
  }

  /** The current read key, plus every held, delivered and archived one when `historical`. */
  readKeys(historical: boolean): ChannelChatReadKey[] {
    const { state, authority, writerChat } = this.options;
    if (state.historical) return historical ? this.archived() : [];
    const keys = deriveChannelKeys(authority.value.material, state.channelKey);
    const result: ChannelChatReadKey[] = [{
      address: keys.current.pk,
      epoch: keys.epoch,
      convKey: keys.current.convKey,
    }];
    if (!historical) return result;
    for (const { key, epoch, retiredAt } of keys.held) {
      result.push({
        address: key.pk,
        epoch,
        convKey: key.convKey,
        beforeMs: retiredAt === undefined ? undefined : (retiredAt + 1) * 1000,
      });
    }
    for (const read of writerChat?.readHistory?.() ?? []) {
      if (!result.some((key) => key.address === read.address && key.epoch === read.epoch)) {
        result.push({ ...read, secret: undefined });
      }
    }
    for (const read of this.archived()) {
      if (!result.some((key) => key.address === read.address && key.epoch === read.epoch)) result.push(read);
    }
    return result;
  }

  /** Archived read keys the authority grants this channel. */
  archived(): ChannelChatReadKey[] {
    return archivedReadKeys(this.channelId, this.options.authority.value.material);
  }

  /** Resolve one exact, still-readable private source for a durable writer review. Does not return signing keys. */
  readCapability(source: EnvelopeSource): ChannelChatReadKey | undefined {
    if (!this.options.state.readable()) return;
    const read = this.readKeys(true).find((key) =>
      key.address === source.readAddress && key.epoch === source.readEpoch
    );
    if (!read) return;
    const beforeMs = Math.min(read.beforeMs ?? Infinity, source.beforeMs ?? Infinity);
    return {
      address: read.address,
      epoch: read.epoch,
      convKey: read.convKey.slice(),
      beforeMs: Number.isFinite(beforeMs) ? beforeMs : undefined,
    };
  }

  /** Re-resolve `prior` against the capabilities held now, keeping the tighter cutoff; undefined once retired. */
  refresh(prior: ChannelChatSource): ChannelChatSource | undefined {
    const read = this.readKeys(true).find((candidate) =>
      candidate.address === prior.read.address && candidate.epoch === prior.read.epoch &&
      bytesToHex(candidate.convKey) === bytesToHex(prior.read.convKey)
    );
    if (!read) return;
    const beforeMs = Math.min(prior.read.beforeMs ?? Infinity, read.beforeMs ?? Infinity);
    return { ...prior, read: { ...read, beforeMs: Number.isFinite(beforeMs) ? beforeMs : undefined } };
  }

  /** Writer windows or delivered history keys that open wraps from `address`, besides the ordinary plane. */
  extraSources(address: string, historical: boolean): ChannelChatSource[] {
    const policy = this.options.writerChat?.policy();
    if (!policy) return [];
    const reads = this.readKeys(historical);
    const ledger = policy.ledger;
    const windows = ledger && ledger !== "unavailable"
      ? ledger.windows.filter((window) => window.writer === address)
      : [];
    if (windows.length) {
      return windows.flatMap(({ writer, epoch }) =>
        reads.map((read) => ({
          channelId: this.channelId,
          read,
          writer: { writer, epoch },
        }))
      );
    }
    if (this.options.writerChat?.readHistory?.().some((key) => key.address === address)) {
      return reads.filter((key) => key.address === address).map((read) => ({ channelId: this.channelId, read }));
    }
    return [];
  }

  /** The plane a source's wraps are received and stored under. */
  sourceInfo(source: ChannelChatSource): PlaneInfo {
    return {
      type: "channel",
      channelId: this.channelId,
      epoch: source.read.epoch,
      convKey: source.read.convKey,
      readAddress: source.read.address,
      writerEpoch: source.writer?.epoch,
      beforeMs: source.read.beforeMs,
      ...(source.read.beforeMs === undefined ? {} : { retiredAt: Math.ceil(source.read.beforeMs / 1000) - 1 }),
    };
  }

  /** The history-admitted source of `row` this device can still read, if any. */
  visibleReadOrigin(row: StoredEnvelope): EnvelopeSource | undefined {
    if (row.plane.channelId !== this.channelId) return;
    return row.sources.find((source) => {
      const read = this.readCapability(source);
      return sourceAdmission(row, source)?.disposition === "history" && read && row.ms < (read.beforeMs ?? Infinity);
    });
  }
}

/** Decryption-only archived read keys the authority grants for `channelId` (`private_history`), never posting keys. */
export function archivedReadKeys(channelId: string, material: JoinMaterial): ChannelChatReadKey[] {
  return (material.private_history ?? []).flatMap((entry) => {
    if (
      entry.channel_id !== channelId || !/^[a-f0-9]{64}$/i.test(entry.address) ||
      !/^[a-f0-9]{64}$/i.test(entry.conv_key) || !Number.isSafeInteger(entry.epoch) || entry.epoch < 0
    ) return [];
    const cutoff = Math.min(
      entry.before_ms ?? Infinity,
      entry.retired_at === undefined ? Infinity : (entry.retired_at + 1) * 1000,
    );
    if (Number.isNaN(cutoff) || cutoff < 0) return [];
    return [{
      address: entry.address,
      epoch: entry.epoch,
      convKey: hexToBytes(entry.conv_key),
      beforeMs: Number.isFinite(cutoff) ? cutoff : undefined,
    }];
  });
}
