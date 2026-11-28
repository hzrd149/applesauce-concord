// CORD-03 §1: held writer posts remain separate from history and carry their original wrap provenance.
import type { NostrEvent } from "applesauce-core/helpers/event";
import {
  type ChannelChatJudgment,
  type ChannelChatSource,
  judgeChannelChat,
  type OpenChannelChat,
  openChannelChat,
} from "../../helpers/channel-chat.ts";

const CHANNEL_BYTES = 4 * 1024 * 1024;
const COMMUNITY_BYTES = 16 * 1024 * 1024;
const CHANNEL_COUNT = 500;
const AUTHOR_COUNT = 50;
const encoder = new TextEncoder();

interface HeldWriterPost {
  readonly wrap: NostrEvent;
  readonly chat: OpenChannelChat;
  readonly bytes: number;
  readonly source: ChannelChatSource;
}

/** Arrival results keep unauthorized data off the ordinary rumor store. */
export type WriterChatArrival =
  | { readonly verdict: "standing"; readonly chat: OpenChannelChat }
  | { readonly verdict: "held" | "future"; readonly retained: boolean }
  | { readonly verdict: "drop" };

/**
 * In-memory bounded hold queue for one Community. The host decides when to rejudge, emits returned
 * late arrivals silently, and retains its own source index for relay-backed take-backs.
 */
export class HeldWriterChat {
  private readonly channels = new Map<string, Map<string, HeldWriterPost>>();

  /** Verify, judge, and store only held/future posts while keeping the exact authenticated route. */
  ingest(wrap: NostrEvent, source: ChannelChatSource, judgment: ChannelChatJudgment): WriterChatArrival {
    const chat = openChannelChat(wrap, source);
    if (!chat) return { verdict: "drop" };
    const verdict = judgeChannelChat(chat, judgment);
    if (verdict === "standing" || verdict === "drop") {
      this.channels.get(source.channelId)?.delete(wrap.id);
      return verdict === "standing" ? { verdict, chat } : { verdict };
    }
    const bytes = encoder.encode(JSON.stringify(wrap)).length;
    if (bytes > CHANNEL_BYTES) return { verdict, retained: false };
    const channel = this.channels.get(source.channelId) ?? new Map();
    this.channels.set(source.channelId, channel);
    channel.set(wrap.id, { wrap: structuredClone(wrap), chat, bytes, source: chat.source });
    this.prune(judgment.nowMs, source.channelId, chat.event.author);
    return { verdict, retained: channel.has(wrap.id) };
  }

  /** Remove banned/expired entries and return newly standing posts silently, in chronological order. */
  rejudge(
    channelId: string,
    judgment: ChannelChatJudgment,
    refreshSource?: (prior: ChannelChatSource) => ChannelChatSource | undefined,
  ): readonly OpenChannelChat[] {
    const channel = this.channels.get(channelId);
    if (!channel) return [];
    const late: OpenChannelChat[] = [];
    for (const [id, held] of channel) {
      const source = refreshSource ? refreshSource(held.source) : held.source;
      if (!source) continue;
      if (
        source.channelId !== held.source.channelId || source.read.address !== held.source.read.address ||
        source.read.epoch !== held.source.read.epoch || source.writer?.writer !== held.source.writer?.writer ||
        source.writer?.epoch !== held.source.writer?.epoch
      ) continue;
      const reopened = openChannelChat(held.wrap, source);
      if (!reopened) {
        channel.delete(id);
        continue;
      }
      const verdict = judgeChannelChat(reopened, judgment);
      if (verdict === "held" || verdict === "future") continue;
      channel.delete(id);
      if (verdict === "standing") late.push(reopened);
    }
    if (!channel.size) this.channels.delete(channelId);
    return late.sort((a, b) => a.event.ms - b.event.ms || a.event.rumor.id.localeCompare(b.event.rumor.id));
  }

  /** Manager-only projection, never a notification, preview, unread item or sign of membership. */
  flagged(channelId: string, manager: string, judgment: ChannelChatJudgment): readonly OpenChannelChat[] {
    if (
      judgment.isBanned(manager) || (manager !== judgment.owner &&
        (!judgment.isMember(manager) || !judgment.manages(manager)))
    ) return [];
    const channel = this.channels.get(channelId);
    if (!channel) return [];
    return [...channel.values()].flatMap(({ chat }) =>
      (chat.event.rumor.kind === 9 || chat.event.rumor.kind === 1111) && judgeChannelChat(chat, judgment) === "held"
        ? [structuredClone(chat)]
        : []
    );
  }

  /** Earliest future post in this Channel, independent of currently held unauthorized posts. */
  nextFuture(channelId: string, nowMs: number): number | undefined {
    let earliest = Infinity;
    for (const { chat } of this.channels.get(channelId)?.values() ?? []) {
      if (chat.event.ms > nowMs) earliest = Math.min(earliest, chat.event.ms);
    }
    return Number.isFinite(earliest) ? earliest : undefined;
  }

  /** Forget one Channel after deletion or disposal. */
  clear(channelId?: string): void {
    if (channelId === undefined) this.channels.clear();
    else this.channels.delete(channelId);
  }

  private prune(nowMs: number, channelId: string, author: string): void {
    const channel = this.channels.get(channelId)!;
    const farthestFirst = ([a, x]: [string, HeldWriterPost], [b, y]: [string, HeldWriterPost]) =>
      Math.abs(y.chat.event.ms - nowMs) - Math.abs(x.chat.event.ms - nowMs) || b.localeCompare(a);
    const total = (items: Map<string, HeldWriterPost>) =>
      [...items.values()].reduce((sum, item) => sum + item.bytes, 0);
    const byAuthor = [...channel].filter(([, item]) => item.chat.event.author === author).sort(farthestFirst);
    for (let i = 0; i < byAuthor.length - AUTHOR_COUNT; i++) channel.delete(byAuthor[i][0]);
    let bytes = total(channel);
    for (const [id, item] of [...channel].sort(farthestFirst)) {
      if (channel.size <= CHANNEL_COUNT && bytes <= CHANNEL_BYTES) break;
      channel.delete(id);
      bytes -= item.bytes;
    }
    const counts = new Map([...this.channels].map(([id, items]) => [id, total(items)]));
    let communityBytes = [...counts.values()].reduce((a, b) => a + b, 0);
    while (communityBytes > COMMUNITY_BYTES) {
      const [id, size] = [...counts].sort(([a, x], [b, y]) => y - x || a.localeCompare(b))[0];
      const items = this.channels.get(id)!;
      const [wrapId, item] = [...items].sort(farthestFirst)[0];
      items.delete(wrapId);
      counts.set(id, size - item.bytes);
      communityBytes -= item.bytes;
    }
  }
}
