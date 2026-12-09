import type { Rumor } from "applesauce-core/helpers/event";
import { getCommentRootPointer } from "applesauce-common/helpers/comment";
import { firstValueFrom, type Observable } from "rxjs";
import { getSubject } from "../../helpers/forum.ts";
import { type ConcordWriteOptions, WriteOperation } from "../runtime/write-operation.ts";
import type { ConcordChannel, ConcordChannelSendOptions } from "./channel.ts";
import type { ChannelView } from "./channel-view.ts";

/** An exact message found in this community's readable local storage. */
export interface ConcordFoundMessage {
  /** The existing community-owned handle; looking it up starts no network acquisition. */
  channel: ConcordChannel;
  /** Original authenticated rumor, not its edited display body. */
  rumor: Rumor;
}

/** The published reply and the route that actually sent it. */
export interface ConcordReplyResult {
  /** Published reply's rumor id. */
  id: string;
  /** Channel id that carried the reply. */
  channel: string;
  /** Actual root rumor id for a threaded reply; absent for an inline chat reply. */
  thread?: string;
}

interface ReplyHost {
  readonly channelViews$: Observable<ChannelView[]>;
  getChannel(id: string): ConcordChannel | undefined;
}

function assertId(id: string): void {
  if (!/^[0-9a-f]{64}$/.test(id)) throw new TypeError("Expected a full lowercase message rumor id");
}

function assertTarget(rumor: Rumor, id: string, channel: string): void {
  if (
    rumor.id !== id || ![9, 11, 1111].includes(rumor.kind) ||
    rumor.tags.find((tag) => tag[0] === "channel")?.[1] !== channel
  ) throw new Error("Message target does not match this channel");
}

async function readable(host: ReplyHost, operation: WriteOperation): Promise<ChannelView[]> {
  operation.check();
  return (await operation.wait(firstValueFrom(host.channelViews$))).filter((view) => view.accessible && !view.deleted);
}

/** Internal exact-id lookup; channel projections own visibility, authenticity and deletion checks. */
export async function findCommunityMessage(
  host: ReplyHost,
  id: string,
  options?: ConcordWriteOptions,
): Promise<ConcordFoundMessage | undefined> {
  const operation = WriteOperation.from(options);
  operation.check();
  assertId(id);
  const matches: ConcordFoundMessage[] = [];
  const seen = new Set<string>();
  for (const view of await readable(host, operation)) {
    if (seen.has(view.channel_id)) continue;
    seen.add(view.channel_id);
    const channel = host.getChannel(view.channel_id);
    if (!channel) continue;
    operation.check();
    const rumor = await operation.wait(channel.findRumor(id));
    if (!rumor) continue;
    assertTarget(rumor, id, channel.id);
    matches.push({ channel, rumor });
  }
  const current = new Set((await readable(host, operation)).map((view) => view.channel_id));
  const visible = matches.filter(({ channel }) => current.has(channel.id) && host.getChannel(channel.id) === channel);
  if (visible.length > 1) throw new Error("Message target is ambiguous across channels");
  return visible[0];
}

/** Internal route selection; publication still belongs to the channel's original write paths. */
export async function replyToCommunityMessage(
  host: ReplyHost,
  id: string,
  draft: Omit<ConcordChannelSendOptions, "replyTo">,
): Promise<ConcordReplyResult> {
  const operation = new WriteOperation(draft.signal);
  operation.check();
  if ("replyTo" in draft) throw new TypeError("reply chooses its parent from the target id");
  const found = await findCommunityMessage(host, id, operation);
  if (!found) throw new Error("Message is not readable in local community storage");
  const { channel, rumor } = found;
  const view = (await readable(host, operation)).find((view) => view.channel_id === channel.id);
  if (!view || host.getChannel(channel.id) !== channel) throw new Error("Message channel is no longer readable");
  const threaded = rumor.kind === 1111 || rumor.kind === 11 ||
    (rumor.kind === 9 && !rumor.tags.some((tag) => tag[0] === "q") &&
      (getSubject(rumor) !== undefined || view.view === "forum"));
  if (!threaded) {
    operation.check();
    const sent = await channel.sendMessage({ ...draft, replyTo: { id: rumor.id, author: rumor.pubkey } });
    return { id: sent, channel: channel.id };
  }
  if (draft.roles?.length || draft.subject !== undefined) {
    throw new TypeError("Thread replies support text, files and custom emoji only, not roles or subject");
  }
  let thread = rumor.id;
  if (rumor.kind === 1111) {
    const root = getCommentRootPointer({ ...rumor });
    if (
      root?.type !== "event" || !/^[0-9a-f]{64}$/.test(root.id) ||
      (root.kind !== 9 && root.kind !== 11) ||
      rumor.tags.find((tag) => tag[0] === "K")?.[1] !== String(root.kind) ||
      rumor.tags.find((tag) => tag[0] === "P")?.[1] !== root.pubkey
    ) throw new Error("Thread reply target has no valid event root");
    const held = await operation.wait(channel.findRumor(root.id));
    if (!held) throw new Error("Thread root is not readable in local channel storage");
    assertTarget(held, root.id, channel.id);
    if (held.kind !== root.kind || held.pubkey !== root.pubkey) throw new Error("Thread root pointer does not match");
    thread = root.id;
  }
  const current = (await readable(host, operation)).some((view) => view.channel_id === channel.id);
  if (!current || host.getChannel(channel.id) !== channel) throw new Error("Message channel is no longer readable");
  operation.check();
  const sent = await channel.replyToThread(rumor, draft.text, draft.emojis, {
    files: draft.files,
    onUploadProgress: draft.onUploadProgress,
    signal: draft.signal,
  });
  return { id: sent, channel: channel.id, thread };
}
