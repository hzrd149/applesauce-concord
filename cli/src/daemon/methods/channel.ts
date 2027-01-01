import type { ChannelView, ConcordChannel, ConcordChannelMessage, ConcordCommunity } from "@applesauce/concord/client";
import type { Rumor } from "@applesauce/concord";
import type { CategoryDocument, VerifiedPin } from "@applesauce/concord/helpers";
import type { ChannelDto, ChannelSyncDto, ChannelSyncPolicyDto, ReadGapReason } from "../../rpc/types.ts";
import { defer, filter, firstValueFrom, map, of, timeout } from "rxjs";
import { CliError } from "../../rpc/errors.ts";
import { channelDto, contentMentions, messageDto } from "../dto.ts";
import type { Handlers } from "../main.ts";
import type { HandlerContext } from "../server.ts";
import { pick, resolveChannelId, resolveCommunity } from "../resolve.ts";
import { prepareText } from "../mentions.ts";
import { current, type SessionAccess } from "../session.ts";
import { whenAuthoritative } from "./community.ts";
import { writeWhenReady } from "./write-ready.ts";
import { checkUploadTargets, loadFiles, uploadProgress, withUploads } from "./uploads.ts";

/** Resolve a channel handle; throws `NOT_FOUND` when it is not listed or not readable. */
export async function resolveChannel(
  community: ConcordCommunity,
  ref: string,
): Promise<{ id: string; channel: ConcordChannel }> {
  const id = await resolveChannelId(community, ref);
  const channel = community.getChannel(id);
  if (!channel) throw new CliError("NOT_FOUND", `Channel ${id} is not available`);
  return { id, channel };
}

/**
 * How many locally held messages a prefix lookup or thread read scans (local pages, no relay round trips). Shared so
 * that every id `thread list` prints also resolves in the message commands.
 */
export const LOCAL_SCAN = 2_000;

/** The library bounds one channel window to this many rows; longer reads page with `before`. */
const MAX_WINDOW = 128;

/** Options for {@link readMessages}. */
export interface ReadOptions {
  /** Most messages to return (default 100). */
  limit?: number;
  /** How long one page may stay unsettled before the read stops early (default 5 s). */
  wait?: number;
  /** Only messages created at or after this unix time (seconds); the read stops there. */
  since?: number;
  /** Called once if a page fails, closes early, times out or the limit is reached before `since`. */
  warn?: (message: string, reason: ReadGapReason) => void;
}

/** Up to `limit` newest-first visible messages held locally, paging through settled bounded windows. */
export async function readMessages(
  channel: ConcordChannel,
  { limit = 100, wait = 5_000, since, warn }: ReadOptions = {},
): Promise<ConcordChannelMessage[]> {
  const rows: ConcordChannelMessage[] = [];
  let before: { ms: number; id: string } | undefined;
  let pageNumber = 0;
  while (rows.length < limit) {
    pageNumber++;
    // Tag only our own deadline as loading. The source can throw (even synchronously) or end before settling.
    const page = await firstValueFrom(
      defer(() => channel.messageWindow$({ limit: Math.min(MAX_WINDOW, limit - rows.length), before, since })).pipe(
        filter((w) => !w.provisional || !!w.readFailure),
        timeout({ first: wait, with: () => of("loading" as const) }),
      ),
      { defaultValue: "closed" as const },
    ).catch(() => "failed" as const);
    if (typeof page === "string" || page.readFailure) {
      const reason = typeof page === "string" ? page : "failed";
      const failure = typeof page === "string" ? undefined : page.readFailure;
      const details = failure ? ` (${failure.stage}, ${failure.attempts} attempts)` : "";
      const problem = {
        loading: "is still loading",
        closed: `closed before message page ${pageNumber} was ready`,
        failed: `local message read failed on page ${pageNumber}${details}`,
      }[reason];
      const hint = failure
        ? "retry and, if it persists, run `concord daemon restart --debug window`"
        : "check `concord status`, then retry";
      warn?.(
        `channel ${channel.id.slice(0, 8)} ${problem}. ${
          rows.length ? "Older messages" : "Messages"
        } may be missing (${hint})`,
        reason,
      );
      return rows;
    }
    rows.push(...page.rows);
    if (page.complete || !page.next || page.rows.length === 0) return rows;
    before = page.next;
  }
  if (since !== undefined) {
    warn?.(
      `channel ${channel.id.slice(0, 8)} has more than ${limit} messages since the cursor; older ones skipped`,
      "limit",
    );
  }
  return rows;
}

/** `value` as one POSIX shell word for a copyable hint: as is when plain, else single-quoted. */
export function shellWord(value: string): string {
  return /^[\w@%+=:,./-]+$/.test(value) ? value : `'${value.replaceAll("'", `'\\''`)}'`;
}

/**
 * Whether a message belongs to a thread, so answering it with an inline chat quote is almost certainly a slip: a
 * threaded reply (kind 1111), a legacy thread (kind 11), a titled post, or any top-level post in a forum channel.
 */
export async function isThreadMessage(community: ConcordCommunity, channelId: string, rumor: Rumor): Promise<boolean> {
  if (rumor.kind === 1111 || rumor.kind === 11) return true;
  if (rumor.kind !== 9 || rumor.tags.some((t) => t[0] === "q")) return false;
  if (rumor.tags.some((t) => t[0] === "subject")) return true;
  const views = await current(community.channelViews$, [], 2_000);
  return views.find((v) => v.channel_id === channelId)?.view === "forum";
}

/** Reset (if asked), then merge overrides, then report the channel's sync status: a call through to the library. */
export async function syncChannel(
  channel: Pick<ConcordChannel, "resetSync" | "setSync" | "syncStatus$">,
  { set, reset }: { set?: Partial<ChannelSyncPolicyDto>; reset?: boolean },
): Promise<ChannelSyncDto> {
  if (reset) channel.resetSync();
  if (set && Object.keys(set).length) channel.setSync(set);
  const status = await firstValueFrom(channel.syncStatus$.pipe(timeout({ first: 2_000 }))).catch(() => {
    throw new CliError("NOT_READY", "The channel's sync status is not available yet", "Retry in a moment.");
  });
  return { ...status, policy: { ...status.policy } };
}

/** Read a channel's verified pins; fails `NOT_READY` while its Pin List can't be read yet. */
async function readPins(channel: ConcordChannel, all = false): Promise<VerifiedPin[]> {
  if (!channel.pinList().available) {
    throw new CliError("NOT_READY", "The channel's Pin List is not readable yet", "Wait for the community to sync.");
  }
  return await channel.getPins({ showBanned: all, showExpired: all });
}

/** Resolve a message by full id or unique id prefix among the channel's visible messages. */
export async function resolveMessage(
  channel: ConcordChannel,
  ref: string,
  warn?: (message: string) => void,
): Promise<Rumor> {
  const exact = await findExact(channel, ref);
  if (exact) return exact;
  return (await pickRecent(channel, ref, warn)).rumor;
}

async function pickRecent(
  channel: ConcordChannel,
  ref: string,
  warn?: (message: string) => void,
): Promise<ConcordChannelMessage> {
  const messages = await readMessages(channel, { limit: LOCAL_SCAN, warn });
  const found = pick(messages.map((m) => ({ id: m.rumor.id, message: m })), ref, "message");
  if (!found) {
    throw new CliError(
      "NOT_FOUND",
      `No visible message matches "${ref}" among the latest ${LOCAL_SCAN}`,
      "Pass the full 64-character id (`--json` output carries it) to reach older messages.",
    );
  }
  return found.message;
}

/**
 * Where a message that missed in channel `except` actually is: the name (or id) of the one other readable channel that
 * holds `ref` (a full id through the library's exact lookup, a prefix among each channel's latest {@link LOCAL_SCAN}).
 */
export async function messageElsewhere(
  community: Pick<ConcordCommunity, "channels$" | "channelViews$" | "findMessage">,
  except: string,
  ref: string,
): Promise<string | undefined> {
  let found: string | undefined;
  if (/^[0-9a-f]{64}$/i.test(ref)) {
    found = (await community.findMessage(ref.toLowerCase()).catch(() => undefined))?.channel.id;
  } else {
    const holders = new Set<string>();
    for (const channel of await current(community.channels$, [])) {
      if (channel.id === except) continue;
      const rows = await readMessages(channel, { limit: LOCAL_SCAN }).catch(() => []);
      if (rows.some((m) => m.rumor.id.startsWith(ref.toLowerCase()))) holders.add(channel.id);
    }
    if (holders.size === 1) found = [...holders][0];
  }
  if (!found || found === except) return undefined;
  return (await current(community.channelViews$, [])).find((v) => v.channel_id === found)?.name ?? found.slice(0, 12);
}

/** Run a channel-scoped message lookup; when it misses but another channel holds the message, say which one. */
export async function inChannel<T>(
  community: Pick<ConcordCommunity, "channels$" | "channelViews$" | "findMessage">,
  channel: Pick<ConcordChannel, "id">,
  ref: string,
  lookup: () => Promise<T>,
): Promise<T> {
  try {
    return await lookup();
  } catch (error) {
    if (!(error instanceof CliError) || error.code !== "NOT_FOUND") throw error;
    const name = await messageElsewhere(community, channel.id, ref);
    if (!name) throw error;
    throw new CliError(
      "NOT_FOUND",
      `Message "${ref}" is in #${name}, not in this channel`,
      `Pass ${name} as the channel, or use \`concord reply\`, which finds the channel itself.`,
    );
  }
}

/**
 * One message with its current edit and reactions. A full id resolves however old the message is; if it is older than
 * the local scan, its edit and reactions are not loaded, and `warn` says so.
 */
export async function showMessage(
  channel: ConcordChannel,
  ref: string,
  warn: (message: string) => void,
): Promise<ConcordChannelMessage> {
  const exact = await findExact(channel, ref);
  if (!exact) return await pickRecent(channel, ref, warn);
  const since = await readMessages(channel, { limit: LOCAL_SCAN, since: exact.created_at });
  const projected = since.find((m) => m.rumor.id === exact.id);
  if (projected) return projected;
  warn(
    `message ${
      exact.id.slice(0, 8)
    } is not among the latest ${LOCAL_SCAN} loaded messages; its edit and reactions are not shown`,
  );
  return { rumor: exact, content: exact.content };
}

/**
 * A full 64-hex id is looked up exactly with the library's local `findRumor`, however old the message; `undefined` for
 * a shorter ref, which callers resolve as a prefix among recent messages. Throws `NOT_FOUND` for an unknown full id.
 */
export async function findExact(channel: ConcordChannel, ref: string): Promise<Rumor | undefined> {
  if (!/^[0-9a-f]{64}$/i.test(ref)) return undefined;
  const rumor = await channel.findRumor(ref.toLowerCase());
  if (!rumor) throw new CliError("NOT_FOUND", `No visible message has id ${ref.slice(0, 8)}… in this channel`);
  return rumor;
}

export async function liveCategories(community: ConcordCommunity): Promise<readonly CategoryDocument[]> {
  return (await current(community.categories$, [], 2_000)).filter((c) => !c.deleted);
}

async function categoryNames(community: ConcordCommunity): Promise<Map<string, string>> {
  return new Map((await liveCategories(community)).flatMap((c) => c.name ? [[c.id, c.name]] : []));
}

export function named(dto: ChannelDto, names: Map<string, string>): ChannelDto {
  const categoryName = dto.category ? names.get(dto.category) : undefined;
  return categoryName ? { ...dto, categoryName } : dto;
}

/** Resolve a category by id, id prefix or name. */
async function resolveCategory(community: ConcordCommunity, ref: string): Promise<CategoryDocument> {
  const categories = await liveCategories(community);
  const found = pick(categories.map((c) => ({ id: c.id, name: c.name, category: c })), ref, "category");
  if (!found) {
    throw new CliError("NOT_FOUND", `No category matches "${ref}"`, "List categories with `concord category list`.");
  }
  return found.category;
}

/** The channel's view once `ready` holds for it, or undefined after 10 s. */
async function waitForView(
  community: ConcordCommunity,
  id: string,
  ready: (view: ChannelView) => boolean,
): Promise<ChannelView | undefined> {
  return await firstValueFrom(
    community.channelViews$.pipe(
      map((views) => views.find((v) => v.channel_id === id)),
      filter((v): v is ChannelView => v !== undefined && ready(v)),
      timeout({ first: 10_000 }),
    ),
  ).catch(() => undefined);
}

/** Channel and message handlers. */
export function channelHandlers(session: SessionAccess): Handlers {
  /**
   * Resolve the channel; passing the request context marks an admin or pin write, which waits for authority first.
   * Chat writes pass none and wait on their channel's readiness instead (writeWhenReady).
   */
  const open = async (params: { community: string; channel: string }, write?: Pick<HandlerContext, "progress">) => {
    const client = await session.client();
    const community = resolveCommunity(client, params.community);
    if (write) await whenAuthoritative(community, write);
    return { client, community, ...(await resolveChannel(community, params.channel)) };
  };

  return {
    "channel.list": async ({ community: ref }) => {
      const community = resolveCommunity(await session.client(), ref);
      const names = await categoryNames(community);
      return (await current(community.channelViews$, [], 2_000)).map((v) => named(channelDto(v), names));
    },
    "channel.create": async (
      { community: ref, name, private: isPrivate, forum, category: categoryRef, topic },
      ctx,
    ) => {
      const community = resolveCommunity(await session.client(), ref);
      await whenAuthoritative(community, ctx);
      const category = categoryRef ? (await resolveCategory(community, categoryRef)).id : undefined;
      const id = await community.admin.createChannel(name, {
        private: isPrivate,
        view: forum ? "forum" : undefined,
        category,
        topic: topic || undefined,
        signal: ctx.signal,
      });
      const view = await waitForView(community, id, () => true);
      if (!view) throw new CliError("TIMEOUT", `Channel ${id} was created but has not shown up yet`);
      return named(channelDto(view), await categoryNames(community));
    },
    "channel.move": async (params, ctx) => {
      const { community, id } = await open(params, ctx);
      const category = params.category === undefined || params.category === null
        ? params.category
        : (await resolveCategory(community, params.category)).id;
      const sibling = async (ref?: string) => ref ? await resolveChannelId(community, ref) : undefined;
      await community.admin.moveChannel(id, {
        category,
        before: await sibling(params.before),
        after: await sibling(params.after),
        signal: ctx.signal,
      });
      // Wait until the move shows in the folded channel list, so the reply reflects it.
      const view = await waitForView(
        community,
        id,
        (v) => category === undefined || (v.category ?? null) === category,
      );
      if (!view) throw new CliError("TIMEOUT", "The move was published but has not shown up yet");
      return named(channelDto(view), await categoryNames(community));
    },
    "category.list": async ({ community: ref }) => {
      const community = resolveCommunity(await session.client(), ref);
      return (await liveCategories(community)).map((c) => ({ id: c.id, name: c.name, position: c.position }));
    },
    "channel.sync": async (params) => syncChannel((await open(params)).channel, params),
    "channel.edit": async (params, ctx) => {
      const { community, id } = await open(params, ctx);
      if (params.name === undefined && params.topic === undefined) {
        throw new CliError("BAD_REQUEST", "Nothing to change", "Pass --name, --topic or --no-topic.");
      }
      await community.admin.editChannel(id, { name: params.name, topic: params.topic }, { signal: ctx.signal });
      // Wait until the edit shows in the folded channel list, so the reply reflects it.
      const view = await waitForView(
        community,
        id,
        (v) =>
          (params.name === undefined || v.name === params.name) &&
          (params.topic === undefined || (v.topic ?? null) === params.topic),
      );
      if (!view) throw new CliError("TIMEOUT", "The edit was published but has not shown up yet");
      return named(channelDto(view), await categoryNames(community));
    },
    "channel.delete": async (params, ctx) => {
      const { community, id } = await open(params, ctx);
      await community.admin.deleteChannel(id, { signal: ctx.signal });
      return { deleted: id };
    },
    "message.list": async (params, ctx) => {
      const { community, channel } = await open(params);
      const names = (await session.directory()).lookup(community);
      const messages = await readMessages(channel, { limit: params.limit ?? 50, warn: ctx.warn });
      return messages.slice(0, params.limit ?? 50).map((m) => messageDto(m, names)).reverse();
    },
    "message.show": async (params, ctx) => {
      const { community, channel } = await open(params);
      const names = (await session.directory()).lookup(community);
      const shown = await inChannel(
        community,
        channel,
        params.message,
        () => showMessage(channel, params.message, ctx.warn),
      );
      return messageDto(shown, names);
    },
    "message.send": async (params, ctx) => {
      const { community, channel } = await open(params);
      const replyTo = params.replyTo
        ? await inChannel(community, channel, params.replyTo, () => resolveMessage(channel, params.replyTo!, ctx.warn))
        : undefined;
      if (replyTo && !params.inline && await isThreadMessage(community, channel.id, replyTo)) {
        throw new CliError(
          "BAD_REQUEST",
          `${replyTo.id.slice(0, 8)} is part of a thread; a chat reply would quote it outside the thread`,
          `Answer in the thread with \`concord thread reply ${shellWord(params.community)} ${
            shellWord(params.channel)
          } ${replyTo.id.slice(0, 8)} "…"${
            params.files?.length ? " --file …" : ""
          }\`, or pass --inline to quote it in chat anyway.`,
        );
      }
      const files = await loadFiles(params.files);
      if (!params.text && !files) throw new CliError("BAD_REQUEST", "Pass the message text or at least one file");
      const { text, roles, mentions } = prepareText(await session.directory(), community, params.text, {
        raw: params.raw,
        roles: true,
      });
      const id = await withUploads(() =>
        writeWhenReady(channel, "send", ctx, async () => {
          // Once the channel is ready, the community's media servers have loaded too.
          await checkUploadTargets(community, files, ctx.signal);
          return await channel.sendMessage({
            text,
            subject: params.subject,
            replyTo: replyTo && { id: replyTo.id, author: replyTo.pubkey },
            roles,
            files,
            onUploadProgress: files && uploadProgress(ctx),
            signal: ctx.signal,
          });
        })
      );
      return { id, mentions };
    },
    "message.react": async (params, ctx) => {
      const { community, channel } = await open(params);
      const target = await inChannel(
        community,
        channel,
        params.message,
        () => resolveMessage(channel, params.message, ctx.warn),
      );
      const id = await writeWhenReady(
        channel,
        "react",
        ctx,
        () => channel.react(target, params.reaction, { signal: ctx.signal }),
      );
      return { id, target: target.id };
    },
    "message.edit": async (params, ctx) => {
      const { community, channel } = await open(params);
      const target = await inChannel(
        community,
        channel,
        params.message,
        () => resolveMessage(channel, params.message, ctx.warn),
      );
      // An Edit carries no Role tags (CORD-04 §8), so only members are resolved.
      const { text, mentions } = prepareText(await session.directory(), community, params.text, { raw: params.raw });
      const id = await writeWhenReady(
        channel,
        "edit",
        ctx,
        () => channel.editMessage(target, text, undefined, { signal: ctx.signal }),
      );
      return { id, target: target.id, mentions };
    },
    "message.delete": async (params, ctx) => {
      const { community, channel } = await open(params);
      const target = await inChannel(
        community,
        channel,
        params.message,
        () => resolveMessage(channel, params.message, ctx.warn),
      );
      const id = await writeWhenReady(
        channel,
        "delete",
        ctx,
        () => channel.deleteMessage(target, { signal: ctx.signal }),
      );
      return { id, target: target.id };
    },
    "message.pins": async (params) => {
      const { community, channel } = await open(params);
      const names = (await session.directory()).lookup(community);
      return (await readPins(channel, params.all)).map((pin) => ({
        id: pin.rumor.id,
        author: pin.rumor.pubkey,
        authorName: names.user(pin.rumor.pubkey),
        createdAt: pin.rumor.created_at,
        content: pin.text,
        subject: pin.rumor.tags.find((t) => t[0] === "subject")?.[1],
        edited: pin.edited,
        expiresAt: pin.expiresAt,
        mentions: contentMentions(pin.text).map((pubkey) => ({ pubkey, name: names.user(pubkey) })),
      }));
    },
    "message.pin": async (params, ctx) => {
      const { community, channel } = await open(params, ctx);
      const target = await inChannel(
        community,
        channel,
        params.message,
        () => resolveMessage(channel, params.message, ctx.warn),
      );
      // Keep every entry, including pins hidden from a default read, so adding one drops nothing.
      const pins = await readPins(channel, true);
      if (pins.some((pin) => pin.rumor.id === target.id)) return { pinned: target.id };
      const entry = await channel.pinEntry(target.id);
      await channel.setPins([...pins.map((pin) => pin.entry), entry], { signal: ctx.signal });
      return { pinned: target.id };
    },
    "message.unpin": async (params, ctx) => {
      const { channel } = await open(params, ctx);
      // Write back every entry, including pins hidden from a default read, so unpinning one drops nothing else.
      const pins = await readPins(channel, true);
      const found = pick(pins.map((pin) => ({ id: pin.rumor.id, pin })), params.message, "pin");
      if (!found) {
        throw new CliError("NOT_FOUND", `No pin matches "${params.message}"`, "List them with `message pins`.");
      }
      await channel.setPins(pins.filter((pin) => pin !== found.pin).map((pin) => pin.entry), { signal: ctx.signal });
      return { unpinned: found.id };
    },
  };
}
