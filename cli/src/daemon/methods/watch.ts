import type {
  ConcordChannel,
  ConcordChannelMessage,
  ConcordClient,
  ConcordCommunity,
} from "@applesauce/concord/client";
import { PERM, type Role } from "@applesauce/concord";
import { type AttentionMessage, attentionReasons } from "@applesauce/concord/helpers";
import { debounceTime, distinctUntilChanged, filter, firstValueFrom, map, Subscription, take, timeout } from "rxjs";
import { CliError } from "../../rpc/errors.ts";
import type { ReadGapReason, WatchEvent, WatchParams, WatchPlace, WatchReason } from "../../rpc/types.ts";
import type { MemberDirectory, NameLookup } from "../directory.ts";
import { channelDto, messageDto } from "../dto.ts";
import { log } from "../main.ts";
import type { Handlers } from "../main.ts";
import { resolveChannelId, resolveCommunity } from "../resolve.ts";
import { clientStatus, current, type SessionAccess } from "../session.ts";
import { readMessages } from "./channel.ts";

/** At most this many messages per channel are caught up from the cursor; the read stops at the cursor. */
let CATCH_UP = 2_000;

/** Tests only: lower the per-channel catch-up limit. */
export function setCatchUpLimit(limit: number): void {
  CATCH_UP = limit;
}
/** How many of the watcher's own recent thread replies mark the threads it joined (`threads: "joined"`). */
const OWN_REPLIES = 128;
const THREAD_REPLY = 1111;
const EXCERPT = 80;

const same = <T>(a: T, b: T): boolean => JSON.stringify(a) === JSON.stringify(b);

function tag(tags: string[][], name: string): string | undefined {
  return tags.find((t) => t[0] === name)?.[1];
}

/** The thread root a message belongs to (itself for a root). */
function threadOf(message: ConcordChannelMessage): string {
  return message.rumor.kind === THREAD_REPLY ? tag(message.rumor.tags, "E") ?? message.rumor.id : message.rumor.id;
}

/** What a channel watcher needs from its community. */
interface CommunityContext {
  community: ConcordCommunity;
  place(channel: string): WatchPlace;
  /** Why a message concerns the watcher, by the library's `attentionReasons`. */
  reasons(
    message: AttentionMessage,
    text: string,
    threads: ReadonlySet<string>,
    parentAuthor?: string,
    root?: { author: string; text: string } | null,
  ): WatchReason[];
  /** Everything this community's watch holds open; unsubscribed when the community is removed. */
  bag: Subscription;
  /** False once the community left the watch; in-flight catch-up then emits nothing more. */
  active(): boolean;
}

/** One `watch` subscription: per-channel catch-up from `since`, then live arrivals, filtered and named. */
class Watcher {
  readonly #subs: Subscription[] = [];
  /** Each watched community's catch-up. */
  readonly #communities = new Map<string, Promise<void>>();
  /** Each watched community's subscriptions, until it is removed. */
  readonly #bags = new Map<string, Subscription>();
  /** Communities removed from this watch (left or dissolved); never watched again by this stream. */
  readonly #removed = new Set<string>();
  /** The explicitly requested communities, or undefined for "every joined community". */
  #explicit?: ReadonlySet<string>;
  readonly #since: number;
  /** Message and reaction ids already handled (delivered or filtered out). */
  readonly #handled: Set<string>;
  #closed = false;

  constructor(
    readonly client: ConcordClient,
    readonly params: WatchParams,
    readonly emit: (event: WatchEvent) => void,
    readonly directory: MemberDirectory | undefined,
  ) {
    this.#since = params.since ?? Math.floor(Date.now() / 1000) - 2;
    this.#handled = new Set(params.skip);
  }

  close(): void {
    this.#closed = true;
    for (const sub of this.#subs) sub.unsubscribe();
    for (const bag of this.#bags.values()) bag.unsubscribe();
  }

  /** Stop watching a community and say why; once per community. */
  #remove(id: string, reason: "left" | "dissolved" | "removed", name?: string): void {
    if (this.#closed || this.#removed.has(id) || !this.#communities.has(id)) return;
    this.#removed.add(id);
    this.#bags.get(id)?.unsubscribe();
    this.#bags.delete(id);
    this.emit({ type: "community-removed", community: id, communityName: name, reason });
  }

  /**
   * Follow the joined list: a community that disappears was left; with no explicit set, a new one was joined or
   * created (by the watcher, when it owns it) and is watched from the same cursor.
   */
  #followMembership(): void {
    const names = new Map<string, string | undefined>();
    this.#subs.push(this.client.communities$.subscribe((states) => {
      const ids = new Set(states.map((s) => s.material.community_id));
      for (const state of states) names.set(state.material.community_id, state.metadata?.name);
      for (const id of this.#communities.keys()) if (!ids.has(id)) this.#remove(id, "left", names.get(id));
      if (this.#explicit) return;
      for (const id of ids) {
        if (this.#communities.has(id) || this.#removed.has(id)) continue;
        const community = this.client.getCommunity(id);
        if (!community) continue;
        const reason = community.material.owner === this.client.pubkey ? "created" : "joined";
        void this.#add(community, reason);
      }
    }));
  }

  async #add(community: ConcordCommunity, reason: "joined" | "created"): Promise<void> {
    if (await current(community.dissolved$, false)) return;
    if (this.#communities.has(community.communityId)) return;
    this.emit({
      type: "community-added",
      community: community.communityId,
      communityName: community.state$.value.metadata?.name,
      reason,
    });
    await this.watchCommunity(community);
  }

  /** Watch exactly these communities (resolved refs); each is dropped with an event when left or dissolved. */
  async watchSome(communities: ConcordCommunity[], channelIds?: Set<string>): Promise<void> {
    this.#explicit = new Set(communities.map((c) => c.communityId));
    const caughtUp = Promise.all(communities.map((c) => this.watchCommunity(c, channelIds)));
    this.#followMembership();
    await caughtUp;
  }

  watchStatus(): void {
    const client = this.client;
    this.#subs.push(
      client.status$.pipe(debounceTime(100)).subscribe(async () =>
        this.emit({ type: "client", status: await clientStatus(client) })
      ),
    );
  }

  /** Watch every joined community, including ones joined later; resolves once the current ones caught up. */
  async watchAll(): Promise<void> {
    const states = await current(this.client.communities$, []);
    const initial: Promise<void>[] = [];
    for (const state of states) {
      const community = this.client.getCommunity(state.material.community_id);
      // A community already dissolved when the watch starts is skipped quietly: nothing new can arrive there.
      if (community && !(await current(community.dissolved$, false))) initial.push(this.watchCommunity(community));
    }
    this.#followMembership();
    await Promise.all(initial);
  }

  /** Watch one community's channels (all, or `channelIds`); resolves once the current ones caught up. */
  watchCommunity(community: ConcordCommunity, channelIds?: Set<string>): Promise<void> {
    const id = community.communityId;
    let caughtUp = this.#communities.get(id);
    if (!caughtUp) {
      caughtUp = this.#watchCommunity(community, channelIds);
      this.#communities.set(id, caughtUp);
    }
    return caughtUp;
  }

  async #watchCommunity(community: ConcordCommunity, channelIds?: Set<string>): Promise<void> {
    const id = community.communityId;
    const me = this.client.pubkey;
    const channelNames = new Map<string, string>();
    let standing: readonly Role[] = [];
    let held: ReadonlySet<string> = new Set();
    const bag = new Subscription();
    this.#bags.set(id, bag);
    bag.add(community.channelViews$.subscribe((views) => {
      for (const view of views) if (view.name) channelNames.set(view.channel_id, view.name);
    }));
    bag.add(community.grants$.subscribe((grants) => held = new Set(grants.get(me) ?? [])));
    bag.add(community.standingRoles$.subscribe((roles) => standing = roles));
    // A dissolved community is read-only from here on: report it and stop watching it.
    bag.add(
      community.dissolved$.pipe(filter(Boolean), take(1)).subscribe(() =>
        this.#remove(id, "dissolved", community.state$.value.metadata?.name)
      ),
    );
    // Excluded by a Refounding: the phase turns "removed" before the client drops the membership, so this wins over "left".
    bag.add(
      community.status$.pipe(filter((s) => s.phase === "removed"), take(1)).subscribe(() =>
        this.#remove(id, "removed", community.state$.value.metadata?.name)
      ),
    );
    if (this.params.status) {
      bag.add(
        community.status$.pipe(
          map((s) => ({ phase: s.phase, epoch: s.epoch, connected: s.connected, error: s.error ?? undefined })),
          distinctUntilChanged(same),
        ).subscribe((status) => this.emit({ type: "community", id, status })),
      );
    }
    if (this.params.channelEvents) {
      bag.add(
        community.channelViews$.pipe(map((views) => views.map(channelDto)), distinctUntilChanged(same)).subscribe(
          (channels) => this.emit({ type: "channels", id, channels }),
        ),
      );
    }

    const context: CommunityContext = {
      community,
      bag,
      active: () => !this.#closed && !this.#removed.has(id),
      place: (channel) => ({
        community: id,
        communityName: community.state$.value.metadata?.name,
        channel,
        channelName: channelNames.get(channel),
      }),
      reasons: (message, text, threads, parentAuthor, root) =>
        attentionReasons(message, text, {
          me,
          names: this.#ownNames(community),
          heldRoles: held,
          roles: standing,
          // The only author bit attention depends on (CORD-04 §8), verified against the owner-rooted chain.
          authorPermissions: community.admin.hasPerm(message.pubkey, PERM.MENTION_EVERYONE)
            ? PERM.MENTION_EVERYONE
            : 0n,
          authorBanned: community.state$.value.banlist.has(message.pubkey),
          threads,
          parentAuthor,
          root,
        }),
    };

    const watched = new Set<string>();
    const wanted = (channels: ConcordChannel[]) =>
      channels.filter((c) => (!channelIds || channelIds.has(c.id)) && !watched.has(c.id));
    const initial = wanted(await current(community.channels$, []));
    for (const channel of initial) watched.add(channel.id);
    bag.add(community.channels$.subscribe((channels) => {
      for (const channel of wanted(channels)) {
        watched.add(channel.id);
        void this.#watchChannel(context, channel);
      }
    }));
    await Promise.all(initial.map((channel) => this.#watchChannel(context, channel)));
  }

  async #watchChannel(context: CommunityContext, channel: ConcordChannel): Promise<void> {
    const me = this.client.pubkey;
    // Threads the watcher joined (`threads: "joined"` only). Owned threads need no set: each reply's root is resolved
    // and handed to the library, which judges ownership from it.
    const joined = this.params.threads === "joined";
    const threads = new Set<string>();
    const known = new Map<string, ConcordChannelMessage>();
    const learn = (message: ConcordChannelMessage) => {
      known.set(message.rumor.id, message);
      if (joined && message.rumor.pubkey === me) threads.add(threadOf(message));
    };
    const find = async (id: string | undefined) => {
      if (!id) return undefined;
      const held = known.get(id);
      if (held) return { pubkey: held.rumor.pubkey, tags: held.rumor.tags, content: held.content };
      return await channel.findRumor(id).catch(() => undefined);
    };

    // Handle newest-first rows oldest first, one batch at a time.
    const handle = async (rows: readonly ConcordChannelMessage[], replay: Set<string>) => {
      const ordered = [...rows].reverse();
      for (const message of ordered) learn(message);
      for (const message of ordered) {
        if (!context.active()) return;
        await this.#message(context, channel.id, message, replay, threads, find);
        if (this.params.reactions && message.rumor.pubkey === me) await this.#reactions(context, channel.id, message);
      }
    };

    try {
      // Threads the watcher replied in, from its own recent replies; roots it started are recognized by their `P` tag.
      const own = !joined ? undefined : await firstValueFrom(
        channel.timelineWindow$([{ kinds: [THREAD_REPLY], authors: [me] }], { limit: OWN_REPLIES }).pipe(
          filter((window) => !window.provisional),
          timeout({ first: 5_000 }),
        ),
      ).catch(() => undefined);
      for (const reply of own?.rows ?? []) {
        const root = tag(reply.tags, "E");
        if (root) threads.add(root);
      }
      const history = this.params.history ?? 0;
      let gap: ReadGapReason | undefined;
      const backlog = await readMessages(channel, {
        limit: CATCH_UP,
        since: this.#since,
        warn: (message, reason) => {
          log(`watch: catch-up: ${message}`);
          gap = reason;
        },
      });
      if (gap && context.active()) {
        const oldest = backlog.length ? Math.min(...backlog.map((m) => m.rumor.created_at)) : undefined;
        this.emit({ type: "gap", ...context.place(channel.id), reason: gap, since: this.#since, oldest });
      }
      const replay = history
        ? await readMessages(channel, { limit: history, warn: (message) => log(`watch: replay: ${message}`) })
        : [];
      const caught = new Set(backlog.map((m) => m.rumor.id));
      await handle(
        [...backlog, ...replay.filter((m) => !caught.has(m.rumor.id))]
          .sort((a, b) => b.rumor.created_at - a.rumor.created_at),
        new Set(replay.map((m) => m.rumor.id)),
      );
    } catch (error) {
      log(`watch: catch-up of ${channel.id} failed: ${(error as Error).message}`);
    }
    if (!context.active()) return;
    let lane = Promise.resolve();
    const none = new Set<string>();
    context.bag.add(channel.messages$.subscribe((rows) => {
      lane = lane.then(() => handle(rows, none)).catch((error) =>
        log(`watch: ${channel.id} failed: ${(error as Error).message}`)
      );
    }));
  }

  async #message(
    context: CommunityContext,
    channelId: string,
    message: ConcordChannelMessage,
    replay: Set<string>,
    threads: Set<string>,
    find: (id: string | undefined) => Promise<{ pubkey: string; tags: string[][]; content: string } | undefined>,
  ): Promise<void> {
    const { rumor } = message;
    if (this.#handled.has(rumor.id)) return;
    if (rumor.created_at < this.#since && !replay.has(rumor.id)) return;
    this.#handled.add(rumor.id);
    const { params } = this;
    const me = this.client.pubkey;
    if (rumor.pubkey === me && !params.self) return;
    if (params.thread && !threadOf(message).startsWith(params.thread)) return;
    const parentId = rumor.kind === THREAD_REPLY ? tag(rumor.tags, "e") : tag(rumor.tags, "q");
    const parent = rumor.pubkey === me ? undefined : await find(parentId);
    // Thread ownership is the library's, judged from the root as held here (never the sender-written `P`); a root
    // that can't be found passes null, so no ownership is assumed. Only the root's first line, its owner line, is
    // offered as mention text: CLI policy, since filed threads name others for context further down.
    const root = rumor.kind === THREAD_REPLY ? await find(tag(rumor.tags, "E")) : undefined;
    const rootRef = rumor.kind !== THREAD_REPLY
      ? undefined
      : root
      ? { author: root.pubkey, text: root.content.split("\n", 1)[0] }
      : null;
    const why = context.reasons(rumor, message.content, threads, parent?.pubkey, rootRef);
    if (params.forMe && why.length === 0) {
      this.emit({ type: "seen", id: rumor.id, createdAt: rumor.created_at });
      return;
    }
    const threadSubject = root ? tag(root.tags, "subject") : undefined;
    this.emit({
      type: "message",
      ...context.place(channelId),
      threadSubject,
      reasons: why,
      message: messageDto(message, this.#names(context.community)),
    });
  }

  async #reactions(
    context: CommunityContext,
    channelId: string,
    message: ConcordChannelMessage,
  ): Promise<void> {
    for (const reaction of message.reactions ?? []) {
      if (this.#handled.has(reaction.id) || reaction.created_at < this.#since) continue;
      this.#handled.add(reaction.id);
      if (reaction.pubkey === this.client.pubkey && !this.params.self) continue;
      const authorName = this.#names(context.community).user(reaction.pubkey);
      if (!context.active()) return;
      this.emit({
        type: "reaction",
        ...context.place(channelId),
        id: reaction.id,
        createdAt: reaction.created_at,
        author: reaction.pubkey,
        authorName,
        content: reaction.content,
        message: message.rumor.id,
        excerpt: message.content.slice(0, EXCERPT),
      });
    }
  }

  /** Names others may `@` the watcher by in this community. */
  #ownNames(community: ConcordCommunity): string[] {
    const entry = this.directory?.entry(community, this.client.pubkey);
    return [community.nickname(this.client.pubkey), entry?.displayName, entry?.name]
      .filter((name): name is string => !!name);
  }

  /** Member and Role names from the local member directory, or nicknames alone without one. */
  #names(community: ConcordCommunity): NameLookup {
    return this.directory?.lookup(community) ?? { user: (pubkey) => community.nickname(pubkey), role: () => undefined };
  }
}

/** When a message or reaction was created; 0 for status events, which sort first. */
function createdAt(event: WatchEvent): number {
  return event.type === "message" ? event.message.createdAt : event.type === "reaction" ? event.createdAt : 0;
}

/** `watch`: catch up from a cursor, then stream new messages (and optionally reactions, channels, status). */
export function watchHandlers(session: SessionAccess): Handlers {
  return {
    "watch": async (params, ctx) => {
      if ((params.channels?.length || params.thread) && !params.community) {
        throw new CliError("BAD_REQUEST", "Filtering by channel or thread needs a single community");
      }
      if (params.community && params.communities?.length) {
        throw new CliError("BAD_REQUEST", "Pass community or communities, not both");
      }
      // The client this stream ends up watching. A transition that replaces it before `client()` resolves does not
      // matter: `client()` waits for the transition and returns the client that now runs.
      let watched: ConcordClient | undefined;
      // A config reload or signer change replaces the client in-process and disposes the watched one, so end the
      // stream (the CLI reconnects and resumes) instead of silently watching a dead client.
      let replaced = false;
      const gone = Promise.withResolvers<void>();
      const sub = session.replaced$?.subscribe((next) => {
        if (watched !== undefined && next !== watched) {
          replaced = true;
          gone.resolve();
        }
      });
      try {
        const client = await session.client();
        watched = client;
        // A cursor belongs to one identity: when the daemon signs as someone else, end the stream without resuming
        // it, so the caller starts over instead of silently crossing identities with the old cursor.
        if (params.signer && params.signer !== client.pubkey) return null;
        const directory = await session.directory().catch(() => undefined);
        // Channels catch up in parallel; hold the backlog and send it in time order.
        let backlog: WatchEvent[] | undefined = [];
        const watcher = new Watcher(
          client,
          params,
          (event) => backlog ? backlog.push(event) : ctx.emit(event),
          directory,
        );
        try {
          const caughtUp = (async () => {
            if (params.status) watcher.watchStatus();
            if (params.community) {
              const community = resolveCommunity(client, params.community);
              const channels = params.channels?.length
                ? new Set(await Promise.all(params.channels.map((ref) => resolveChannelId(community, ref))))
                : undefined;
              await watcher.watchSome([community], channels);
            } else if (params.communities?.length) {
              await watcher.watchSome(params.communities.map((ref) => resolveCommunity(client, ref)));
            } else {
              await watcher.watchAll();
            }
          })();
          // A replacement mid-catch-up ends the stream without sending the dead client's partial backlog, and its
          // errors stop mattering: the caller resumes on the replacement.
          const catchUp = caughtUp.catch((error) => {
            if (replaced) return;
            throw error;
          });
          await Promise.race([catchUp, gone.promise]);
          if (replaced) return null;
          for (const event of backlog.sort((a, b) => createdAt(a) - createdAt(b))) ctx.emit(event);
          backlog = undefined;
          ctx.emit({ type: "ready" } satisfies WatchEvent);
          await Promise.race([
            new Promise<void>((resolve) => {
              if (ctx.signal.aborted) resolve();
              else ctx.signal.addEventListener("abort", () => resolve(), { once: true });
            }),
            gone.promise,
          ]);
        } finally {
          watcher.close();
        }
      } finally {
        sub?.unsubscribe();
      }
      return null;
    },
  };
}
