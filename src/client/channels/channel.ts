import { type UnreadList, unreadList } from "./unread-messages.ts";
import { type ChannelUnread, emptyUnread, type UnreadView } from "./unread.ts";
import type { ReadStore } from "../storage/key-value/read-state.ts";
import { observedBoundary, type ObservedReadBoundary, openBoundary, sealBoundary } from "./read-boundary.ts";
import type { AttentionContext } from "../../helpers/attention.ts";
import type { Emoji } from "applesauce-core/factories";
import type { EventTemplate, Rumor } from "applesauce-core/helpers/event";
import type { Filter } from "applesauce-core/helpers/filter";
import {
  BehaviorSubject,
  catchError,
  combineLatest,
  defer,
  distinctUntilChanged,
  map,
  type Observable,
  of,
  ReplaySubject,
  share,
  shareReplay,
  startWith,
  switchMap,
  takeUntil,
} from "rxjs";
import { type ConcordChannelMessage, sameChannelMessage, sameChannelMessages } from "./messages.ts";
import type { PinEntry, PinListRead, VerifiedPin } from "../../helpers/pins.ts";
import type { CommunityState } from "../../types.ts";
import type { ConcordCommunityAdmin } from "../administration/admin.ts";
import type { ConcordCommunity } from "../community.ts";
import type { PinDisplayOptions } from "../pins/observe.ts";
import type { CommunityPins } from "../pins/pins.ts";
import type { ValueStream } from "../runtime/value-stream.ts";
import type { ChannelView } from "./channel-view.ts";
import type { CommunityMessaging, ConcordSendMessageOptions, ConcordThreadReplyOptions } from "./messaging.ts";
import { ConcordChannelDraft } from "./drafts.ts";
import type { ConcordDraftAddress, ConcordDraftStore, ConcordMessageDraft } from "../storage/drafts/types.ts";
import type { ConcordChannelMedia } from "../media/services.ts";
import type { ChannelWindow, ChannelWindowOptions, EnvelopeChannelTimeline } from "./envelope-timeline.ts";
import type { ChannelSyncPolicies, ConcordChannelSyncPolicy, ConcordChannelSyncStatus } from "./sync-policy.ts";
import { type ConcordWriteOptions, WriteOperation } from "../runtime/write-operation.ts";
import type { ConcordChannelWriteAction, ConcordChannelWriteReadiness } from "./write-readiness.ts";

export type { ConcordChannelMessage } from "./messages.ts";
export type { ConcordThreadReplyOptions } from "./messaging.ts";

/** Named arguments for a channel-scoped message send. */
export interface ConcordChannelSendOptions extends ConcordSendMessageOptions {
  /** Message body. */
  text: string;
  /** Optional parent message. */
  replyTo?: { id: string; author: string };
  /** Files encrypted and uploaded before publishing. */
  files?: Blob[];
  /** Custom emoji used in the body. */
  emojis?: Emoji[];
}

/**
 * What a channel handle reads from and acts through. The owning community supplies it; handles never reach into the
 * community's other internals.
 */
export interface ChannelHandleContext {
  readonly readStore: ReadStore;
  attention(author: string): AttentionContext;
  /** Advisory action dependencies from the shared write route. */
  writeReadiness(channelId: string, action: ConcordChannelWriteAction): Observable<ConcordChannelWriteReadiness>;
  /** Shared channel-id acquisition policy, independent of handle observation. */
  readonly sync: ChannelSyncPolicies;
  /** The community that owns the handle, returned by {@link ConcordChannel.community}. */
  readonly owner: ConcordCommunity;
  /** The local account, which addresses composer drafts. */
  readonly pubkey: string;
  /** The community id, which addresses composer drafts. */
  readonly communityId: string;
  /** The folded community state; a handle reads only channel privacy and refolds collapsed messages on change. */
  readonly state$: ValueStream<CommunityState>;
  /** Current channel metadata and local key accessibility. */
  readonly views$: Observable<ChannelView[]>;
  /** Emits once the community is disposed; every handle stream completes then. */
  readonly disposed$: Observable<void>;
  /** Channel-scoped Chat publication. */
  readonly messaging: Pick<
    CommunityMessaging,
    "sendMessage" | "sendEvent" | "replyToThread" | "react" | "editMessage" | "deleteMessage"
  >;
  /** The authority-checked channel administration a handle forwards to. */
  readonly admin: Pick<ConcordCommunityAdmin, "deleteChannel" | "grantChannelAccess" | "rotateChannel">;
  /** Where composer drafts persist; in memory for the session when absent. */
  readonly drafts?: ConcordDraftStore;
  /** The community's Pin List surface. */
  readonly pins: Pick<CommunityPins, "pinList" | "pins" | "pins$" | "setPins">;
  /** The bounded verified projection of a channel's retained inputs. */
  projection(
    channelId: string,
  ): Pick<EnvelopeChannelTimeline, "unread$" | "timeline$" | "timelineWindow$" | "find" | "messages$" | "pinEntry">;
  /** Verified attachment reads for a channel. */
  media(channelId: string): ConcordChannelMedia;
  /** Live-only typing and call signals for a channel. */
  ephemerals(channelId: string): Observable<Rumor>;
  /** Why a visible message is shown collapsed, when it is. */
  collapseReason(channelId: string, message: Rumor, edit?: Rumor): "permission" | "timeout" | undefined;
  /** Whether the channel is still listed in a live community. */
  listed(channelId: string): boolean;
  /** Drop this device's key for a private channel and erase its local history and media. */
  leave(channelId: string): Promise<void>;
}

/**
 * A stable community-owned channel handle. Privacy and key changes update this same object.
 * Obtain handles with `community.getChannel(id)`; transport and store lifetimes belong to the community.
 */
export class ConcordChannel {
  /**
   * Observe shared publication dependencies for one action, without waiting for unrelated relay reads.
   * Target-specific edit/delete checks still run during the operation; a ready emission is not a capability.
   */
  writeReadiness$(action: ConcordChannelWriteAction = "send"): Observable<ConcordChannelWriteReadiness> {
    return this.context.writeReadiness(this.id, action).pipe(takeUntil(this.context.disposed$));
  }

  /** Local acquisition policy and activity, not network completeness. */
  readonly syncStatus$: Observable<ConcordChannelSyncStatus>;
  /** Explicit verified attachment reads using current channel visibility and access. */
  readonly media: ConcordChannelMedia;
  /** Capped local counts and their observed read boundary. */
  readonly unread$: Observable<ChannelUnread>;
  /** Newest visible unread channel messages and forum roots, up to the requested limit (default 100). */
  readonly unreadMessages$: UnreadList;
  /** @internal Per-channel contribution to the community Mentions inbox. */
  readonly unreadMentions$: UnreadList;
  /** Current metadata and local key accessibility; undefined when the channel is no longer listed. */
  readonly metadata$: Observable<ChannelView | undefined>;
  /** Whether current metadata and locally held keys allow reading new traffic. */
  readonly accessible$: Observable<boolean>;
  /** Visible messages and threaded replies, with edits applied without changing authenticated rumors. */
  readonly messages$: Observable<ConcordChannelMessage[]>;
  /** Latest visible message or threaded reply from locally retained history. */
  readonly lastMessage$: Observable<ConcordChannelMessage | undefined>;
  /** Verified, currently displayable pins. */
  readonly pins$: Observable<VerifiedPin[]>;
  /** Current authenticated typing and call signals; live-only, not chat history or membership. */
  readonly ephemeral$: Observable<Rumor>;
  /** Whether a send through this handle is active. */
  readonly sending$: Observable<boolean>;
  private readonly sending = new BehaviorSubject(0);
  private readonly drafts = new Map<string, ConcordChannelDraft>();

  /** @internal Creates a handle over the owner's existing stores and services without starting sync. */
  constructor(
    private readonly context: ChannelHandleContext,
    /** Stable channel identifier. */
    readonly id: string,
  ) {
    this.syncStatus$ = context.sync.observe(id).pipe(takeUntil(context.disposed$));
    this.media = context.media(id);
    this.metadata$ = context.views$.pipe(
      map((channels) => channels.find((channel) => channel.channel_id === id)),
      takeUntil(context.disposed$),
      shareReplay({ bufferSize: 1, refCount: true }),
    );
    this.accessible$ = this.metadata$.pipe(map((metadata) => metadata?.accessible ?? false), distinctUntilChanged());
    const scope = { account: context.pubkey, community: context.communityId, channel: id, ids: new Set<string>() };
    const unavailable = emptyUnread(scope, "unavailable");
    const state$ = defer(() => context.readStore.observe(id)).pipe(shareReplay({ bufferSize: 1, refCount: true }));
    const observe = (view: UnreadView, limit?: number) =>
      this.accessible$.pipe(
        switchMap((accessible) =>
          accessible
            ? combineLatest([state$, context.state$]).pipe(
              switchMap(([state]) =>
                state ? context.projection(id).unread$(state, view, context.attention, limit) : of(unavailable)
              ),
              catchError(() => of(unavailable)),
            )
            : of(emptyUnread(scope, "ready"))
        ),
        startWith(unavailable),
        takeUntil(context.disposed$),
        share({ connector: () => new ReplaySubject<typeof unavailable>(1) }),
      );
    this.unread$ = observe("summary").pipe(map((result) => result.summary));
    const rows = (view: UnreadView) =>
      unreadList((limit) =>
        observe(view, limit).pipe(
          map((result) =>
            result.summary.messages.coverage === "unavailable" ? undefined : result.rows.map((message) => {
              const collapsed = context.collapseReason(id, message.rumor, message.edit);
              return collapsed ? { ...message, collapsed } : message;
            })
          ),
        )
      );
    this.unreadMessages$ = rows("messages");
    this.unreadMentions$ = rows("mentions");
    this.messages$ = this.messageWindow$().pipe(
      map(({ rows }) => rows),
      distinctUntilChanged(sameChannelMessages),
      takeUntil(context.disposed$),
      // Drop the last projection on both ref-count teardown and community disposal.
      share({ connector: () => new ReplaySubject<ConcordChannelMessage[]>(1) }),
    );
    this.lastMessage$ = this.messages$.pipe(
      map((messages): ConcordChannelMessage | undefined => messages[0]),
      distinctUntilChanged(sameChannelMessage),
    );
    this.pins$ = this.observePins();
    this.ephemeral$ = defer(() => context.ephemerals(id)).pipe(takeUntil(context.disposed$));
    this.sending$ = this.sending.pipe(
      map((count) => count > 0),
      distinctUntilChanged(),
      takeUntil(context.disposed$),
    );
  }

  /** Community owning this handle and its storage. */
  get community(): ConcordCommunity {
    return this.context.owner;
  }

  /** Merge explicit overrides with this channel's previous overrides; omitted fields retain their settings. */
  setSync(policy: Partial<ConcordChannelSyncPolicy>): void {
    this.context.sync.set(this.id, policy);
  }

  /** Remove every channel override and inherit the community's initial defaults again. */
  resetSync(): void {
    this.context.sync.set(this.id, {}, true);
  }

  /** Ban-, moderation- and expiry-aware channel inputs, including edits, reactions and deletion requests. */
  timeline$(filters: Filter[] = [{}], limit?: number): Observable<Rumor[]> {
    return this.context.projection(this.id).timeline$(filters, limit).pipe(
      takeUntil(this.context.disposed$),
    );
  }

  /** Observe bounded visible inputs with readiness and a continuation coordinate. */
  timelineWindow$(filters: Filter[] = [{}], options?: ChannelWindowOptions): Observable<ChannelWindow<Rumor>> {
    return this.context.projection(this.id).timelineWindow$(filters, options).pipe(
      takeUntil(this.context.disposed$),
    );
  }

  /** Read an exact locally visible rumor without waiting for a new network arrival. */
  findRumor(id: string): Promise<Rumor | undefined> {
    return this.context.projection(this.id).find(id);
  }

  /** Observe a bounded message page; use `next` as the next call's `before` coordinate. */
  messageWindow$(
    options: ChannelWindowOptions = {},
  ): Observable<ChannelWindow<ConcordChannelMessage> & { readonly readBoundary: ObservedReadBoundary }> {
    return combineLatest([this.context.projection(this.id).messages$(options), this.context.state$]).pipe(
      map(([window]) => ({
        ...window,
        readBoundary: sealBoundary(
          observedBoundary(
            { account: this.context.pubkey, community: this.context.communityId, channel: this.id },
            window.rows,
          ),
        ),
        rows: window.rows.map((message) => {
          const collapsed = this.context.collapseReason(this.id, message.rumor, message.edit);
          return collapsed ? { ...message, collapsed } : message;
        }),
      })),
      takeUntil(this.context.disposed$),
    );
  }

  /** Persist the boundary captured by a displayed message window or channel badge snapshot. */
  async markRead(token: ObservedReadBoundary): Promise<void> {
    const boundary = openBoundary(token);
    if (boundary.channel !== this.id) throw new Error("Read boundary belongs to another channel");
    await this.context.readStore.mark([boundary]);
  }

  /** Send a message using the channel's current keys and epoch; resolves to its rumor ID. */
  async sendMessage(options: ConcordChannelSendOptions): Promise<string> {
    this.assertAvailable();
    this.sending.next(this.sending.value + 1);
    try {
      return await this.context.messaging.sendMessage(
        this.id,
        options.text,
        options.replyTo,
        options.files,
        options.emojis,
        options,
      );
    } finally {
      this.sending.next(this.sending.value - 1);
    }
  }

  /**
   * The persistent composer draft for this channel, or for a forum thread's reply composer when `threadId` names the
   * thread root. Returns the same object for the same composer. Drafts are saved as plaintext in the client's
   * `draftStore`, or kept in memory for this session when none is configured.
   */
  draft(threadId?: string): ConcordChannelDraft {
    const scope = threadId ?? "";
    let draft = this.drafts.get(scope);
    if (!draft) {
      const address: ConcordDraftAddress = {
        account: this.context.pubkey,
        communityId: this.context.communityId,
        channelId: this.id,
        ...(threadId === undefined ? {} : { threadId }),
      };
      const sender = threadId === undefined
        ? async (snapshot: Readonly<ConcordMessageDraft>, options: ConcordSendMessageOptions) => {
          await this.sendMessage({
            ...snapshot,
            emojis: snapshot.emojis && [...snapshot.emojis],
            files: snapshot.files && [...snapshot.files],
            ...options,
          });
        }
        : (snapshot: Readonly<ConcordMessageDraft>, options: ConcordSendMessageOptions) =>
          this.sendThreadReply(threadId, snapshot, options);
      draft = new ConcordChannelDraft(Object.freeze(address), sender, this.context.drafts);
      this.drafts.set(scope, draft);
    }
    return draft;
  }

  /** Releases draft handles while keeping saved drafts; called by the owning community on disposal. */
  dispose(): void {
    for (const draft of this.drafts.values()) draft.dispose();
    this.drafts.clear();
  }

  private async sendThreadReply(
    threadId: string,
    draft: Readonly<ConcordMessageDraft>,
    options?: ConcordSendMessageOptions,
  ): Promise<void> {
    if (draft.roles?.length) throw new Error("Thread reply drafts do not support role mentions");
    if (draft.replyTo || draft.subject !== undefined) {
      throw new Error("Thread reply drafts support text, files and custom emoji only");
    }
    const operation = new WriteOperation(options?.signal);
    operation.check();
    const parent = await operation.wait(this.findRumor(threadId));
    if (!parent) throw new Error("Thread root is not retained locally");
    await this.replyToThread(parent, draft.text, draft.emojis && [...draft.emojis], {
      ...options,
      files: draft.files && [...draft.files],
    });
  }

  /** Bind, seal and publish a custom rumor to this channel. */
  sendEvent(source: EventTemplate | PromiseLike<EventTemplate>, options?: ConcordWriteOptions): Promise<string> {
    this.assertAvailable();
    return this.context.messaging.sendEvent(this.id, source, options);
  }

  /** Publish a threaded reply with optional custom emoji definitions and file attachments (`options.files`, encrypted
   *  and uploaded as for {@link sendMessage}); resolves to the reply's rumor ID. */
  async replyToThread(
    parent: Rumor | string,
    text: string,
    emojis?: Emoji[],
    options?: ConcordThreadReplyOptions,
  ): Promise<string> {
    return this.context.messaging.replyToThread(
      this.id,
      await this.resolveTarget(parent, options),
      text,
      emojis,
      options,
    );
  }

  /** React to a message belonging to this channel; resolves to the reaction's rumor ID. */
  async react(target: Rumor | string, reaction: string | Emoji, options?: ConcordWriteOptions): Promise<string> {
    return this.context.messaging.react(this.id, await this.resolveTarget(target, options), reaction, options);
  }

  /** Replace the text and optional custom emoji definitions of a message belonging to this channel; resolves to the
   *  edit's rumor ID. */
  async editMessage(
    target: Rumor | string,
    text: string,
    emojis?: Emoji[],
    options?: ConcordWriteOptions,
  ): Promise<string> {
    return this.context.messaging.editMessage(
      this.id,
      await this.resolveTarget(target, options),
      text,
      emojis,
      options,
    );
  }

  /** Request an author deletion or an authorized moderator deletion; resolves to the request's rumor ID. */
  async deleteMessage(target: Rumor | string, options?: ConcordWriteOptions): Promise<string> {
    return this.context.messaging.deleteMessage(this.id, await this.resolveTarget(target, options), options);
  }

  /**
   * Build the original proof for a locally visible message or threaded reply, without publishing a Pin List.
   * Rejects when the message or its exact opening key is unavailable; no edit bundle is attached.
   */
  pinEntry(id: string): Promise<PinEntry> {
    this.assertAvailable();
    return this.context.projection(this.id).pinEntry(id);
  }

  /** Open the verified Pin List, distinguishing an unavailable list from a readable empty list. */
  pinList(): PinListRead {
    return this.context.pins.pinList(this.id);
  }

  /** Read the currently displayable pins, using the latest edits and hiding deleted, banned-author and expired pins by default. */
  getPins(options?: PinDisplayOptions): Promise<VerifiedPin[]> {
    return this.context.pins.pins(this.id, options);
  }

  /** Observe {@link getPins} with optional visibility overrides; completes when the community is disposed. */
  observePins(options?: PinDisplayOptions): Observable<VerifiedPin[]> {
    return defer(() => this.context.pins.pins$(this.id, options)).pipe(takeUntil(this.context.disposed$));
  }

  /**
   * Publish a verified replacement Pin List. Read with `getPins({ showBanned: true, showExpired: true })` before editing
   * an existing list to retain hidden pins. This replaces the whole list, not an atomic read-modify-write.
   */
  setPins(entries: PinEntry[], options?: ConcordWriteOptions): Promise<void> {
    this.assertAvailable();
    return this.context.pins.setPins(this.id, entries, options);
  }

  /** Delete this channel through the community's authority-checked administration service. */
  delete(options?: ConcordWriteOptions): Promise<void> {
    this.assertAvailable();
    return this.context.admin.deleteChannel(this.id, options);
  }

  /** Deliver this private channel's current key to a member through the community's checked grant path. */
  grantAccess(member: string, options?: ConcordWriteOptions): Promise<void> {
    this.assertPrivate();
    return this.context.admin.grantChannelAccess(this.id, member, options);
  }

  /** Rotate this private channel independently, preserving the listed recipients' access. */
  rotate(options: { keep: string[]; exclude?: string[]; signal?: AbortSignal }): Promise<void> {
    this.assertPrivate();
    return this.context.admin.rotateChannel(this.id, options);
  }

  /** Drop this device's key and erase local private history and media without affecting other members. */
  leave(): Promise<void> {
    this.assertPrivate();
    return this.context.leave(this.id);
  }

  private assertPrivate(): void {
    this.assertAvailable();
    if (!this.context.state$.value.channels.find((channel) => channel.channel_id === this.id)?.private) {
      throw new Error("This action requires a private channel");
    }
  }

  private assertTarget(target: Rumor): void {
    this.assertAvailable();
    if (target.tags.find((tag) => tag[0] === "channel")?.[1] !== this.id) {
      throw new Error("Message belongs to another channel");
    }
  }

  private async resolveTarget(target: Rumor | string, options?: ConcordWriteOptions): Promise<Rumor> {
    const operation = new WriteOperation(options?.signal);
    operation.check();
    this.assertAvailable();
    const rumor = typeof target === "string" ? await operation.wait(this.findRumor(target)) : target;
    if (!rumor) throw new Error("Message is not retained in this channel");
    this.assertTarget(rumor);
    return rumor;
  }

  private assertAvailable(): void {
    if (!this.context.listed(this.id)) throw new Error("Channel is no longer available");
  }
}
