import type { Emoji } from "applesauce-core/factories";
import type { EventTemplate, Rumor } from "applesauce-core/helpers/event";
import type { Filter } from "applesauce-core/helpers/filter";
import {
  BehaviorSubject,
  combineLatest,
  defer,
  distinctUntilChanged,
  map,
  type Observable,
  ReplaySubject,
  share,
  shareReplay,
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
import type { CommunityMessaging, ConcordSendMessageOptions } from "./messaging.ts";
import { ConcordChannelDraft } from "./drafts.ts";
import type { ConcordDraftAddress, ConcordDraftStore, ConcordMessageDraft } from "../storage/drafts/types.ts";
import type { ConcordChannelMedia } from "../media/services.ts";
import type { ChannelWindow, ChannelWindowOptions, EnvelopeChannelTimeline } from "./envelope-timeline.ts";

export type { ConcordChannelMessage } from "./messages.ts";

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
  projection(channelId: string): Pick<EnvelopeChannelTimeline, "timeline$" | "timelineWindow$" | "find" | "messages$">;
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
  /** Explicit verified attachment reads using current channel visibility and access. */
  readonly media: ConcordChannelMedia;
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
    this.media = context.media(id);
    this.metadata$ = context.views$.pipe(
      map((channels) => channels.find((channel) => channel.channel_id === id)),
      takeUntil(context.disposed$),
      shareReplay({ bufferSize: 1, refCount: true }),
    );
    this.accessible$ = this.metadata$.pipe(map((metadata) => metadata?.accessible ?? false), distinctUntilChanged());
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
  messageWindow$(options: ChannelWindowOptions = {}): Observable<ChannelWindow<ConcordChannelMessage>> {
    return combineLatest([this.context.projection(this.id).messages$(options), this.context.state$]).pipe(
      map(([window]) => ({
        ...window,
        rows: window.rows.map((message) => {
          const collapsed = this.context.collapseReason(this.id, message.rumor, message.edit);
          return collapsed ? { ...message, collapsed } : message;
        }),
      })),
      takeUntil(this.context.disposed$),
    );
  }

  /** Send a message using the channel's current keys and epoch. */
  async sendMessage(options: ConcordChannelSendOptions): Promise<void> {
    this.assertAvailable();
    this.sending.next(this.sending.value + 1);
    try {
      await this.context.messaging.sendMessage(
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
        ? (snapshot: Readonly<ConcordMessageDraft>, options: ConcordSendMessageOptions) =>
          this.sendMessage({
            ...snapshot,
            emojis: snapshot.emojis && [...snapshot.emojis],
            files: snapshot.files && [...snapshot.files],
            ...options,
          })
        : (snapshot: Readonly<ConcordMessageDraft>) => this.sendThreadReply(threadId, snapshot);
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

  private async sendThreadReply(threadId: string, draft: Readonly<ConcordMessageDraft>): Promise<void> {
    if (draft.files?.length || draft.replyTo || draft.subject !== undefined) {
      throw new Error("Thread reply drafts support text and custom emoji only");
    }
    const parent = await this.findRumor(threadId);
    if (!parent) throw new Error("Thread root is not retained locally");
    await this.replyToThread(parent, draft.text, draft.emojis && [...draft.emojis]);
  }

  /** Bind, seal and publish a custom rumor to this channel. */
  sendEvent(source: EventTemplate | PromiseLike<EventTemplate>): Promise<string> {
    this.assertAvailable();
    return this.context.messaging.sendEvent(this.id, source);
  }

  /** Publish a threaded reply with optional custom emoji definitions. */
  async replyToThread(parent: Rumor | string, text: string, emojis?: Emoji[]): Promise<void> {
    return this.context.messaging.replyToThread(this.id, await this.resolveTarget(parent), text, emojis);
  }

  /** React to a message belonging to this channel. */
  async react(target: Rumor | string, reaction: string | Emoji): Promise<void> {
    return this.context.messaging.react(this.id, await this.resolveTarget(target), reaction);
  }

  /** Replace the text and optional custom emoji definitions of a message belonging to this channel. */
  async editMessage(target: Rumor | string, text: string, emojis?: Emoji[]): Promise<void> {
    return this.context.messaging.editMessage(this.id, await this.resolveTarget(target), text, emojis);
  }

  /** Request an author deletion or an authorized moderator deletion. */
  async deleteMessage(target: Rumor | string): Promise<void> {
    return this.context.messaging.deleteMessage(this.id, await this.resolveTarget(target));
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
   * Publish a verified replacement Pin List. Read with `getPins({ showBanned: true })` before editing an existing list
   * so the replacement keeps pins that are normally hidden because their authors are banned.
   */
  setPins(entries: PinEntry[]): Promise<void> {
    this.assertAvailable();
    return this.context.pins.setPins(this.id, entries);
  }

  /** Delete this channel through the community's authority-checked administration service. */
  delete(): Promise<void> {
    this.assertAvailable();
    return this.context.admin.deleteChannel(this.id);
  }

  /** Deliver this private channel's current key to a member through the community's checked grant path. */
  grantAccess(member: string): Promise<void> {
    this.assertPrivate();
    return this.context.admin.grantChannelAccess(this.id, member);
  }

  /** Rotate this private channel independently, preserving the listed recipients' access. */
  rotate(options: { keep: string[]; exclude?: string[] }): Promise<void> {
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

  private async resolveTarget(target: Rumor | string): Promise<Rumor> {
    this.assertAvailable();
    const rumor = typeof target === "string" ? await this.findRumor(target) : target;
    if (!rumor) throw new Error("Message is not retained in this channel");
    this.assertTarget(rumor);
    return rumor;
  }

  private assertAvailable(): void {
    if (!this.context.listed(this.id)) throw new Error("Channel is no longer available");
  }
}
