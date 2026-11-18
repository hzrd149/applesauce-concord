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
import { channelMessages, type ConcordChannelMessage, sameChannelMessage, sameChannelMessages } from "./messages.ts";
import type { PinEntry, VerifiedPin } from "../../helpers/pins.ts";
import type { ConcordCommunity } from "../community.ts";
import type { ConcordRumorStore } from "../storage/databases/factory.ts";
import type { ChannelView } from "./channel-view.ts";
import type { ConcordSendMessageOptions } from "./messaging.ts";
import { ConcordChannelDraft } from "./drafts.ts";
import type { ConcordDraftAddress, ConcordMessageDraft } from "../storage/drafts/types.ts";
import type { ConcordChannelMedia } from "../media/services.ts";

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
 * A stable community-owned channel handle. Public channels share the community rumor store;
 * private channels use dedicated stores. Privacy and key changes update this same object.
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
  /** Whether a send through this handle is active. */
  readonly sending$: Observable<boolean>;
  private readonly sending = new BehaviorSubject(0);
  private readonly drafts = new Map<string, ConcordChannelDraft>();

  /** Creates a handle over the owner's existing stores and services without starting sync. */
  constructor(
    /** Community owning this handle and its storage. */
    readonly community: ConcordCommunity,
    /** Stable channel identifier. */
    readonly id: string,
  ) {
    this.media = community.channelMedia(id);
    this.metadata$ = community.channelViews$.pipe(
      map((channels) => channels.find((channel) => channel.channel_id === id)),
      takeUntil(community.disposed$),
      shareReplay({ bufferSize: 1, refCount: true }),
    );
    this.accessible$ = this.metadata$.pipe(map((metadata) => metadata?.accessible ?? false), distinctUntilChanged());
    this.messages$ = combineLatest([this.timeline$(), community.state$]).pipe(
      map(([rumors]) =>
        channelMessages(id, rumors).map((message) => {
          const collapsed = community.messageCollapseReason(id, message.rumor, message.edit);
          return collapsed ? { ...message, collapsed } : message;
        })
      ),
      distinctUntilChanged(sameChannelMessages),
      takeUntil(community.disposed$),
      // Drop the last projection on both ref-count teardown and community disposal.
      share({ connector: () => new ReplaySubject<ConcordChannelMessage[]>(1) }),
    );
    this.lastMessage$ = this.messages$.pipe(
      map((messages): ConcordChannelMessage | undefined => messages[0]),
      distinctUntilChanged(sameChannelMessage),
    );
    this.pins$ = defer(() => community.pins$(id)).pipe(takeUntil(community.disposed$));
    this.sending$ = this.sending.pipe(
      map((count) => count > 0),
      distinctUntilChanged(),
      takeUntil(community.disposed$),
    );
  }

  /** Raw storage for new inputs; shared for public channels, dedicated for private channels. Use timeline$ for scoped reads. */
  get rumorStore(): ConcordRumorStore {
    this.assertAvailable();
    return this.community.channelStore(this.id);
  }

  /** Ban-, moderation- and expiry-aware channel inputs, including edits, reactions and deletion requests. */
  timeline$(filters: Filter[] = [{}]): Observable<Rumor[]> {
    return this.community.channelTimeline(this.id, filters).pipe(takeUntil(this.community.disposed$));
  }

  /** Send a message using the channel's current keys and epoch. */
  async sendMessage(options: ConcordChannelSendOptions): Promise<void> {
    this.assertAvailable();
    this.sending.next(this.sending.value + 1);
    try {
      await this.community.sendMessage(this.id, options.text, options.replyTo, options.files, options.emojis, options);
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
        account: this.community.pubkey,
        communityId: this.community.communityId,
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
      draft = new ConcordChannelDraft(Object.freeze(address), sender, this.community.draftStore);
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
    const parent = await this.rumorStore.getEvent(threadId);
    if (!parent) throw new Error("Thread root is not retained locally");
    await this.replyToThread(parent, draft.text, draft.emojis && [...draft.emojis]);
  }

  /** Bind, seal and publish a custom rumor to this channel. */
  sendEvent(source: EventTemplate | PromiseLike<EventTemplate>): Promise<string> {
    this.assertAvailable();
    return this.community.sendEvent(this.id, source);
  }

  /** Publish a threaded reply with optional custom emoji definitions. */
  replyToThread(parent: Rumor, text: string, emojis?: Emoji[]): Promise<void> {
    this.assertTarget(parent);
    return this.community.replyToThread(this.id, parent, text, emojis);
  }

  /** React to a message belonging to this channel. */
  react(target: Rumor, reaction: string | Emoji): Promise<void> {
    this.assertTarget(target);
    return this.community.react(this.id, target, reaction);
  }

  /** Replace the text and optional custom emoji definitions of a message belonging to this channel. */
  editMessage(target: Rumor, text: string, emojis?: Emoji[]): Promise<void> {
    this.assertTarget(target);
    return this.community.editMessage(this.id, target, text, emojis);
  }

  /** Request an author deletion or an authorized moderator deletion. */
  deleteMessage(target: Rumor): Promise<void> {
    this.assertTarget(target);
    return this.community.deleteMessage(this.id, target);
  }

  /** Publish a verified replacement Pin List. */
  setPins(entries: PinEntry[]): Promise<void> {
    this.assertAvailable();
    return this.community.setPins(this.id, entries);
  }

  /** Delete this channel through the community's authority-checked administration service. */
  delete(): Promise<void> {
    this.assertAvailable();
    return this.community.deleteChannel(this.id);
  }

  /** Deliver this private channel's current key to a member through the community's checked grant path. */
  grantAccess(member: string): Promise<void> {
    this.assertPrivate();
    return this.community.grantChannelAccess(this.id, member);
  }

  /** Rotate this private channel independently, preserving the listed recipients' access. */
  rotate(options: { keep: string[]; exclude?: string[] }): Promise<void> {
    this.assertPrivate();
    return this.community.rotateChannel(this.id, options);
  }

  /** Drop local access to this private channel without rotating other members' keys. */
  leave(): Promise<void> {
    this.assertPrivate();
    return this.community.leaveChannel(this.id);
  }

  private assertPrivate(): void {
    this.assertAvailable();
    if (!this.community.state$.value.channels.find((channel) => channel.channel_id === this.id)?.private) {
      throw new Error("This action requires a private channel");
    }
  }

  private assertTarget(target: Rumor): void {
    this.assertAvailable();
    if (target.tags.find((tag) => tag[0] === "channel")?.[1] !== this.id) {
      throw new Error("Message belongs to another channel");
    }
  }

  private assertAvailable(): void {
    if (!this.community.getChannel(this.id)) throw new Error("Channel is no longer available");
  }
}
