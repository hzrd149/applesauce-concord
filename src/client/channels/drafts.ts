// Persistent composer drafts for channel handles. Drafts are local plaintext: they are never sealed, wrapped or
// published until sent. Persistence is delegated to an app-chosen ConcordDraftStore backend.

import type { Emoji } from "applesauce-core/factories";
import { BehaviorSubject, defer, type Observable, ReplaySubject, switchMap, takeUntil } from "rxjs";
import type { ConcordSendMessageOptions } from "./messaging.ts";

/** Editable composer state. Fields mirror `ConcordChannelSendOptions`, so a draft spreads into `sendMessage`. */
export interface ConcordMessageDraft {
  /** Unmodified message text, including an empty draft. */
  text: string;
  /** Parent message when composing a reply. */
  replyTo?: { id: string; author: string };
  /** Forum post title. */
  subject?: string;
  /** Custom emoji used in the text. */
  emojis?: Emoji[];
  /** Attachments staged for sending. */
  files?: readonly File[];
}

/** Identifies one composer's draft: a channel's composer, or a forum thread's reply composer when `threadId` is set. */
export interface ConcordDraftAddress {
  /** Hex public key of the signed-in account, so one store can serve several accounts. */
  account: string;
  /** Community id. */
  communityId: string;
  /** Channel id. */
  channelId: string;
  /** Thread root rumor id for a forum thread's reply composer. */
  threadId?: string;
}

/**
 * Persistence for composer drafts, passed as `ConcordClientOptions.draftStore`. A store saves and restores a whole
 * draft, text and attachments together; Concord serializes the calls for each address. Use one of the provided
 * backends (`createMemoryDraftStore`, `createKeyValueDraftStore`, `createIndexedDBDraftStore`,
 * `createSQLiteDraftStore`) or implement this interface directly. Drafts are stored as plaintext.
 */
export interface ConcordDraftStore {
  /** Resolves the saved draft for an address, or `undefined` when there is none. */
  get(address: ConcordDraftAddress): Promise<ConcordMessageDraft | undefined>;
  /** Replaces the saved draft for an address, including its attachments. */
  set(address: ConcordDraftAddress, draft: ConcordMessageDraft): Promise<void>;
  /** Removes the saved draft and its attachments; clearing a missing draft is not an error. */
  clear(address: ConcordDraftAddress): Promise<void>;
}

/** Publishes a draft snapshot; supplied by the channel that owns the draft. */
export type ConcordDraftSender = (
  draft: Readonly<ConcordMessageDraft>,
  options: ConcordSendMessageOptions,
) => Promise<void>;

const INVALID = "Invalid channel draft";

function isReplyTo(value: unknown): value is { id: string; author: string } {
  const reply = value as { id?: unknown; author?: unknown } | null;
  return typeof reply === "object" && reply !== null && typeof reply.id === "string" &&
    typeof reply.author === "string";
}

function isEmoji(value: unknown): value is Emoji {
  const emoji = value as { shortcode?: unknown; url?: unknown; address?: unknown } | null;
  return typeof emoji === "object" && emoji !== null && typeof emoji.shortcode === "string" &&
    typeof emoji.url === "string" && (emoji.address === undefined || typeof emoji.address === "object");
}

/**
 * Validates a draft and returns a frozen copy that later caller mutations cannot reach; empty optional fields are
 * dropped.
 * @throws if the value is not a valid {@link ConcordMessageDraft}
 */
export function snapshotDraft(value: unknown): Readonly<ConcordMessageDraft> {
  if (!value || typeof value !== "object") throw new Error(INVALID);
  const draft = value as ConcordMessageDraft;
  if (
    typeof draft.text !== "string" ||
    (draft.replyTo !== undefined && !isReplyTo(draft.replyTo)) ||
    (draft.subject !== undefined && typeof draft.subject !== "string") ||
    (draft.emojis !== undefined && (!Array.isArray(draft.emojis) || !draft.emojis.every(isEmoji))) ||
    (draft.files !== undefined && (!Array.isArray(draft.files) || !draft.files.every((file) => file instanceof File)))
  ) {
    throw new Error(INVALID);
  }

  const snapshot: ConcordMessageDraft = { text: draft.text };
  if (draft.replyTo) snapshot.replyTo = Object.freeze({ id: draft.replyTo.id, author: draft.replyTo.author });
  if (draft.subject !== undefined) snapshot.subject = draft.subject;
  if (draft.emojis?.length) snapshot.emojis = Object.freeze(structuredClone(draft.emojis)) as Emoji[];
  if (draft.files?.length) snapshot.files = Object.freeze([...draft.files]);
  return Object.freeze(snapshot);
}

/**
 * One composer's editable draft. Obtain it with `channel.draft()` for the channel composer or
 * `channel.draft(threadRootId)` for a forum thread's reply composer. Edits are serialized and saved to the client's
 * `draftStore` before subscribers are notified; without a store the draft lasts for the session.
 */
export class ConcordChannelDraft {
  private readonly current = new BehaviorSubject<Readonly<ConcordMessageDraft> | undefined>(undefined);
  private readonly destroyed = new ReplaySubject<void>(1);
  private operations: Promise<unknown> = Promise.resolve();
  private loaded = false;
  private disposed = false;

  /** The current draft, restored from the store on subscription without starting network work. */
  readonly draft$: Observable<Readonly<ConcordMessageDraft> | undefined>;

  /** Created by `ConcordChannel.draft()`; apps should not construct drafts directly. */
  constructor(
    /** Where this draft is stored. */
    readonly address: Readonly<ConcordDraftAddress>,
    private readonly sender: ConcordDraftSender,
    private readonly store?: ConcordDraftStore | undefined,
  ) {
    this.draft$ = defer(() => this.load()).pipe(
      switchMap(() => this.current.asObservable()),
      takeUntil(this.destroyed),
    );
  }

  private assertActive(): void {
    if (this.disposed) throw new Error("Channel draft is disposed");
  }

  private enqueue<T>(operation: () => Promise<T>): Promise<T> {
    const result = this.operations.then(async () => {
      this.assertActive();
      return operation();
    });
    // A failed operation must not prevent later edits or a storage retry.
    this.operations = result.catch(() => undefined);
    return result;
  }

  /**
   * Restores the saved draft once and returns the current value.
   * @throws if disposed, the store fails, or it returns an invalid draft
   */
  load(): Promise<Readonly<ConcordMessageDraft> | undefined> {
    return this.enqueue(async () => {
      if (!this.loaded) {
        const saved = await this.store?.get(this.address);
        this.assertActive();
        this.loaded = true;
        this.current.next(saved === undefined ? undefined : snapshotDraft(saved));
      }
      return this.current.value;
    });
  }

  /**
   * Saves a draft before notifying subscribers. The draft is copied, so later mutations of the argument are ignored.
   * @throws if disposed, the draft is invalid, or the store fails
   */
  set(draft: ConcordMessageDraft): Promise<void> {
    let snapshot: Readonly<ConcordMessageDraft>;
    try {
      snapshot = snapshotDraft(draft);
    } catch (error) {
      return Promise.reject(error);
    }
    return this.enqueue(async () => {
      await this.store?.set(this.address, snapshot);
      this.assertActive();
      this.loaded = true;
      this.current.next(snapshot);
    });
  }

  /**
   * Removes the saved draft and its attachments before notifying subscribers.
   * @throws if disposed or the store fails
   */
  clear(): Promise<void> {
    return this.enqueue(() => this.remove());
  }

  /**
   * Sends the current draft through its channel, then removes it only if it was not edited while sending, so text
   * typed during an upload is kept. A failed send keeps the draft.
   * @throws if disposed, there is no draft to send, or sending fails
   */
  async send(options: ConcordSendMessageOptions = {}): Promise<void> {
    const snapshot = await this.load();
    if (!snapshot || (snapshot.text.trim() === "" && !snapshot.files?.length)) {
      throw new Error("No channel draft to send");
    }
    await this.sender(snapshot, options);
    // Each successful `set` creates a new frozen snapshot, so identity tells whether the draft changed.
    await this.enqueue(async () => {
      if (this.current.value === snapshot) await this.remove();
    });
  }

  private async remove(): Promise<void> {
    await this.store?.clear(this.address);
    this.assertActive();
    this.loaded = true;
    this.current.next(undefined);
  }

  /** Releases local draft state while keeping the saved draft; called when the owning community is disposed. */
  dispose(): void {
    if (this.disposed) return;
    this.disposed = true;
    this.destroyed.next();
    this.destroyed.complete();
    this.current.next(undefined);
    this.current.complete();
  }
}
