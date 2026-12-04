// Composer draft shapes and the ConcordDraftStore persistence seam. Drafts are local plaintext.

import type { Emoji } from "applesauce-core/factories";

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
  /** Role ids mentioned by name in the text; validated against current Roles when sent through `sendMessage`. */
  roles?: readonly string[];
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
    (draft.roles !== undefined &&
      (!Array.isArray(draft.roles) || !draft.roles.every((role) => typeof role === "string"))) ||
    (draft.files !== undefined && (!Array.isArray(draft.files) || !draft.files.every((file) => file instanceof File)))
  ) {
    throw new Error(INVALID);
  }

  const snapshot: ConcordMessageDraft = { text: draft.text };
  if (draft.replyTo) snapshot.replyTo = Object.freeze({ id: draft.replyTo.id, author: draft.replyTo.author });
  if (draft.subject !== undefined) snapshot.subject = draft.subject;
  if (draft.emojis?.length) snapshot.emojis = Object.freeze(structuredClone(draft.emojis)) as Emoji[];
  if (draft.roles?.length) snapshot.roles = Object.freeze([...draft.roles]);
  if (draft.files?.length) snapshot.files = Object.freeze([...draft.files]);
  return Object.freeze(snapshot);
}
