// The channel send methods of ONE community (CORD-03 §3): chat messages and titled forum posts, thread replies,
// reactions, edits and deletion requests. Compose and revalidate against one coherent channel route.

import { ChatMessageFactory, CommentFactory, ReactionFactory } from "applesauce-common/factories";
import { addMediaAttachments } from "applesauce-common/operations/media-attachment";
import { DeleteFactory, type Emoji } from "applesauce-core/factories";
import type { EventTemplate } from "applesauce-core/helpers/event";
import { ensureKTag } from "applesauce-core/helpers/factory";
import { includeEmojis } from "applesauce-core/operations/content";

import { assertSubject } from "../../helpers/caps.ts";
import type { AttachmentEncryption, MediaAttachment } from "../../helpers/imeta.ts";
import { canActOn, communityChannelPermissions, resolveStanding, vacVerifier } from "../../helpers/permissions.ts";
import { EditFactory } from "../../factories/edit.ts";
import {
  bindToChannel,
  includeMediaEncryption,
  includeRoleMentions,
  includeSubject,
  type MediaEncryption,
} from "../../operations/channel.ts";
import { type CommunityState, PERM, type Role, type Rumor } from "../../types.ts";
import type { ConcordUploader, ConcordUploadProgress } from "../media/uploader.ts";
import {
  chooseUploadTargets,
  type ConcordUploadTargets,
  getCommunityMediaServers,
} from "../../helpers/media-servers.ts";
import type { PlanePublishOptions, Publisher } from "../runtime/publisher.ts";
import { sameActionCoordinate } from "../runtime/community-runtime.ts";
import type { ControlEditionWriter } from "../administration/edition-writer.ts";
import type { Authority } from "../state/authority.ts";
import type { ChannelEvidenceQueries } from "./envelope-timeline.ts";
import { MissingChannelKeyError } from "./capability-error.ts";
import type { ModerationAuthority } from "./timeline.ts";
import { type ConcordWriteOptions, WriteOperation } from "../runtime/write-operation.ts";
import { ChannelReadinessPending, ConcordChannelNotReadyError } from "./write-readiness.ts";

/** Options for {@link CommunityMessaging.sendMessage}. */
export interface ConcordSendMessageOptions extends ConcordWriteOptions {
  /** Reports attachment progress across the whole send, so a composer can show one
   *  aggregate indicator rather than guessing which file is in flight. */
  onUploadProgress?: (progress: ConcordUploadProgress) => void;
  /** Title of a forum post: the message carries one `subject` tag (CORD-03 §3). A blank or whitespace-only
   *  title publishes no tag; a longer title than 256 UTF-8 bytes rejects with a `RangeError` before anything is
   *  uploaded or signed. A non-blank title is published verbatim, never trimmed. */
  subject?: string;
  /** Role ids the message mentions (CORD-03 §3), written as `["role", id]` tags. Each must be a live Role of the
   *  community whose name the text spells as `@` and the name byte for byte, at most 16 distinct; otherwise the send
   *  rejects (`RangeError` over the cap, `TypeError` for an unknown or unnamed Role) before anything is uploaded or
   *  signed. Whether holders are notified is the readers' call (CORD-04 §8). */
  roles?: readonly string[];
}

/** Options for {@link CommunityMessaging.replyToThread}. */
export interface ConcordThreadReplyOptions extends ConcordWriteOptions {
  /** Files to encrypt, upload and attach, as on a chat message. */
  files?: Blob[];
  /** Reports attachment progress across the whole reply, as {@link ConcordSendMessageOptions.onUploadProgress}. */
  onUploadProgress?: (progress: ConcordUploadProgress) => void;
}

/** A message carries at most this many Role mention tags (CORD-03 §3). */
const MAX_ROLE_MENTIONS = 16;

/** Validate Role mention ids against the community's Roles and the message text (CORD-03 §3, CORD-04 §8). */
function roleMentions(roleIds: readonly string[] | undefined, text: string, roles: readonly Role[]): string[] {
  const ids = [...new Set(roleIds ?? [])];
  if (ids.length > MAX_ROLE_MENTIONS) {
    throw new RangeError(`too many role mentions (${ids.length} > ${MAX_ROLE_MENTIONS})`);
  }
  for (const id of ids) {
    if (!/^[0-9a-f]{64}$/.test(id)) throw new TypeError(`role mention is not a lowercase hex role id: ${id}`);
    const role = roles.find((r) => r.role_id === id && !r.deleted);
    if (!role) throw new TypeError(`role mention names no live role: ${id}`);
    if (!role.name || !text.includes(`@${role.name}`)) {
      throw new TypeError(`role mention ${id} is not named in the text as @${role.name}`);
    }
  }
  return ids;
}

/** The parent a chat message replies to. */
type ReplyParent = { id: string; author: string };

interface CommunityMessagingOptions {
  /** Check before factory, signer or attachment work; publication still checks again. */
  assertReady(channelId: string, kind: number): void | Promise<void>;
  readonly authority: Pick<Authority, "current">;
  readonly channels: ChannelEvidenceQueries;
  readonly privateWrites: { assertPrivateWrite(channelId: string): void };
  readonly publisher: Pick<Publisher, "publish">;
  readonly editions: Pick<ControlEditionWriter, "pubkey" | "vacFor">;
  readonly uploader?: ConcordUploader;
  /** Where the community's uploads go, abandoning any wait on `signal`; without it, only the community's own servers
   *  are offered to the uploader. */
  uploadTargets?(signal?: AbortSignal): Promise<ConcordUploadTargets>;
}

/** Reversible deletion authority shared by dispatch and the target timeline. */
export function moderationAuthority(state: CommunityState, channelId?: string): ModerationAuthority {
  const owner = state.material.owner;
  const roles = new Map(state.roles.map((role) => [role.role_id, role]));
  const standing = (member: string) => resolveStanding(member, owner, roles, state.grants);
  const verify = vacVerifier(state, state.everyone ? 0n : PERM.MANAGE_MESSAGES);
  return (moderator, author, vac) => {
    const target = standing(author);
    const actor = standing(moderator);
    const allowed = state.everyone && channelId ? communityChannelPermissions(state, channelId, moderator) : undefined;
    return !target.isOwner && (!state.everyone || allowed !== undefined) &&
      canActOn({ ...actor, permissions: allowed ?? actor.permissions }, target, PERM.MANAGE_MESSAGES) &&
      (moderator === owner || verify(moderator, vac, author));
  };
}

/** Split `sendMessage`'s overloaded third argument into the reply parent and the options, refusing ambiguous calls. */
function sendMessageArguments(
  third: unknown,
  files: Blob[] | undefined,
  emojis: Emoji[] | undefined,
  positionalOptions: ConcordSendMessageOptions | undefined,
): { replyTo: ReplyParent | undefined; options: ConcordSendMessageOptions } {
  if (third === undefined || third === null) return { replyTo: undefined, options: positionalOptions ?? {} };
  if (typeof third !== "object") {
    throw new TypeError("sendMessage: the third argument must be a reply parent or options");
  }
  const fields = third as Record<string, unknown>;
  if (typeof fields.id === "string" && typeof fields.author === "string") {
    if ("subject" in fields) {
      throw new TypeError("sendMessage: pass subject in the options argument, not on the reply parent");
    }
    return { replyTo: { id: fields.id, author: fields.author }, options: positionalOptions ?? {} };
  }
  if ("id" in fields || "author" in fields) {
    throw new TypeError("sendMessage: a reply parent needs a string id and a string author");
  }
  if (files !== undefined || emojis !== undefined || positionalOptions !== undefined) {
    throw new TypeError(
      "sendMessage: an options object as the third argument takes no positional files, emojis or options",
    );
  }
  return { replyTo: undefined, options: third as ConcordSendMessageOptions };
}

/** Reject a target that binds itself to another channel through its `channel` tag (CORD-03 §3), matching the
 *  channel-handle guard. Bare ids and `{ id, kind }` pairs carry no binding and stay allowed; nothing here looks a
 *  target up in another channel's store. */
function assertTargetChannel(channelId: string, target: string | Pick<Rumor, "id" | "kind">): void {
  if (typeof target === "string") return;
  const bound = (target as Partial<Pick<Rumor, "tags">>).tags?.find((tag) => tag[0] === "channel")?.[1];
  if (bound !== undefined && bound !== channelId) throw new Error("Message belongs to another channel");
}

/** The message publishing actions of one community. */
export class CommunityMessaging {
  constructor(private readonly host: CommunityMessagingOptions) {}

  private async preflight(channelId: string, kind: number): Promise<void> {
    try {
      await this.host.assertReady(channelId, kind);
    } catch (error) {
      if (error instanceof ChannelReadinessPending) {
        throw new ConcordChannelNotReadyError(error.channelId, error.reason);
      }
      throw error;
    }
  }

  private coordinate(channelId: string) {
    const snapshot = this.host.authority.current;
    const channel = snapshot.state.channels.find(({ channel_id }) => channel_id === channelId);
    const address = snapshot.planes.channels.get(channelId)?.pk;
    if (channel?.private) {
      if (!snapshot.material.channels.some(({ id }) => id === channelId)) throw new MissingChannelKeyError(channelId);
      this.host.privateWrites.assertPrivateWrite(channelId);
    }
    if (!address) throw new Error("unknown channel");
    return {
      material: snapshot.material,
      address,
      epoch: snapshot.planes.channelEpochs.get(channelId) ?? snapshot.material.root_epoch,
    };
  }

  private publish(
    channelId: string,
    draft: EventTemplate,
    initial: ReturnType<CommunityMessaging["coordinate"]>,
    options?: PlanePublishOptions,
  ): Promise<string> {
    const assertCurrent = () => {
      const selected = this.coordinate(channelId);
      if (
        !sameActionCoordinate(initial.material, selected.material) ||
        initial.epoch !== selected.epoch || initial.address !== selected.address
      ) {
        throw new Error("channel binding changed before publication");
      }
      options?.assertCurrent?.();
    };
    assertCurrent();
    return this.host.publisher.publish({ plane: "channel", channelId }, draft, { ...options, assertCurrent });
  }

  /** Bind a built draft to its channel and publish it; resolves to the inner rumor ID. */
  private async publishBound(
    channelId: string,
    kind: number,
    build: () => PromiseLike<EventTemplate>,
    options?: ConcordWriteOptions,
  ): Promise<string> {
    const operation = new WriteOperation(options?.signal);
    operation.check();
    const initial = this.coordinate(channelId);
    await operation.wait(this.preflight(channelId, kind));
    const rumor = await operation.wait(bindToChannel(channelId, initial.epoch)(await operation.wait(build())));
    return await this.publish(channelId, rumor, initial, { operation });
  }

  /** Bind and publish a channel event; resolves to the signed inner rumor ID. */
  async sendEvent(
    channelId: string,
    source: PromiseLike<EventTemplate> | EventTemplate,
    options?: PlanePublishOptions,
  ): Promise<string> {
    const operation = options?.operation ?? new WriteOperation(options?.signal);
    operation.check();
    const initial = this.coordinate(channelId);
    const rumor = await operation.wait(
      bindToChannel(channelId, initial.epoch)(await operation.wait(Promise.resolve(source))),
    );
    return await this.publish(channelId, rumor, initial, { ...options, operation });
  }

  /** Send a chat message, optionally titled, with attachments, a reply parent and custom emoji. Files are
   *  encrypted and uploaded before the message is published, so the rumor never references a blob that is not
   *  yet retrievable. The third argument is the reply parent when it has a string `id` and `author` (then `options`
   *  is the sixth argument) and the options object when it has neither key. Ambiguous calls reject with a
   *  `TypeError` before anything is uploaded: a third argument with only one of `id`/`author` or a non-string one, a
   *  reply parent carrying `subject`, or an options object combined with positional `files`, `emojis` or options.
   *  Resolves to the sent message's rumor ID. */
  async sendMessage(
    channelId: string,
    text: string,
    third?: ReplyParent | ConcordSendMessageOptions | null,
    files?: Blob[],
    emojis?: Emoji[],
    positionalOptions?: ConcordSendMessageOptions,
  ): Promise<string> {
    const { replyTo, options } = sendMessageArguments(third, files, emojis, positionalOptions);
    const operation = new WriteOperation(options.signal);
    operation.check();
    // Cap the title before the channel key, any upload or any signing (CORD-03 §3); a blank title adds no tag.
    const subject = typeof options.subject === "string" && options.subject.trim() !== "" ? options.subject : undefined;
    if (subject !== undefined) assertSubject(subject);
    const roles = roleMentions(options.roles, text, this.host.authority.current.state.roles);

    const initial = this.coordinate(channelId);
    await operation.wait(this.preflight(channelId, 9));
    const { content, attachments, encryption } = await this.uploadAttachments(
      files,
      text,
      initial,
      options,
      operation,
    );

    let factory = ChatMessageFactory.create(content, { emojis });
    if (replyTo) factory = factory.replyTo({ id: replyTo.id, author: replyTo.author });
    if (attachments.length) factory = factory.attachments(attachments);

    let rumor: EventTemplate = await factory;
    if (subject !== undefined) rumor = await includeSubject(subject)(rumor);
    if (roles.length) rumor = await includeRoleMentions(roles)(rumor);
    rumor = await bindToChannel(channelId, initial.epoch)(rumor);
    rumor = await includeMediaEncryption(encryption)(rumor);
    operation.check();
    return await this.publishUploaded(channelId, rumor, initial, operation, attachments.length > 0);
  }

  /** Encrypt and upload `files` through the uploader to the community's upload targets, in order, reporting progress
   *  across the whole send. Resolves to the text with each attachment URL appended on its own line, the attachments
   *  for NIP-92 `imeta` tags, and the client-encryption fields to decorate them with. */
  private async uploadAttachments(
    files: readonly Blob[] | undefined,
    text: string,
    initial: ReturnType<CommunityMessaging["coordinate"]>,
    options: { onUploadProgress?: (progress: ConcordUploadProgress) => void },
    operation: WriteOperation,
  ): Promise<{ content: string; attachments: MediaAttachment[]; encryption: MediaEncryption[] }> {
    let content = text;
    const attachments: MediaAttachment[] = [];
    if (!files?.length) return { content, attachments, encryption: [] };
    const uploader = this.host.uploader;
    if (!uploader) throw new Error("no uploader configured: cannot send file attachments");
    const targets = await operation.wait(
      this.host.uploadTargets?.(operation.signal) ??
        chooseUploadTargets(getCommunityMediaServers(this.host.authority.current.state.metadata), []),
    );
    for (let i = 0; i < files.length; i++) {
      let phase: ConcordUploadProgress["phase"] | undefined;
      // Each phase is reported once per file, even when the uploader repeats the one the library announced.
      const emit = (next: ConcordUploadProgress["phase"]) => {
        if (next === phase) return;
        phase = next;
        options.onUploadProgress?.({ total: files.length, done: i, phase });
      };
      emit("encrypting");
      operation.check();
      const attachment = await operation.wait(
        uploader.upload(files[i], initial.material.community_id, { targets, onProgress: emit }),
      );
      if (!attachment.url) throw new Error("uploader did not return a url");
      attachments.push(attachment);
      options.onUploadProgress?.({ total: files.length, done: i + 1, phase: phase ?? "uploading" });
      content = content ? `${content}\n${attachment.url}` : attachment.url;
    }
    const encryption = attachments
      .filter(
        (a): a is MediaAttachment & { url: string; encryption: AttachmentEncryption } => !!a.url && !!a.encryption,
      )
      .map((a) => ({ url: a.url, ...a.encryption }));
    return { content, attachments, encryption };
  }

  /** Publish a rumor whose attachments (if any) were already uploaded. */
  private async publishUploaded(
    channelId: string,
    rumor: EventTemplate,
    initial: ReturnType<CommunityMessaging["coordinate"]>,
    operation: WriteOperation,
    uploaded: boolean,
  ): Promise<string> {
    try {
      return await this.publish(channelId, rumor, initial, { operation });
    } catch (error) {
      // Attachment upload is an external effect even though the chat publication has not committed.
      if (uploaded && error instanceof ConcordChannelNotReadyError) {
        throw new Error("channel readiness changed after attachment upload", { cause: error });
      }
      throw error;
    }
  }

  /**
   * Post a forum thread to a channel.
   *
   * @deprecated Use `sendMessage(channelId, body, { subject: title })`. This publishes a titled kind 9 post
   * (CORD-03 §3), never a kind 11; kind 11 roots already retained stay readable and are never rewritten.
   */
  sendThread(channelId: string, title: string, body = "", options?: ConcordWriteOptions): Promise<string> {
    return this.sendMessage(channelId, body, { ...options, subject: title });
  }

  /** Reply to a channel thread with a NIP-22 kind 1111 comment (CORD-03 §3), with optional custom emoji definitions
   *  and file attachments; resolves to the reply's rumor ID. Files go exactly as on {@link sendMessage}: encrypted
   *  and uploaded to the community's upload targets before the reply is published, their URLs appended to the body
   *  and described by NIP-92 `imeta` tags carrying the decryption fields. A parent whose `channel` tag names another
   *  channel rejects before anything is uploaded, built or signed. */
  async replyToThread(
    channelId: string,
    parent: Rumor,
    body: string,
    emojis?: Emoji[],
    options: ConcordThreadReplyOptions = {},
  ): Promise<string> {
    assertTargetChannel(channelId, parent);
    if (!options.files?.length) {
      return this.publishBound(channelId, 1111, () => CommentFactory.create(parent, body, { emojis }), options);
    }
    const operation = new WriteOperation(options.signal);
    operation.check();
    const initial = this.coordinate(channelId);
    await operation.wait(this.preflight(channelId, 1111));
    const { content, attachments, encryption } = await this.uploadAttachments(
      options.files,
      body,
      initial,
      options,
      operation,
    );
    let rumor: EventTemplate = await CommentFactory.create(parent, content, { emojis });
    rumor = await addMediaAttachments(attachments)(rumor);
    rumor = await bindToChannel(channelId, initial.epoch)(rumor);
    rumor = await includeMediaEncryption(encryption)(rumor);
    operation.check();
    return await this.publishUploaded(channelId, rumor, initial, operation, true);
  }

  /** React to a message with an emoji or a custom emoji reference; resolves to the reaction's rumor ID. A target
   *  whose `channel` tag names another channel rejects before anything is built or signed. */
  async react(
    channelId: string,
    target: Rumor,
    reaction: string | Emoji,
    options?: ConcordWriteOptions,
  ): Promise<string> {
    assertTargetChannel(channelId, target);
    return this.publishBound(channelId, 7, () => ReactionFactory.create(target, reaction), options);
  }

  /** Publish a replacement body for one of our own messages. `target` is the message rumor or its id. The edit's
   *  `k` tag names the target's kind (9, 1111, or 11 for a legacy root) when known: the rumor's own kind, or for a
   *  bare id the kind of the retained message in the channel store (no `k` when it is not retained). Receivers never
   *  require `k`. A full rumor target whose `channel` tag names another channel rejects; bare ids and `{ id, kind }`
   *  targets carry no binding, and nothing looks them up outside this channel's store. Readers apply the edit; the
   *  original rumor remains on relays. Optional emoji definitions describe custom emoji used in the replacement body.
   *  Resolves to the edit's rumor ID. */
  async editMessage(
    channelId: string,
    target: string | Pick<Rumor, "id" | "kind">,
    text: string,
    emojis?: Emoji[],
    options?: ConcordWriteOptions,
  ): Promise<string> {
    assertTargetChannel(channelId, target);
    return this.publishBound(channelId, 3302, async () => {
      const id = typeof target === "string" ? target : target.id;
      const [original] = await this.host.channels.forChannel(channelId).retainedTargets([id]);
      if (original && original.tags.find((tag) => tag[0] === "channel")?.[1] !== channelId) {
        throw new Error("Message belongs to another channel");
      }
      const kind = typeof target === "string" ? original?.kind : target.kind;
      const template = await includeEmojis(emojis)(await EditFactory.create(id, text, kind));
      // The edit expires with the message it replaces (Armada does the same).
      const expiration = original?.tags.find((tag) => tag[0] === "expiration")?.[1];
      return expiration ? { ...template, tags: [...template.tags, ["expiration", expiration]] } : template;
    }, options);
  }

  /** Request deletion of a message. A request, not an erasure — relays and peers that
   *  already hold the rumor decide whether to honour it. Resolves to the deletion request's rumor ID. A target whose
   *  `channel` tag names another channel rejects before any moderation check or publication. */
  async deleteMessage(channelId: string, target: Rumor, options?: ConcordWriteOptions): Promise<string> {
    assertTargetChannel(channelId, target);
    const operation = new WriteOperation(options?.signal);
    operation.check();
    const initial = this.coordinate(channelId);
    const { pubkey } = this.host.editions;
    const moderate = target.pubkey !== pubkey;
    const vac = moderate ? await operation.wait(this.host.editions.vacFor(pubkey)) : undefined;
    const assertCurrent = () => {
      if (
        moderate && !moderationAuthority(this.host.authority.current.state, channelId)(
          pubkey,
          target.pubkey,
          vac ?? ["", "", ""],
        )
      ) throw new Error("need MANAGE_MESSAGES and a higher rank than the author to delete their message");
    };
    assertCurrent();
    // A Concord Rumor has no sig and carries no native DeleteFactory `k` tag.
    const template = await DeleteFactory.fromEvents([target.id]);
    const tags = ensureKTag(template.tags, target.kind);
    const draft = await bindToChannel(channelId, initial.epoch)({
      ...template,
      tags: vac ? [...tags, ["vac", ...vac]] : tags,
    });
    operation.check();
    return await this.publish(channelId, draft, initial, { assertCurrent, operation });
  }
}
