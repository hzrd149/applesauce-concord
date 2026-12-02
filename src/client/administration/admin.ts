// Admin actions use the community's folded state. Control editions are written through the ControlEditionWriter;
// actions requiring keys or cross-plane I/O use narrow service ports.

import { bytesToHex, hexToBytes } from "@noble/hashes/utils.js";
import { generateSecretKey } from "../../helpers/crypto-provider.ts";

import { DissolutionFactory } from "../../factories/control.ts";
import { KickFactory } from "../../factories/guestbook.ts";
import { assertByteCap, DESCRIPTION_MAX_BYTES, NAME_MAX_BYTES } from "../../helpers/caps.ts";
import {
  aclLocator,
  everyoneLocator,
  grantLocator,
  inviteLinksLocator,
  signalLocator,
  syncLocator,
} from "../../helpers/crypto.ts";
import { MAX_PAUSE_SECONDS, PAUSE_SIGNAL_ID } from "../../helpers/control.ts";
import {
  hasPerm,
  isStaffPermissionMask,
  parsePermissions,
  refoundAuthority,
  type Standing,
  vacVerifier,
} from "../../helpers/permissions.ts";
import { isRankKey } from "../../helpers/roles-v2.ts";
import type { ChannelOverwriteTarget } from "../../helpers/channel-permissions.ts";
import { CHANNEL_OVERWRITE_MASK } from "../../helpers/channel-permissions.ts";
import {
  deleteSealedChannelMetadataV2,
  isCategoryId,
  isChannelTopic,
  parseChannelMetadataV2,
  sealChannelMetadataV2,
} from "../../helpers/channel-metadata-v2.ts";
import type { CategoryDocument } from "../../helpers/categories.ts";
import {
  arrangeChannels,
  compareSidebarOrder,
  planCategoryMove,
  planChannelMove,
  rankKeyBetween,
  type SidebarEntry,
  type SidebarPlacement,
  type SidebarPositionEdit,
} from "../../helpers/channel-order.ts";
import {
  type BlobPointer,
  type ChannelMetadata,
  type ChannelViewMode,
  type CommunityMetadata,
  type Grant,
  PERM,
  type Role,
  type RoleScope,
  VSK,
} from "../../types.ts";
// Type-only: erased at runtime, so this doesn't create an import cycle with the
// community module that constructs us.
import type { BanMembersOptions, BanMembersResult } from "./banlist.ts";
import { INVITE_REGISTRY_UNREGISTER_STAGE } from "../invites/revocation.ts";
import type { RefoundingResult } from "./refounding.ts";
import type { ConcordInviteLink, CreateInviteOptions } from "../invites/invite-manager.ts";
import type { ConcordUploader } from "../media/uploader.ts";
import { ControlEditionWriter, type ControlEditionWriterOptions } from "./edition-writer.ts";
import type { EditionGuard, EditionHead } from "./edition-writer.ts";
export type { EditionGuard, EditionHead };

/** Options for {@link ConcordCommunityAdmin.createChannel}. */
export interface CreateChannelOptions {
  /** Create a private (key-gated, invite-only) channel. Defaults to `false` — a public channel. */
  private?: boolean;
  /** How the channel is presented (CORD-03 §2). `"forum"` writes `"view": "forum"`; `"chat"` or omitted writes no
   *  view, since chat is the default when absent. Any other value throws a `TypeError` before a key is minted. */
  view?: ChannelViewMode;
  /** Category where this channel is filed; a new public channel also inherits its policy. */
  category?: string;
  /** Rank key placing the channel within its group. By default a channel created into a fully keyed group is keyed
   *  after its last channel; in a group holding unkeyed channels it stays unkeyed (place it with `moveChannel`). */
  position?: string;
}

/** Presentation changes for {@link ConcordCommunityAdmin.editChannel}; `null` clears a field. */
export interface EditChannelChanges {
  /** New display name. */
  name?: string;
  /** File under this Category id, or `null` to unfile. Filing does not change Channel Sync. */
  category?: string | null;
  /** New rank key, or `null` to clear it. */
  position?: string | null;
  /** New topic (at most 1024 bytes), or `null` to clear it. */
  topic?: string | null;
  /** Presentation view written as-is. */
  view?: string;
}

/** Options for {@link ConcordCommunityAdmin.createCategory}. */
export interface CreateCategoryOptions {
  /** Rank key among Categories. By default the Category is keyed after the last one when all are keyed. */
  position?: string;
}

/** Where {@link ConcordCommunityAdmin.moveChannel} places a channel: its group and its neighbours there. */
export interface MoveChannelOptions extends SidebarPlacement {
  /** Re-file under this Category id, or `null` for uncategorized; omit to stay in the current group. */
  category?: string | null;
}

/** Thrown when a move stops part-way. A retry plans again from current state and resumes rather than re-keys. */
export class SidebarMoveError extends Error {
  /** Ids whose editions were already published, in order. */
  readonly published: readonly string[];

  /**
   * @param published Ids already moved before the failure.
   * @param cause The publication failure.
   */
  constructor(published: readonly string[], cause: unknown) {
    super(`move stopped after ${published.length} edition(s): ${cause instanceof Error ? cause.message : cause}`, {
      cause,
    });
    this.name = "SidebarMoveError";
    this.published = published;
  }
}

/** A key after the last entry when every entry holds one; otherwise none, so no neighbour has to be rekeyed. */
function appendKey(entries: readonly SidebarEntry[]): string | undefined {
  if (entries.some((entry) => entry.position === undefined)) return;
  const last = [...entries].sort(compareSidebarOrder).at(-1);
  return rankKeyBetween(last?.position, undefined);
}

async function publishMoves(
  edits: readonly SidebarPositionEdit[],
  publish: (edit: SidebarPositionEdit) => Promise<void>,
): Promise<void> {
  const published: string[] = [];
  for (const edit of edits) {
    try {
      await publish(edit);
    } catch (error) {
      throw new SidebarMoveError(published, error);
    }
    published.push(edit.id);
  }
}

/** Control administration accepts authority and publication ports, never the aggregate feature API. */
export interface ControlAdministrationOptions extends ControlEditionWriterOptions, ControlOperationPorts {}

/** The feature-independent ports Control administration needs beyond the edition writer. */
export interface ControlOperationPorts {
  /** Publish a Guestbook action on the accepted route. */
  publishGuestbook: (rumor: Awaited<ReturnType<typeof KickFactory.create>>) => Promise<void>;
  /** Publish the owner-signed terminal marker. */
  publishDissolution: (rumor: Awaited<ReturnType<typeof DissolutionFactory.create>>) => Promise<void>;
  /** Media uploader (encrypt + upload). Required to set community images. */
  uploader?: ConcordUploader;
  /** Prepare recipient-bound staff root ciphertext with the Grant author's signer (CORD-04 §3).
   * Required for staff-result Grants in explicit split material; legacy Grants omit delivery. */
  prepareControlWrap?: (recipient: string) => Promise<string | undefined>;
  /** Mint + persist a private channel's key, before its edition is published — a
   *  key that never reaches `material` is lost on reload. A returned promise is
   *  awaited, so a failed save rejects `createChannel` before anything is published. */
  mintChannelKey: (channelId: string, name: string) => void | Promise<void>;
  /** Seed the new channel's initial pin state after its edition is published. */
  seedChannelPins?: (channelId: string, isPrivate: boolean) => Promise<void>;
}

/**
 * Control administration operations (metadata, channels, Roles, Grants, categories, overwrites, invite registry, kick,
 * dissolution) composed over one {@link ControlEditionWriter}. Does not delegate to feature services such as
 * Banlist, Invites or Refounding.
 */
export class ControlAdministration {
  /** The acting user's hex pubkey — the authority every write here is checked against. */
  readonly pubkey: string;
  /** The edition writer every Control write goes through. */
  readonly editions: ControlEditionWriter;
  private readonly opts: ControlOperationPorts;

  /**
   * @param editions The edition writer every Control write goes through.
   * @param options The non-edition ports (Guestbook, dissolution, uploader, key minting, pin seeding).
   */
  constructor(editions: ControlEditionWriter, options: ControlOperationPorts) {
    this.editions = editions;
    this.opts = options;
    this.pubkey = editions.pubkey;
  }

  /** Patch the community metadata, merging over the current value so unrelated fields
   *  survive (CORD-02 §6's round-trip rule). Byte caps are asserted on the merged result. */
  async editMetadata(patch: Partial<CommunityMetadata>): Promise<void> {
    const material = this.editions.material;
    const current = this.editions.state().metadata ?? { name: material.name, relays: material.relays };
    const next: CommunityMetadata = { ...current, ...patch };
    // D-03: asserted against the MERGED `next`, not `patch` — `patch` alone
    // would leave a bypass, since setCommunityImage/removeCommunityImage
    // below call this with a patch that only touches an image field, and the
    // merge can re-publish a pre-existing over-cap `name` that predates the
    // cap even though the patch itself never mentioned it.
    assertByteCap(next.name, NAME_MAX_BYTES, "community name");
    if (next.description !== undefined) assertByteCap(next.description, DESCRIPTION_MAX_BYTES, "community description");
    await this.editions.publishEdition(VSK.METADATA, material.community_id, JSON.stringify(next));
  }

  /** Encrypt an image via the uploader and publish it as the icon or banner. */
  async setCommunityImage(which: "icon" | "banner", file: Blob): Promise<void> {
    if (!this.opts.uploader) throw new Error("no uploader configured: cannot set community image");
    const att = await this.opts.uploader.upload(file, this.editions.material.community_id);
    if (!att.encryption || !att.originalSha256 || !att.url) {
      throw new Error("uploader did not return an encrypted attachment");
    }
    const pointer: BlobPointer = {
      url: att.url,
      key: att.encryption.key,
      nonce: att.encryption.nonce,
      hash: att.originalSha256,
    };
    await this.editMetadata({ [which]: pointer });
  }

  /** Clear the icon or banner. The blob itself is not deleted from its host — only the
   *  pointer is dropped from the metadata. */
  async removeCommunityImage(which: "icon" | "banner"): Promise<void> {
    await this.editMetadata({ [which]: undefined });
  }

  /** Create a channel and return its new id. A private channel also mints and persists a
   *  key before its edition is published, so the name cap is asserted first — a rejected
   *  name must not leave an orphaned key behind. */
  async createChannel(name: string, options: CreateChannelOptions = {}): Promise<string> {
    // WIRE-06/D-02: asserted first — before `mintChannelKey`'s side effect,
    // so a rejected channel name never mints a key that is then orphaned.
    assertByteCap(name, NAME_MAX_BYTES, "channel name");
    // D-23: a JS caller's invalid view is rejected here too, before the key mint below.
    if (options.view !== undefined && options.view !== "chat" && options.view !== "forum") {
      throw new TypeError('channel view must be "chat" or "forum"');
    }
    if (options.position !== undefined && !isRankKey(options.position)) throw new Error("invalid channel position");
    if (options.category !== undefined && !isCategoryId(options.category)) throw new Error("invalid Category id");
    const position = options.position ??
      appendKey(
        this.#channelGroup(options.category?.toLowerCase()).map((channel) => ({
          id: channel.channel_id,
          name: channel.name,
          position: channel.position,
        })),
      );
    const isPrivate = options.private ?? false;
    const channelId = bytesToHex(generateSecretKey());
    if (isPrivate) await this.opts.mintChannelKey(channelId, name);
    const content: Record<string, unknown> = { name, private: isPrivate };
    if (options.view === "forum") content.view = "forum";
    if (options.category) content.category = options.category.toLowerCase();
    if (position) content.position = position;
    if (isPrivate && this.editions.state().everyone) {
      const held = this.editions.material.channels.find((key) => key.id === channelId);
      if (!held) throw new Error("missing newly minted private channel key");
      await this.editions.publishEdition(
        VSK.CHANNEL,
        channelId,
        sealChannelMetadataV2({
          channel: channelId,
          epoch: held.epoch,
          key: hexToBytes(held.key),
          fields: { ...content, creator: this.pubkey },
        }),
      );
    } else await this.editions.publishEdition(VSK.CHANNEL, channelId, JSON.stringify(content));
    if (!isPrivate && options.category && this.editions.state().everyone) {
      await this.setChannelSync(channelId, options.category);
    }
    await this.opts.seedChannelPins?.(channelId, isPrivate);
    return channelId;
  }

  /**
   * Publish a terminal deletion; the channel id cannot be reused (CORD-03 §2).
   * Preserve unknown metadata fields (CORD-02 §6), excluding the coordinate
   * supplied separately to `publishEdition`. The fold already strips key material.
   */
  async deleteChannel(channelId: string): Promise<void> {
    const ch = this.editions.state().channels.find((c) => c.channel_id === channelId);
    if (!ch) return;
    const prior = this.editions.selectedHead(channelId);
    const descriptor = prior && parseChannelMetadataV2(
      { vsk: prior.vsk, eid: prior.eid, prevHash: prior.prevHash },
      prior.edition.rumor.content,
    );
    if (descriptor?.form === "sealed") {
      await this.editions.publishEdition(VSK.CHANNEL, channelId, deleteSealedChannelMetadataV2(descriptor));
      return;
    }
    const { channel_id: _channel_id, ...rest } = ch;
    await this.editions.publishEdition(VSK.CHANNEL, channelId, JSON.stringify({ ...rest, deleted: true }));
  }

  /** Patch current channel presentation without exposing private metadata. */
  async editChannel(channelId: string, changes: EditChannelChanges): Promise<void> {
    if (changes.category != null && !isCategoryId(changes.category)) throw new Error("invalid Category id");
    if (changes.position != null && !isRankKey(changes.position)) throw new Error("invalid channel position");
    if (changes.topic != null && !isChannelTopic(changes.topic)) throw new Error("invalid channel topic");
    // `null` clears a field; every other change is written as given.
    const set: Record<string, unknown> = {};
    const cleared: string[] = [];
    for (const [key, value] of Object.entries(changes)) {
      if (value === null) cleared.push(key);
      else if (value !== undefined) set[key] = key === "category" ? (value as string).toLowerCase() : value;
    }
    const apply = (fields: Record<string, unknown>): Record<string, unknown> => {
      for (const key of cleared) delete fields[key];
      return fields;
    };
    const state = this.editions.state();
    const current = state.channels.find((channel) => channel.channel_id === channelId);
    const head = this.editions.selectedHead(channelId);
    if (!current || !head) throw new Error("unknown channel");
    const name = changes.name ?? current.name;
    assertByteCap(name, NAME_MAX_BYTES, "Channel name");
    if (!name) throw new Error("Channel name cannot be empty");
    const descriptor = parseChannelMetadataV2(
      { vsk: head.vsk, eid: head.eid, prevHash: head.prevHash },
      head.edition.rumor.content,
    );
    const guard = { expectedHead: head.hash };
    if (state.everyone && current.private) {
      if (descriptor?.form === "sealed" && current.metadataReadable !== true) {
        throw new Error("cannot edit private metadata that could not be read");
      }
      const held = this.editions.material.channels.find((key) => key.id === channelId);
      if (!held) throw new Error("missing private channel key");
      const {
        channel_id: _id,
        private: _private,
        deleted: _deleted,
        sealedEpoch: _epoch,
        metadataReadable: _readable,
        ...fields
      } = current;
      await this.editions.publishGuardedEdition(
        VSK.CHANNEL,
        channelId,
        sealChannelMetadataV2({
          channel: channelId,
          epoch: held.epoch,
          key: hexToBytes(held.key),
          prevHash: head.hash,
          fields: apply({ ...fields, ...set, name }),
        }),
        false,
        guard,
      );
    } else {
      await this.editions.publishGuardedEdition(
        VSK.CHANNEL,
        channelId,
        JSON.stringify(apply({
          ...descriptor?.fields,
          ...set,
          name,
          private: current.private,
        })),
        false,
        guard,
      );
    }
  }

  /**
   * Mint a Role (CORD-04 §2). A server-scoped role (the default) grants rank
   * community-wide; a channel-scoped role (`{kind:"channel", channel_id}`) is the
   * spec's private-channel membership marker — its grant-holders are the intended
   * readership of that channel, kept in sync with key possession by the caller
   * (deliver on grant via `grantChannelAccess`, rekey on removal via
   * `rotateChannel`). A role mints no key, so this only records entitlement.
   */
  async createRole(
    name: string,
    position: number | string,
    permissions: bigint,
    scope: RoleScope = { kind: "server" },
  ): Promise<string> {
    const roleId = bytesToHex(generateSecretKey());
    const modern = !!this.editions.state().everyone;
    if (modern ? !isRankKey(position) || scope.kind !== "server" : typeof position !== "number") {
      throw new Error(modern ? "Roles v2 requires an unscoped rank key" : "legacy Roles require a numeric position");
    }
    assertByteCap(name, NAME_MAX_BYTES, "Role name");
    if (!name) throw new Error("Role name cannot be empty");
    const role: Role = typeof position === "string"
      ? {
        role_id: roleId,
        name,
        rank: position,
        permissions: permissions.toString(),
        color: 0,
        display: false,
        mentionable: false,
        deleted: false,
      }
      : {
        role_id: roleId,
        name,
        position,
        permissions: permissions.toString(),
        scope,
        color: 0,
      };
    await this.editions.publishEdition(modern ? VSK.ROLE_V2 : VSK.ROLE, roleId, JSON.stringify(role));
    return roleId;
  }

  /** Patch a role in place, keeping its id. Throws if the role is unknown, since publishing
   *  a version-1 edition for it would fork the chain rather than edit it. */
  async editRole(roleId: string, patch: Partial<Omit<Role, "role_id">>): Promise<void> {
    const current = this.editions.state().roles.find((r) => r.role_id === roleId);
    if (!current) throw new Error("role not found");
    const role = { ...current, ...patch, role_id: roleId };
    assertByteCap(role.name, NAME_MAX_BYTES, "Role name");
    if (!role.name) throw new Error("Role name cannot be empty");
    if (current.rank !== undefined && typeof role.rank === "string") {
      if (role.rank > current.rank || !hasPerm(BigInt(role.permissions), BigInt(current.permissions)) || role.deleted) {
        for (const [member, ids] of this.editions.state().grants) {
          if (ids.includes(roleId)) await this.editions.sealTenure(member);
        }
      }
      if (role.rank < current.rank) {
        // CORD-04 §3: a rank lift cannot strand a Grant signed by someone no
        // longer above the Role. Re-issue under the mover's authority first.
        const state = this.editions.state();
        for (const [member, ids] of state.grants) {
          if (!ids.includes(roleId) || member === this.editions.material.owner) continue;
          const grant = state.controlVerification?.heads.get(grantLocator(this.editions.communityIdBytes, member));
          const signer = grant?.edition.author;
          if (!signer || signer === this.editions.material.owner) continue;
          const signerRank = this.editions.standingOf(signer).rank;
          if (!signerRank || signerRank >= role.rank) await this.grantRoles(member, ids);
        }
      }
    }
    await this.editions.publishEdition(
      this.editions.state().everyone ? VSK.ROLE_V2 : VSK.ROLE,
      roleId,
      JSON.stringify(role),
    );
  }

  /**
   * Retire a Role (CORD-04). The role stays in {@link CommunityState.roles} flagged
   * `deleted` — so it remains visible and compactable — but confers no permissions
   * or rank, stripping its authority from every grant-holder. Reverse with
   * `editRole(roleId, { deleted: false, permissions })`. Existing grants are left untouched. The deleted role is also
   * written with no permissions, so clients that do not read `deleted` (Armada) still treat it as inert.
   */
  async deleteRole(roleId: string): Promise<void> {
    const current = this.editions.state().roles.find((r) => r.role_id === roleId);
    if (!current) return;
    const modern = !!this.editions.state().everyone;
    if (modern) {
      for (const [member, ids] of this.editions.state().grants) {
        if (ids.includes(roleId)) await this.editions.sealTenure(member);
      }
    }
    await this.editions.publishEdition(
      modern ? VSK.ROLE_V2 : VSK.ROLE,
      roleId,
      JSON.stringify(modern ? { role_id: roleId, deleted: true } : { ...current, permissions: "0", deleted: true }),
    );
  }

  /**
   * Pause or resume the community (the `pause` Community Signal, an Armada extension). While paused, readers hide non-staff
   * messages sent from the pause on; `until` (unix seconds, at most 30 days ahead) ends it automatically. Requires
   * MANAGE_CHANNELS.
   */
  async setPause(paused: boolean, until?: number): Promise<void> {
    if (until !== undefined) {
      const now = Math.floor(Date.now() / 1000);
      if (!Number.isSafeInteger(until) || until <= now || until > now + MAX_PAUSE_SECONDS) {
        throw new RangeError("pause `until` must be unix seconds within the next 30 days");
      }
    }
    const eid = signalLocator(this.editions.communityIdBytes, PAUSE_SIGNAL_ID);
    await this.editions.publishEdition(
      VSK.SIGNALS,
      eid,
      JSON.stringify({ paused, ...(until !== undefined ? { until } : {}) }),
    );
  }

  /** Replace `member`'s role set wholesale (CORD-04 §3). Split staff-result Grants deliver the
   * current held control root pairwise on every issuance, including recovery reissues.
   * Passing `[]` strips every role, which is how {@link kick} and {@link ban} revoke authority. */
  async grantRoles(member: string, roleIds: string[]): Promise<void> {
    const eid = grantLocator(this.editions.communityIdBytes, member);
    const grant: Grant = { member, role_ids: [...new Set(roleIds)] };
    if (grant.role_ids.length > 64) throw new Error("a member can hold at most 64 Roles");
    const content = JSON.stringify(grant);
    this.editions.assertWrite(VSK.GRANT, eid, content);
    if (
      this.editions.state().everyone &&
      this.editions.state().grants.get(member)?.some((id) => !grant.role_ids.includes(id))
    ) {
      await this.editions.sealTenure(member);
    }
    const state = this.editions.state();
    const roles = new Map(state.roles.map((role) => [role.role_id, role]));
    const permissions = grant.role_ids.reduce(
      (mask, id) => mask | parsePermissions(roles.get(id)!.permissions),
      state.everyone ? BigInt(state.everyone.permissions) : 0n,
    );
    const split = "control_pk" in state.material || "control_root" in state.material;
    if (member === this.editions.material.owner || !split || !isStaffPermissionMask(permissions)) {
      await this.editions.publishEdition(VSK.GRANT, eid, content);
      return;
    }
    if (!this.opts.prepareControlWrap) throw new Error("split staff Grant control root delivery is not configured");
    // CORD-04 §§1–3,5; CORD-02 §5: neither possession nor an old citation can
    // authorize delivery. Pin selected support and material across signer I/O.
    const fields = ["community_id", "community_root", "root_epoch", "control_pk", "control_root"] as const;
    const material = fields.map((field) => state.material[field]);
    const actor = this.editions.standingOf(this.pubkey);
    const target = this.editions.standingOf(member);
    const coordinates = new Set([
      eid,
      ...grant.role_ids,
      ...actor.roleIds,
      ...target.roleIds,
      ...(actor.isOwner ? [] : [grantLocator(this.editions.communityIdBytes, this.pubkey)]),
    ]);
    const headIdentity = (id: string) => {
      const head = this.editions.selectedHead(id);
      return head ? `${head.vsk}:${head.version}:${head.hash}:${head.edition.rumor.id}` : undefined;
    };
    const heads = new Map([...coordinates].map((id) => [id, headIdentity(id)]));
    const prepared: { content?: string } = {};
    const check = () => {
      this.editions.assertWrite(VSK.GRANT, eid, content);
      if (
        fields.some((field, index) => this.editions.material[field] !== material[index]) ||
        [...heads].some(([id, identity]) => {
          if (headIdentity(id) === identity) return false;
          const head = this.editions.selectedHead(id);
          return !(id === eid && prepared.content && head?.edition.author === this.pubkey &&
            head.edition.rumor.content === prepared.content);
        })
      ) throw new Error("staff Grant delivery state changed during preparation");
    };
    const vac = await this.editions.vacFor(this.pubkey);
    check();
    if (!vacVerifier(this.editions.state(), PERM.MANAGE_ROLES)(this.pubkey, vac)) {
      throw new Error("missing current verified Grant delivery authority");
    }
    const controlWrap = await this.opts.prepareControlWrap(member);
    check();
    if (!controlWrap) throw new Error("split staff Grant control root delivery is unavailable");
    grant.control_wrap = controlWrap;
    prepared.content = JSON.stringify(grant);
    await this.editions.publishGuardedEdition(VSK.GRANT, eid, prepared.content, false, {
      check,
      expectedHead: this.editions.selectedHead(eid)?.hash ?? null,
    });
  }

  /** Activate Roles v2 as the owner, carrying existing Roles and private-channel grants forward (CORD-04 §2). */
  async activateRolesV2(): Promise<void> {
    const state = this.editions.state();
    if (state.everyone) return;
    if (this.pubkey !== this.editions.material.owner) throw new Error("only the owner can activate Roles v2");
    if (
      !state.controlVerification || state.controlVerification.incomplete || state.controlVerification.suspended.size
    ) {
      throw new Error("activation requires a settled Control fold");
    }
    const legacy = state.channels.map((channel) => channel.channel_id).sort();
    if (legacy.length > 256) throw new Error("too many existing channels to activate Roles v2");
    const rankAlphabet = "VWXYZabcdefghijklmnopqrstuvwxyz";
    const defaults = PERM.VIEW_CHANNEL | PERM.SEND_MESSAGES | PERM.SEND_IN_THREADS | PERM.ATTACH_FILES |
      PERM.ADD_REACTIONS | PERM.READ_MESSAGE_HISTORY | PERM.CONNECT | PERM.SPEAK | PERM.VIDEO | PERM.CHANGE_NICKNAME;
    const activationId = everyoneLocator(this.editions.communityIdBytes);
    const activationContent = JSON.stringify({ permissions: defaults.toString(), legacy });
    // CORD-04 §2: @everyone commits the carried roster and the standing channel list.
    // Recheck that source across signer/publication awaits, not only when migration starts.
    const source = (current: ReturnType<ControlEditionWriter["state"]>) =>
      JSON.stringify({
        roles: current.roles,
        channels: current.channels,
      });
    const originalSource = source(state);
    const fields = ["community_id", "owner", "root_epoch", "community_root", "control_pk", "control_root"] as const;
    const material = fields.map((field) => this.editions.material[field]);
    const check = (activating = false) => {
      const current = this.editions.state();
      if (fields.some((field, index) => this.editions.material[field] !== material[index])) {
        throw new Error("Roles v2 migration material changed; retry activation");
      }
      const verification = current.controlVerification;
      if (!verification || verification.incomplete || verification.suspended.size) {
        throw new Error("activation requires a settled Control fold");
      }
      if (current.everyone) {
        const head = this.editions.selectedHead(activationId);
        // The final publication's local echo switches projections before its guard runs again.
        if (activating && head?.edition.author === this.pubkey && head.edition.rumor.content === activationContent) {
          return;
        }
        throw new Error("Roles v2 activated during migration; reload the community");
      }
      if (source(current) !== originalSource) throw new Error("Roles v2 migration source changed; retry activation");
    };
    let index = -1;
    let previousPosition: number | undefined;
    for (const role of state.roles) {
      if (role.position === undefined) continue;
      if (role.position !== previousPosition) index++;
      previousPosition = role.position;
      const rank = "z".repeat(Math.floor(index / (rankAlphabet.length - 1))) +
        rankAlphabet[index % (rankAlphabet.length - 1)];
      const bits = BigInt(role.permissions);
      const carried = role.deleted ? { role_id: role.role_id, deleted: true } : {
        role_id: role.role_id,
        name: role.name,
        rank,
        color: role.color,
        deleted: false,
        display: isStaffPermissionMask(bits) || (bits & ((1n << 13n) - 1n)) !== 0n,
        mentionable: false,
        permissions: (hasPerm(bits, PERM.MANAGE_ROLES) ? bits | defaults : bits).toString(),
      };
      await this.editions.publishEdition(VSK.ROLE_V2, role.role_id, JSON.stringify(carried), "roles-v2-migration", {
        check: () => check(),
        expectedHead: this.editions.selectedHead(role.role_id)?.hash ?? null,
      });
      if (!role.deleted && role.scope.kind === "channel" && role.scope.channel_id) {
        const scope = role.scope.channel_id;
        const eid = aclLocator(this.editions.communityIdBytes, scope, "role", role.role_id);
        await this.editions.publishEdition(
          VSK.ACL,
          eid,
          JSON.stringify({
            scope,
            target: { kind: "role", id: role.role_id },
            allow: PERM.VIEW_CHANNEL.toString(),
            deny: "0",
          }),
          "roles-v2-migration",
          { check: () => check(), expectedHead: this.editions.selectedHead(eid)?.hash ?? null },
        );
      }
    }
    await this.editions.publishEdition(
      VSK.ROLE_V2,
      activationId,
      activationContent,
      "roles-v2-activation",
      { check: () => check(true), expectedHead: this.editions.selectedHead(activationId)?.hash ?? null },
    );
  }

  /** Replace the defaults inherited by all community members after activation. */
  async setEveryonePermissions(permissions: bigint): Promise<void> {
    const everyone = this.editions.state().everyone;
    if (!everyone) throw new Error("Roles v2 is not active");
    await this.editions.publishEdition(
      VSK.ROLE_V2,
      everyoneLocator(this.editions.communityIdBytes),
      JSON.stringify({
        ...everyone,
        permissions: permissions.toString(),
      }),
    );
  }

  /** Create a category shown in the channel list, after the last Category when all are keyed. */
  async createCategory(name: string, options: CreateCategoryOptions = {}): Promise<string> {
    if (!this.editions.state().everyone) throw new Error("Roles v2 is not active");
    const id = bytesToHex(generateSecretKey());
    const position = options.position ?? appendKey(this.editions.state().categories ?? []);
    await this.editCategory(id, position === undefined ? { name } : { name, position });
    return id;
  }

  /**
   * Move a channel within its group or into another one (CORD-03 §2): first one edition per neighbour that needs a
   * key, then one on the moved channel carrying its new position and Category. Channel Sync is not changed.
   *
   * @throws SidebarMoveError when publication stops part-way; retrying resumes from current state.
   */
  async moveChannel(channelId: string, options: MoveChannelOptions = {}): Promise<void> {
    const state = this.editions.state();
    const current = state.channels.find((channel) => channel.channel_id === channelId);
    if (!current) throw new Error("unknown channel");
    const { category, ...placement } = options;
    if (typeof category === "string") {
      if (!state.everyone) throw new Error("Roles v2 is not active");
      if (!state.categories?.some((entry) => entry.id === category.toLowerCase())) throw new Error("unknown Category");
    }
    const from = this.#filedUnder(current);
    const target = category === undefined ? from : category?.toLowerCase();
    const edits = planChannelMove(this.#channelGroup(target), channelId, placement);
    const refile = category !== undefined && (current.category ?? null) !== (category?.toLowerCase() ?? null);
    if (refile && !edits.some((edit) => edit.id === channelId)) {
      edits.push({ id: channelId, position: current.position as string });
    }
    await publishMoves(edits, ({ id, position }) =>
      this.editChannel(
        id,
        id === channelId && refile ? { position: position ?? null, category: category ?? null } : { position },
      ));
  }

  /**
   * Move a Category among the others (CORD-03 §4), keying neighbours first as {@link moveChannel} does.
   *
   * @throws SidebarMoveError when publication stops part-way; retrying resumes from current state.
   */
  async moveCategory(categoryId: string, placement: SidebarPlacement = {}): Promise<void> {
    const categories = this.editions.state().categories ?? [];
    if (!this.editions.state().everyone) throw new Error("Roles v2 is not active");
    if (!categories.some((category) => category.id === categoryId)) throw new Error("unknown Category");
    await publishMoves(
      planCategoryMove(categories, categoryId, placement),
      ({ id, position }) => this.editCategory(id, { position }),
    );
  }

  /** The Category a channel renders under, or undefined when it renders uncategorized. */
  #filedUnder(channel: ChannelMetadata): string | undefined {
    const categories: readonly CategoryDocument[] = this.editions.state().categories ?? [];
    return arrangeChannels([channel], categories).find((group) => group.channels.length > 0)?.category?.id;
  }

  /** The readable channels filed under a Category, or the uncategorized ones; unreadable sealed channels are skipped
   *  since their place cannot be read or rewritten. */
  #channelGroup(category: string | undefined): ChannelMetadata[] {
    const state = this.editions.state();
    const readable = state.channels.filter((channel) => channel.metadataReadable !== false);
    return arrangeChannels(readable, state.categories ?? [], { includeEmpty: true })
      .find((group) => group.category?.id === category)?.channels ?? [];
  }

  /** Amend category presentation while retaining unknown fields. */
  async editCategory(id: string, changes: { name?: string; position?: string }): Promise<void> {
    if (!this.editions.state().everyone) throw new Error("Roles v2 is not active");
    const prior = this.editions.state().categories?.find((category) => category.id === id);
    const name = changes.name ?? prior?.name ?? "";
    assertByteCap(name, NAME_MAX_BYTES, "Category name");
    if (!name || (changes.position !== undefined && !isRankKey(changes.position))) {
      throw new Error("invalid Category name or position");
    }
    await this.editions.publishEdition(VSK.CATEGORY, id, JSON.stringify({ ...prior?.fields, ...changes, name }));
  }

  /** Delete a category without changing its channel permission overwrites. */
  deleteCategory(id: string): Promise<void> {
    return this.editions.publishEdition(VSK.CATEGORY, id, '{"deleted":true}');
  }

  /** Update a channel or category's overwrite; zero masks clear the rule. */
  async setChannelOverwrite(scope: string, target: ChannelOverwriteTarget, allow: bigint, deny: bigint): Promise<void> {
    const state = this.editions.state();
    if (!state.everyone || !/^[a-f0-9]{64}$/.test(scope)) throw new Error("unknown Roles v2 scope");
    if (((allow | deny) & ~CHANNEL_OVERWRITE_MASK) !== 0n) throw new Error("invalid channel overwrite permission");
    const id = target.kind === "everyone" ? everyoneLocator(this.editions.communityIdBytes) : target.id;
    if (
      !/^[a-f0-9]{64}$/.test(id) ||
      (target.kind === "member" && (id === this.editions.material.owner || state.banlist.has(id)))
    ) {
      throw new Error("invalid channel overwrite target");
    }
    const existing = state.channelOverwrites?.get(scope)?.find((rule) =>
      rule.target.kind === target.kind &&
      (rule.target.kind === "everyone" || (target.kind !== "everyone" && rule.target.id === target.id))
    );
    const targetStanding = target.kind === "member"
      ? this.editions.standingOf(id).rank
      : target.kind === "role"
      ? state.roles.find((role) => role.role_id === id && !role.deleted)?.rank
      : undefined;
    if (target.kind === "role" && targetStanding === undefined) throw new Error("unknown overwrite Role");
    if (
      this.pubkey !== this.editions.material.owner && !hasPerm(
        this.editions.permissionsAbove(targetStanding ?? 0xffffffff),
        PERM.MANAGE_ROLES | allow | deny | (existing?.allow ?? 0n) | (existing?.deny ?? 0n),
      )
    ) throw new Error("missing downward channel overwrite authority");
    for (const channel of state.channels) {
      if (
        channel.private && (state.channelSync?.get(channel.channel_id) ?? channel.channel_id) === scope &&
        !this.editions.material.channels.some(({ id }) => id === channel.channel_id)
      ) {
        throw new Error("cannot change permissions for a private channel without its key");
      }
    }
    await this.editions.publishEdition(
      VSK.ACL,
      aclLocator(this.editions.communityIdBytes, scope, target.kind, id),
      JSON.stringify({
        scope,
        target,
        allow: allow.toString(),
        deny: deny.toString(),
      }),
    );
  }

  /** Use another scope's overwrites, or return the channel to its own overwrites. */
  async setChannelSync(channel: string, category?: string): Promise<void> {
    const state = this.editions.state();
    const current = state.channels.find((entry) => entry.channel_id === channel);
    if (!state.everyone || !current || (category !== undefined && !/^[a-f0-9]{64}$/.test(category))) {
      throw new Error("unknown Roles v2 channel or category");
    }
    if (current.private && !this.editions.material.channels.some(({ id }) => id === channel)) {
      throw new Error("cannot change permissions for a private channel without its key");
    }
    for (const scope of new Set([channel, category, state.channelSync?.get(channel)])) {
      if (!scope) continue;
      if (state.suspendedChannelPolicy?.has(scope)) throw new Error("channel policy is unsettled");
      for (const rule of state.channelOverwrites?.get(scope) ?? []) {
        if (this.pubkey === this.editions.material.owner || (rule.allow | rule.deny) === 0n) continue;
        const target = rule.target;
        const rank = target.kind === "member"
          ? this.editions.standingOf(target.id).rank
          : target.kind === "role"
          ? state.roles.find((role) => role.role_id === target.id)?.rank
          : undefined;
        if (!hasPerm(this.editions.permissionsAbove(rank ?? 0xffffffff), PERM.MANAGE_ROLES | rule.allow | rule.deny)) {
          throw new Error("missing downward authority for a synchronized scope");
        }
      }
    }
    await this.editions.publishEdition(
      VSK.CHANNEL_SYNC,
      syncLocator(this.editions.communityIdBytes, channel),
      JSON.stringify({
        channel,
        sync: category,
      }),
    );
  }

  /** Register a link_signer coordinate into OUR registry (CORD-05 §5), so the link
   *  counts toward the community being Public. The bundle itself isn't a plane
   *  event, so publishing it stays with the community. */
  async registerInviteLink(linkPubkey: string): Promise<void> {
    const eid = inviteLinksLocator(this.editions.communityIdBytes, this.pubkey);
    const existing = await this.editions.latestEdition(eid);
    const links = existing ? parseInviteRegistry(existing.content) : [];
    if (!links.includes(linkPubkey)) links.push(linkPubkey);
    await this.editions.publishEdition(VSK.INVITE_REGISTRY, eid, JSON.stringify(links));
  }

  /** Remove a link_signer coordinate from OUR registry (CORD-05 §5), usually
   *  after reposting the bundle coordinate as a revocation tombstone. */
  async unregisterInviteLink(linkPubkey: string): Promise<void> {
    const eid = inviteLinksLocator(this.editions.communityIdBytes, this.pubkey);
    const existing = await this.editions.latestEdition(eid);
    const links = existing ? parseInviteRegistry(existing.content) : [];
    const next = links.filter((link) => link !== linkPubkey);
    if (next.length === links.length) return;
    await this.editions.publishEdition(
      VSK.INVITE_REGISTRY,
      eid,
      JSON.stringify(next),
      INVITE_REGISTRY_UNREGISTER_STAGE,
    );
  }

  /** Strip a member's roles and publish the Kick. */
  async kick(member: string): Promise<void> {
    // CORD-04 §4: permission alone is not enough; the actor must outrank the target.
    if (!refoundAuthority(this.editions.state(), PERM.KICK, member)(this.pubkey)) {
      throw new Error(`cannot kick ${member} — you do not outrank them or lack KICK`);
    }
    await this.grantRoles(member, []);
    await this.opts.publishGuestbook(await KickFactory.create(member, await this.editions.vacFor(this.pubkey)));
  }

  /** Shut the community down. Owner only, and irreversible. */
  async dissolve(): Promise<void> {
    if (this.pubkey !== this.editions.material.owner) throw new Error("only the owner can dissolve");
    await this.opts.publishDissolution(await DissolutionFactory.create(this.editions.material.community_id));
  }
}

type FeatureAdministration = Pick<
  ConcordCommunityAdmin,
  | "setChannelPrivacy"
  | "rotateChannel"
  | "banMembers"
  | "ban"
  | "unban"
  | "createInvite"
  | "revokeInvite"
  | "grantChannelAccess"
  | "refound"
  | "discardPendingRefounding"
>;

/** Options wired by {@link ConcordCommunity}. */
export interface ConcordCommunityAdminOptions extends ControlAdministrationOptions {
  actions: FeatureAdministration;
  /**
   * @internal The already wired services to delegate to, so the community's services and its facade share one edition
   * writer. Both must act as {@link ControlEditionWriterOptions.pubkey}, and `control` must write through `editions`;
   * only those two are checked, so parts built from otherwise different options (state, material, publication ports)
   * are not detected. When omitted, the facade builds its own over these options.
   */
  parts?: ConcordCommunityAdminParts;
}

/** The services a composed facade delegates to. */
export interface ConcordCommunityAdminParts {
  /** The edition writer the community's Control-writing services share. */
  editions: ControlEditionWriter;
  /** The Control operations composed over that writer. */
  control: ControlAdministration;
}

// A facade: Control editions go through its ControlEditionWriter, Control operations through ControlAdministration,
// and feature actions (Banlist, invites, channel privacy and rotation, Refounding) through the community's services.
/** The aggregate community-management API, reached as `community.admin`. */
export class ConcordCommunityAdmin {
  /** The acting user's hex pubkey — the authority every write here is checked against. */
  readonly pubkey: string;
  /** Invite-link management, also reachable as `community.admin.invites`. */
  readonly invites: ConcordCommunityAdminInvites;
  readonly #editions: ControlEditionWriter;
  readonly #control: ControlAdministration;
  readonly #actions: FeatureAdministration;

  constructor({ actions, parts, ...control }: ConcordCommunityAdminOptions) {
    // Only the acting pubkey and the shared edition writer are validated; parts built from otherwise mismatched
    // options (state, material, publication ports) are not detected.
    if (parts) {
      if (parts.editions.pubkey !== control.pubkey || parts.control.editions !== parts.editions) {
        throw new Error("admin parts do not match the admin options");
      }
    }
    this.#editions = parts?.editions ?? new ControlEditionWriter(control);
    this.#control = parts?.control ?? new ControlAdministration(this.#editions, control);
    this.#actions = actions;
    this.pubkey = this.#editions.pubkey;
    this.invites = new ConcordCommunityAdminInvites(this);
  }

  /** Patch the community metadata, merging over the current value so unrelated fields
   *  survive (CORD-02 §6's round-trip rule). Byte caps are asserted on the merged result. */
  editMetadata(patch: Partial<CommunityMetadata>): Promise<void> {
    return this.#control.editMetadata(patch);
  }

  /** Encrypt an image via the uploader and publish it as the icon or banner. */
  setCommunityImage(which: "icon" | "banner", file: Blob): Promise<void> {
    return this.#control.setCommunityImage(which, file);
  }

  /** Clear the icon or banner. The blob itself is not deleted from its host — only the
   *  pointer is dropped from the metadata. */
  removeCommunityImage(which: "icon" | "banner"): Promise<void> {
    return this.#control.removeCommunityImage(which);
  }

  /** Create a channel and return its new id. A private channel also mints and persists a
   *  key before its edition is published, so the name cap is asserted first — a rejected
   *  name must not leave an orphaned key behind. */
  createChannel(name: string, options: CreateChannelOptions = {}): Promise<string> {
    return this.#control.createChannel(name, options);
  }

  /**
   * Publish a terminal deletion; the channel id cannot be reused (CORD-03 §2).
   * Preserve unknown metadata fields (CORD-02 §6), excluding the coordinate
   * supplied separately to `publishEdition`. The fold already strips key material.
   */
  deleteChannel(channelId: string): Promise<void> {
    return this.#control.deleteChannel(channelId);
  }

  /** Patch current channel presentation without exposing private metadata; `null` clears `category`, `position`
   *  or `topic`, and unknown fields round-trip. */
  editChannel(channelId: string, changes: EditChannelChanges): Promise<void> {
    return this.#control.editChannel(channelId, changes);
  }

  /**
   * Move a channel within its group, or re-file it with `category`, publishing the minimal CORD-03 §2 editions.
   * Channel Sync is not changed.
   *
   * @throws SidebarMoveError when publication stops part-way; retrying resumes from current state.
   */
  moveChannel(channelId: string, options: MoveChannelOptions = {}): Promise<void> {
    return this.#control.moveChannel(channelId, options);
  }

  /**
   * Move a Category among the others, publishing the minimal CORD-03 §2 editions.
   *
   * @throws SidebarMoveError when publication stops part-way; retrying resumes from current state.
   */
  moveCategory(categoryId: string, placement: SidebarPlacement = {}): Promise<void> {
    return this.#control.moveCategory(categoryId, placement);
  }

  /**
   * Mint a Role (CORD-04 §2). A server-scoped role (the default) grants rank
   * community-wide; a channel-scoped role (`{kind:"channel", channel_id}`) is the
   * spec's private-channel membership marker — its grant-holders are the intended
   * readership of that channel, kept in sync with key possession by the caller
   * (deliver on grant via `grantChannelAccess`, rekey on removal via
   * `rotateChannel`). A role mints no key, so this only records entitlement.
   */
  createRole(
    name: string,
    position: number | string,
    permissions: bigint,
    scope: RoleScope = { kind: "server" },
  ): Promise<string> {
    return this.#control.createRole(name, position, permissions, scope);
  }

  /** Patch a role in place, keeping its id. Throws if the role is unknown, since publishing
   *  a version-1 edition for it would fork the chain rather than edit it. */
  editRole(roleId: string, patch: Partial<Omit<Role, "role_id">>): Promise<void> {
    return this.#control.editRole(roleId, patch);
  }

  /**
   * Retire a Role (CORD-04). The role stays in {@link CommunityState.roles} flagged
   * `deleted` — so it remains visible and compactable — but confers no permissions
   * or rank, stripping its authority from every grant-holder. Reverse with
   * `editRole(roleId, { deleted: false, permissions })`. Existing grants are left untouched. The deleted role is also
   * written with no permissions, so clients that do not read `deleted` (Armada) still treat it as inert.
   */
  deleteRole(roleId: string): Promise<void> {
    return this.#control.deleteRole(roleId);
  }

  /**
   * Pause or resume the community (the `pause` Community Signal, an Armada extension). While paused, readers hide non-staff
   * messages sent from the pause on; `until` (unix seconds, at most 30 days ahead) ends it automatically. Requires
   * MANAGE_CHANNELS.
   */
  setPause(paused: boolean, until?: number): Promise<void> {
    return this.#control.setPause(paused, until);
  }

  /** Replace `member`'s role set wholesale (CORD-04 §3). Split staff-result Grants deliver the
   * current held control root pairwise on every issuance, including recovery reissues.
   * Passing `[]` strips every role, which is how {@link kick} and {@link ban} revoke authority. */
  grantRoles(member: string, roleIds: string[]): Promise<void> {
    return this.#control.grantRoles(member, roleIds);
  }

  /** Activate Roles v2 as the owner, carrying existing Roles and private-channel grants forward (CORD-04 §2). */
  activateRolesV2(): Promise<void> {
    return this.#control.activateRolesV2();
  }

  /** Replace the defaults inherited by all community members after activation. */
  setEveryonePermissions(permissions: bigint): Promise<void> {
    return this.#control.setEveryonePermissions(permissions);
  }

  /** Create a category shown in the channel list, after the last Category when all are keyed. */
  createCategory(name: string, options: CreateCategoryOptions = {}): Promise<string> {
    return this.#control.createCategory(name, options);
  }

  /** Amend category presentation while retaining unknown fields. */
  editCategory(id: string, changes: { name?: string; position?: string }): Promise<void> {
    return this.#control.editCategory(id, changes);
  }

  /** Delete a category without changing its channel permission overwrites. */
  deleteCategory(id: string): Promise<void> {
    return this.#control.deleteCategory(id);
  }

  /** Update a channel or category's overwrite; zero masks clear the rule. */
  setChannelOverwrite(scope: string, target: ChannelOverwriteTarget, allow: bigint, deny: bigint): Promise<void> {
    return this.#control.setChannelOverwrite(scope, target, allow, deny);
  }

  /** Use another scope's overwrites, or return the channel to its own overwrites. */
  setChannelSync(channel: string, category?: string): Promise<void> {
    return this.#control.setChannelSync(channel, category);
  }

  /** Register a link_signer coordinate into OUR registry (CORD-05 §5), so the link
   *  counts toward the community being Public. The bundle itself isn't a plane
   *  event, so publishing it stays with the community. */
  registerInviteLink(linkPubkey: string): Promise<void> {
    return this.#control.registerInviteLink(linkPubkey);
  }

  /** Remove a link_signer coordinate from OUR registry (CORD-05 §5), usually
   *  after reposting the bundle coordinate as a revocation tombstone. */
  unregisterInviteLink(linkPubkey: string): Promise<void> {
    return this.#control.unregisterInviteLink(linkPubkey);
  }

  /** Strip a member's roles and publish the Kick. */
  kick(member: string): Promise<void> {
    return this.#control.kick(member);
  }

  /** Shut the community down. Owner only, and irreversible. */
  dissolve(): Promise<void> {
    return this.#control.dissolve();
  }

  /** The selected verified head for `eid`; suspended entities cannot be edited. */
  latestEdition(eid: string): Promise<EditionHead | undefined> {
    return this.#editions.latestEdition(eid);
  }

  /** The `vac` citation of `actor`'s own Grant edition (CORD-04) — omitted for the
   *  owner, whose authority is intrinsic. Other actors require exact verified
   *  Grant history and current unbanned, unsuspended authority (CORD-04 §§1, 5). */
  vacFor(actor: string): Promise<[string, string, string] | undefined> {
    return this.#editions.vacFor(actor);
  }

  /** Publish the next version of an entity, chained to its current head. Versions
   *  must stay contiguous and cite the head's hash — an edition that doesn't link
   *  is rejected or suspended by the receiving fold (CORD-04 §1). `required` waits for a relay
   *  acknowledgment: `true` labels a failure with the invite registry stage, a string labels it
   *  with that stage. A `guard` abandons the publish if its check throws or the head moved from the one the
   *  content was planned from (see {@link EditionGuard}). */
  publishEdition(
    vsk: number,
    eid: string,
    content: string,
    required: boolean | string = false,
    guard: EditionGuard = {},
  ): Promise<void> {
    return this.#editions.publishEdition(vsk, eid, content, required, guard);
  }

  /** Preserve a reduced member's already signed decisions before changing their standing (CORD-04 §9). */
  sealTenure(member: string, removal = false): Promise<void> {
    return this.#editions.sealTenure(member, removal);
  }

  /** Resolve a member's effective rank and permissions from the owner-rooted role and grant chain. */
  standingOf(member: string): Standing {
    return this.#editions.standingOf(member);
  }

  /** Whether the logged-in user holds `perm` (and outranks `targetPosition`). */
  canDo(perm: bigint, targetPosition: number | string = 0xffffffff): boolean {
    return this.#editions.canDo(perm, targetPosition);
  }

  /** Whether `member` holds `perm`, optionally against the supplied rank or position. */
  hasPerm(member: string, perm: bigint, targetPosition: number | string = 0xffffffff): boolean {
    return this.#editions.hasPerm(member, perm, targetPosition);
  }

  /** Convert a Roles v2 channel between public and private without changing its identity. */
  setChannelPrivacy(channelId: string, makePrivate: boolean): Promise<void> {
    return this.#actions.setChannelPrivacy(channelId, makePrivate);
  }

  /**
   * Ban several members in one Banlist edition (CORD-04 §§4, 6): validated first, then one edition, the role strips
   * and, with `refound: true`, one shared Refounding. Needs `BAN`, `MANAGE_ROLES` and strict rank over every target;
   * waits for a relay acknowledgment; serialized and rate-limited per community. A ban alone does not remove read
   * access, a Refounding does.
   */
  banMembers(members: string[], options?: BanMembersOptions): Promise<BanMembersResult> {
    return this.#actions.banMembers(members, options);
  }

  /** Ban one member: {@link banMembers} without a Refounding. Rejects with an outrank or `BAN` error otherwise. */
  ban(member: string): Promise<void> {
    return this.#actions.ban(member);
  }

  /**
   * Lift a ban. Needs `BAN` and strict rank over the member (the owner can unban anyone), else rejects with
   * `BanlistWriteBlockedError`. Waits for a relay acknowledgment; roles stripped by a ban are not restored.
   */
  unban(member: string): Promise<void> {
    return this.#actions.unban(member);
  }

  /** Mint a public invite link and register it (CORD-05 §5). */
  createInvite(options: CreateInviteOptions): Promise<ConcordInviteLink> {
    return this.#actions.createInvite(options);
  }

  /** Retire a public invite link (bundle tombstone + registry removal). */
  revokeInvite(invite: ConcordInviteLink): Promise<ConcordInviteLink> {
    return this.#actions.revokeInvite(invite);
  }

  /** Hand a member the current key for one or more private channels we hold (CORD-05 §6). */
  grantChannelAccess(channels: string | string[], member: string): Promise<void> {
    return this.#actions.grantChannelAccess(channels, member);
  }

  /** Rotate a private channel's key to sever the excluded members (CORD-06). */
  rotateChannel(channelId: string, opts: { keep: string[]; exclude?: string[] }): Promise<void> {
    return this.#actions.rotateChannel(channelId, opts);
  }

  /** Rotate the community root — the enforcement step behind a ban (CORD-06). */
  refound(opts: {
    keep: string[];
    exclude?: string[];
    channelRekeys?: Array<{ channelId: string; keep: string[] }>;
  }): Promise<RefoundingResult> {
    return this.#actions.refound(opts);
  }

  /**
   * Remove the stored Refounding only when `refound()` refuses to finish it (CORD-06 §3); resolves whether one was
   * removed.
   */
  discardPendingRefounding(): Promise<boolean> {
    return this.#actions.discardPendingRefounding();
  }
}

/** Community-scoped invite-link management, exposed at `community.admin.invites`. */
export class ConcordCommunityAdminInvites {
  /** Constructed by {@link ConcordCommunityAdmin}; it is the namespace object behind
   *  `community.admin.invites`. */
  constructor(private readonly admin: ConcordCommunityAdmin) {}

  /** Mint and register a public invite link (CORD-05 §5). */
  create(options: CreateInviteOptions): Promise<ConcordInviteLink> {
    return this.admin.createInvite(options);
  }

  /** Retire a public invite link: bundle tombstone plus registry removal (CORD-05 §5). */
  revoke(invite: ConcordInviteLink): Promise<ConcordInviteLink> {
    return this.admin.revokeInvite(invite);
  }
}

/** Reads our invite registry edition (CORD-05 §5) as its list of link signer pubkeys. Throws when the content is not
 *  a JSON array of strings, so an edit never publishes over a registry it could not read. */
function parseInviteRegistry(content: string): string[] {
  let parsed: unknown;
  try {
    parsed = JSON.parse(content);
  } catch (cause) {
    throw new Error("invite registry is unreadable: content is not JSON", { cause });
  }
  if (!Array.isArray(parsed) || !parsed.every((link) => typeof link === "string")) {
    throw new Error("invite registry is unreadable: content is not an array of strings");
  }
  return parsed;
}
