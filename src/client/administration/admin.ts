// Admin actions use the community's folded state. Control editions are built
// here; actions requiring keys or cross-plane I/O delegate to the community.

import { bytesToHex, hexToBytes } from "@noble/hashes/utils.js";
import { generateSecretKey } from "applesauce-core/helpers/keys";

import { EditionFactory } from "../../factories/control.ts";
import { assertByteCap, DESCRIPTION_MAX_BYTES, NAME_MAX_BYTES } from "../../helpers/caps.ts";
import { grantLocator, inviteLinksLocator, signalLocator } from "../../helpers/crypto.ts";
import { MAX_PAUSE_SECONDS, PAUSE_SIGNAL_ID } from "../../helpers/control.ts";
import { computeEditionHash } from "../../helpers/editions.ts";
import {
  canActOn,
  isStaffPermissionMask,
  parsePermissions,
  resolveStanding,
  type Standing,
  vacVerifier,
} from "../../helpers/permissions.ts";
import { stateTargetSupportReady } from "../../helpers/authority-support.ts";
import {
  type BlobPointer,
  type ChannelViewMode,
  type CommunityMetadata,
  type CommunityState,
  type Grant,
  type JoinMaterial,
  PERM,
  type Role,
  type RoleScope,
  type RumorTemplate,
  type VerifiedControlHead,
  VSK,
} from "../../types.ts";
// Type-only: erased at runtime, so this doesn't create an import cycle with the
// community module that constructs us.
import type { ConcordCommunity } from "../community.ts";
import type { BanMembersOptions, BanMembersResult } from "./banlist.ts";
import { INVITE_REGISTRY_UNREGISTER_STAGE } from "../invites/revocation.ts";
import type { RefoundingResult } from "./refounding.ts";
import type { ConcordInviteLink, CreateInviteOptions } from "../invites/invite-manager.ts";
import type { ConcordRumorStore } from "../storage/databases/factory.ts";
import type { ConcordUploader } from "../storage/media/uploader.ts";

/** Options for {@link ConcordCommunityAdmin.createChannel}. */
export interface CreateChannelOptions {
  /** Create a private (key-gated, invite-only) channel. Defaults to `false` — a public channel. */
  private?: boolean;
  /** How the channel is presented (CORD-03 §2). `"forum"` writes `"view": "forum"`; `"chat"` or omitted writes no
   *  view, since chat is the default when absent. Any other value throws a `TypeError` before a key is minted. */
  view?: ChannelViewMode;
}

/** Optional protection for one edition publish against a head that moves across its asynchronous steps. */
export interface EditionGuard {
  /** Runs after each asynchronous step and before publication; throws to abandon the publish. */
  check?: () => void;
  /**
   * The head hash the content was planned from, or `null` when the entity had no head. Whenever the selected verified
   * head differs from it, the publish is abandoned, except for the head formed by the edition being published.
   */
  expectedHead?: string | null;
  /** Builds the error thrown when the head moved. Defaults to a plain `Error`. */
  headChanged?: () => Error;
  /**
   * A retained edition this fold rejects (for example one whose author was banned or demoted) that the write chains
   * over when the entity has no selected verified head: the new edition takes the next version and cites its hash, so
   * the entity's version keeps climbing (CORD-04 §1). Ignored while a verified head is selected.
   */
  chainOver?: { version: number; hash: string };
}

/** An entity's current head edition — what the next version must chain to. */
export interface EditionHead {
  /** The head's `ev` version. The next edition must be exactly one higher. */
  version: number;
  /** The head's `edition_hash`, cited as the next edition's `ep` tag. */
  hash: string;
  /** The head's JSON content, so an edit can patch the current value rather than replace it blind. */
  content: string;
}

/** Options for a {@link ConcordCommunityAdmin}, wired by {@link ConcordCommunity}. */
export interface ConcordCommunityAdminOptions {
  /** The owning community. Backs the cross-plane composites, whose implementations
   *  need its key state, private-channel sub-engines, and relay handles. */
  community: ConcordCommunity;
  /** The retained Control Plane rumor store; selected heads come from the folded state. */
  store: ConcordRumorStore;
  /** The community's folded state, read as a snapshot at write time: roles/grants
   *  gate authority, and each edit patches the entity's current value. Never
   *  subscribed — the reactive surface lives on the community. */
  state: () => CommunityState;
  /** The logged-in user's hex pubkey. */
  pubkey: string;
  /** Media uploader (encrypt + upload). Required to set community images. */
  uploader?: ConcordUploader;
  /** Seal + wrap + publish a rumor onto the Control Plane (a plaintext seal, so a
   *  later Refounding can re-wrap the signed edition into the new epoch). When supplied,
   *  assertCurrent must run after each signer await and before registration/echo/publication. */
  publish: (rumor: RumorTemplate, assertCurrent?: () => void) => Promise<string>;
  /** Publish a control rumor only after at least one relay acknowledges it. `stage` labels a
   *  failure (`RequiredPublishError.stage`); it defaults to the invite registry unregister stage. */
  publishRequired?: (rumor: RumorTemplate, assertCurrent?: () => void, stage?: string) => Promise<string>;
  /** Prepare recipient-bound staff root ciphertext with the Grant author's signer (CORD-04 §3).
   * Required for staff-result Grants in explicit split material; legacy Grants omit delivery. */
  prepareControlWrap?: (recipient: string) => Promise<string | undefined>;
  /** Mint + persist a private channel's key, before its edition is published — a
   *  key that never reaches `material` is lost on reload. A returned promise is
   *  awaited, so a failed save rejects `createChannel` before anything is published. */
  mintChannelKey: (channelId: string, name: string) => void | Promise<void>;
}

/**
 * The community-management API, reached as `community.admin`. Grouped by intent rather
 * than by protocol plane, so a caller looking to remove someone finds `kick` and `ban`
 * together without learning that one writes the guestbook and the other the control
 * plane. Owns no fold and no subscription: reads come from the community's folded
 * snapshot through `state`.
 */
export class ConcordCommunityAdmin {
  /** The acting user's hex pubkey — the authority every write here is checked against. */
  readonly pubkey: string;
  /** Invite-link management, also reachable as `community.admin.invites`. */
  readonly invites: ConcordCommunityAdminInvites;

  private readonly opts: ConcordCommunityAdminOptions;

  /** Wired by {@link ConcordCommunity}; not constructed directly by apps. */
  constructor(options: ConcordCommunityAdminOptions) {
    this.opts = options;
    this.pubkey = options.pubkey;
    this.invites = new ConcordCommunityAdminInvites(this);
  }

  /** The community's current material, read fresh each time — a Refounding replaces it,
   *  and a cached copy would address the previous epoch. */
  private get material(): JoinMaterial {
    return this.opts.state().material;
  }

  /** The community id as bytes, for the locator hashes entity coordinates derive from. */
  private get communityIdBytes(): Uint8Array {
    return hexToBytes(this.material.community_id);
  }

  /** Validate the selected head against same-community, unsuspended verification. */
  private selectedHead(eid: string): VerifiedControlHead | undefined {
    const state = this.opts.state();
    const verification = state.controlVerification;
    if (verification?.suspended.has(eid)) throw new Error(`entity ${eid} is suspended`);
    const head = verification?.heads.get(eid);
    const selected = state.heads?.get(eid);
    if (!head) {
      if (selected) throw new Error(`entity ${eid} has no verified head`);
      return undefined;
    }
    if (
      verification?.communityId !== state.material.community_id || head.eid !== eid ||
      selected?.rumor.id !== head.edition.rumor.id ||
      Number(selected.rumor.tags.find((t) => t[0] === "vsk")?.[1]) !== head.vsk
    ) {
      throw new Error(`entity ${eid} has inconsistent verified head`);
    }
    return head;
  }

  /** The selected verified head for `eid`; suspended entities cannot be edited. */
  async latestEdition(eid: string): Promise<EditionHead | undefined> {
    const head = this.selectedHead(eid);
    return head ? { version: head.version, hash: head.hash, content: head.edition.rumor.content } : undefined;
  }

  /** The `vac` citation of `actor`'s own Grant edition (CORD-04) — omitted for the
   *  owner, whose authority is intrinsic. Other actors require exact verified
   *  Grant history and current unbanned, unsuspended authority (CORD-04 §§1, 5). */
  async vacFor(actor: string): Promise<[string, string, string] | undefined> {
    if (actor === this.material.owner) return undefined;
    const eid = grantLocator(this.communityIdBytes, actor);
    const head = this.selectedHead(eid);
    const pin: [string, string, string] | undefined = head ? [eid, String(head.version), head.hash] : undefined;
    if (
      head?.vsk !== VSK.GRANT || !vacVerifier(this.opts.state(), 0n)(actor, pin) ||
      this.standingOf(actor).permissions === 0n
    ) {
      throw new Error(`actor ${actor} has no current verified authority`);
    }
    return pin;
  }

  // CORD-04 §§2–5: write-path checks consume the shared current citation
  // predicate and rank math, never reconstruct authority from raw rumors.
  /** Check current permissions, strict target rank and the selected entity before writing. */
  private assertWrite(vsk: number, eid: string, content: string): void {
    if (this.opts.state().dissolved) throw new Error("community dissolved");
    const head = this.selectedHead(eid);
    if (head && head.vsk !== vsk) throw new Error("entity type does not match verified head");
    const required = vsk === VSK.PINS
      ? PERM.PIN_MESSAGES
      : vsk === VSK.METADATA
      ? PERM.MANAGE_METADATA
      : vsk === VSK.CHANNEL || vsk === VSK.SIGNALS
      ? PERM.MANAGE_CHANNELS
      : vsk === VSK.ROLE || vsk === VSK.GRANT
      ? PERM.MANAGE_ROLES
      : vsk === VSK.BANLIST
      ? PERM.BAN
      : vsk === VSK.INVITE_REGISTRY
      ? PERM.CREATE_INVITE
      : undefined;
    if (required === undefined) {
      if (this.pubkey !== this.material.owner) throw new Error("owner authority required");
    } else if (!this.canDo(required)) throw new Error("missing current permission or verified authority");
    const actor = this.standingOf(this.pubkey);
    if (vsk === VSK.ROLE) {
      const role = JSON.parse(content) as Role;
      const current = this.opts.state().roles.find((r) => r.role_id === eid);
      if (
        role.position === 0 || (!actor.isOwner &&
          (role.position <= actor.position || (current && current.position <= actor.position)))
      ) {
        throw new Error("cannot manage a Role you do not outrank");
      }
    } else if (vsk === VSK.GRANT) {
      const grant = JSON.parse(content) as { member: string; role_ids: string[] };
      if (eid !== grantLocator(this.communityIdBytes, grant.member)) throw new Error("Grant coordinate mismatch");
      // Armada refuses every Grant a non-owner signs for themselves, so stepping down is not writable here.
      if (grant.member === this.pubkey && !actor.isOwner) throw new Error("cannot edit your own Grant");
      if (
        grant.member === this.material.owner ||
        (!actor.isOwner && !stateTargetSupportReady(this.opts.state(), grant.member) ||
          !canActOn(actor, this.standingOf(grant.member), PERM.MANAGE_ROLES))
      ) {
        throw new Error("cannot grant to a member you do not outrank");
      }
      for (const id of grant.role_ids) {
        const role = this.opts.state().roles.find((r) => r.role_id === id);
        if (
          !role || role.deleted || this.selectedHead(id)?.vsk !== VSK.ROLE ||
          (!actor.isOwner && role.position <= actor.position)
        ) throw new Error("cannot grant an unsupported or senior Role");
      }
    } else if (vsk === VSK.BANLIST) {
      const members = JSON.parse(content) as string[];
      for (const member of members) {
        if (this.opts.state().banlist.has(member)) continue;
        if (
          member === this.material.owner || (!actor.isOwner && !stateTargetSupportReady(this.opts.state(), member)) ||
          !canActOn(actor, this.standingOf(member), PERM.BAN)
        ) {
          throw new Error("cannot ban a member you do not outrank");
        }
      }
    }
  }

  /** Publish the next version of an entity, chained to its current head. Versions
   *  must stay contiguous and cite the head's hash — an edition that doesn't link
   *  is rejected or suspended by the receiving fold (CORD-04 §1). `required` waits for a relay
   *  acknowledgment: `true` labels a failure with the invite registry stage, a string labels it
   *  with that stage. A `guard` abandons the publish if its check throws or the head moved from the one the
   *  content was planned from (see {@link EditionGuard}). */
  async publishEdition(
    vsk: number,
    eid: string,
    content: string,
    required: boolean | string = false,
    guard: EditionGuard = {},
  ): Promise<void> {
    await this.publishGuardedEdition(vsk, eid, content, required, guard);
  }

  /** Carry an optional issuance snapshot check and head guard across every asynchronous draft boundary. */
  private async publishGuardedEdition(
    vsk: number,
    eid: string,
    content: string,
    required: boolean | string = false,
    guard: EditionGuard = {},
  ): Promise<void> {
    // Unset until the edition is built; then the hash of this call's own edition, which becomes the head once
    // the optimistic local echo is folded and must not read as a moved head.
    const own: { hash?: string } = {};
    const assertCurrent = () => {
      guard.check?.();
      if (guard.expectedHead === undefined) return;
      const current = this.opts.state().controlVerification?.heads.get(eid)?.hash ?? null;
      if (current !== guard.expectedHead && current !== own.hash) {
        throw guard.headChanged?.() ?? new Error("edition head changed since it was read");
      }
    };
    assertCurrent();
    const latest = await this.latestEdition(eid);
    assertCurrent();
    if (guard.expectedHead !== undefined && (latest?.hash ?? null) !== guard.expectedHead) {
      throw guard.headChanged?.() ?? new Error("edition head changed since it was read");
    }
    const prior = latest ?? guard.chainOver;
    const version = prior ? prior.version + 1 : 1;
    const vac = await this.vacFor(this.pubkey);
    assertCurrent();
    this.assertWrite(vsk, eid, content);
    const rumor = await EditionFactory.create({ vsk, eid, version, prevHash: prior?.hash, content, vac });
    own.hash = computeEditionHash({ vsk, eid, version, prevHash: prior?.hash, content });
    assertCurrent();
    this.assertWrite(vsk, eid, content);
    if (required) {
      if (!this.opts.publishRequired) {
        throw new Error("required publication is not configured: publishRequired is needed for this stage");
      }
      const stage = required === true ? INVITE_REGISTRY_UNREGISTER_STAGE : required;
      await this.opts.publishRequired(rumor, assertCurrent, stage);
    } else {
      await this.opts.publish(rumor, assertCurrent);
    }
  }

  /** Patch the community metadata, merging over the current value so unrelated fields
   *  survive (CORD-02 §6's round-trip rule). Byte caps are asserted on the merged result. */
  async editMetadata(patch: Partial<CommunityMetadata>): Promise<void> {
    const material = this.material;
    const current = this.opts.state().metadata ?? { name: material.name, relays: material.relays };
    const next: CommunityMetadata = { ...current, ...patch };
    // D-03: asserted against the MERGED `next`, not `patch` — `patch` alone
    // would leave a bypass, since setCommunityImage/removeCommunityImage
    // below call this with a patch that only touches an image field, and the
    // merge can re-publish a pre-existing over-cap `name` that predates the
    // cap even though the patch itself never mentioned it.
    assertByteCap(next.name, NAME_MAX_BYTES, "community name");
    if (next.description !== undefined) assertByteCap(next.description, DESCRIPTION_MAX_BYTES, "community description");
    await this.publishEdition(VSK.METADATA, material.community_id, JSON.stringify(next));
  }

  /** Encrypt an image via the uploader and publish it as the icon or banner. */
  async setCommunityImage(which: "icon" | "banner", file: Blob): Promise<void> {
    if (!this.opts.uploader) throw new Error("no uploader configured: cannot set community image");
    const att = await this.opts.uploader.upload(file, this.material.community_id);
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
    const isPrivate = options.private ?? false;
    const channelId = bytesToHex(generateSecretKey());
    if (isPrivate) await this.opts.mintChannelKey(channelId, name);
    const content: Record<string, unknown> = { name, private: isPrivate };
    if (options.view === "forum") content.view = "forum";
    await this.publishEdition(VSK.CHANNEL, channelId, JSON.stringify(content));
    return channelId;
  }

  /**
   * Publish a terminal deletion; the channel id cannot be reused (CORD-03 §2).
   * Preserve unknown metadata fields (CORD-02 §6), excluding the coordinate
   * supplied separately to `publishEdition`. The fold already strips key material.
   */
  async deleteChannel(channelId: string): Promise<void> {
    const ch = this.opts.state().channels.find((c) => c.channel_id === channelId);
    if (!ch) return;
    const { channel_id: _channel_id, ...rest } = ch;
    await this.publishEdition(VSK.CHANNEL, channelId, JSON.stringify({ ...rest, deleted: true }));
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
    position: number,
    permissions: bigint,
    scope: RoleScope = { kind: "server" },
  ): Promise<string> {
    const roleId = bytesToHex(generateSecretKey());
    const role: Role = {
      role_id: roleId,
      name,
      position,
      permissions: permissions.toString(),
      scope,
      color: 0,
    };
    await this.publishEdition(VSK.ROLE, roleId, JSON.stringify(role));
    return roleId;
  }

  /** Patch a role in place, keeping its id. Throws if the role is unknown, since publishing
   *  a version-1 edition for it would fork the chain rather than edit it. */
  async editRole(roleId: string, patch: Partial<Omit<Role, "role_id">>): Promise<void> {
    const current = this.opts.state().roles.find((r) => r.role_id === roleId);
    if (!current) throw new Error("role not found");
    const role: Role = { ...current, ...patch, role_id: roleId };
    await this.publishEdition(VSK.ROLE, roleId, JSON.stringify(role));
  }

  /**
   * Retire a Role (CORD-04). The role stays in {@link CommunityState.roles} flagged
   * `deleted` — so it remains visible and compactable — but confers no permissions
   * or rank, stripping its authority from every grant-holder. Reverse with
   * `editRole(roleId, { deleted: false, permissions })`. Existing grants are left untouched. The deleted role is also
   * written with no permissions, so clients that do not read `deleted` (Armada) still treat it as inert.
   */
  async deleteRole(roleId: string): Promise<void> {
    const current = this.opts.state().roles.find((r) => r.role_id === roleId);
    if (!current) return;
    await this.publishEdition(VSK.ROLE, roleId, JSON.stringify({ ...current, permissions: "0", deleted: true }));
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
    const eid = signalLocator(this.communityIdBytes, PAUSE_SIGNAL_ID);
    await this.publishEdition(VSK.SIGNALS, eid, JSON.stringify({ paused, ...(until !== undefined ? { until } : {}) }));
  }

  /** Replace `member`'s role set wholesale (CORD-04 §3). Split staff-result Grants deliver the
   * current held control root pairwise on every issuance, including recovery reissues.
   * Passing `[]` strips every role, which is how {@link kick} and {@link ban} revoke authority. */
  async grantRoles(member: string, roleIds: string[]): Promise<void> {
    const eid = grantLocator(this.communityIdBytes, member);
    const grant: Grant = { member, role_ids: [...roleIds] };
    const content = JSON.stringify(grant);
    this.assertWrite(VSK.GRANT, eid, content);
    const state = this.opts.state();
    const roles = new Map(state.roles.map((role) => [role.role_id, role]));
    const permissions = grant.role_ids.reduce((mask, id) => mask | parsePermissions(roles.get(id)!.permissions), 0n);
    const split = "control_pk" in state.material || "control_root" in state.material;
    if (!split || !isStaffPermissionMask(permissions)) {
      await this.publishEdition(VSK.GRANT, eid, content);
      return;
    }
    if (!this.opts.prepareControlWrap) throw new Error("split staff Grant control root delivery is not configured");
    // CORD-04 §§1–3,5; CORD-02 §5: neither possession nor an old citation can
    // authorize delivery. Pin selected support and material across signer I/O.
    const fields = ["community_id", "community_root", "root_epoch", "control_pk", "control_root"] as const;
    const material = fields.map((field) => state.material[field]);
    const actor = this.standingOf(this.pubkey);
    const target = this.standingOf(member);
    const coordinates = new Set([
      eid,
      ...grant.role_ids,
      ...actor.roleIds,
      ...target.roleIds,
      ...(actor.isOwner ? [] : [grantLocator(this.communityIdBytes, this.pubkey)]),
    ]);
    const headIdentity = (id: string) => {
      const head = this.selectedHead(id);
      return head ? `${head.vsk}:${head.version}:${head.hash}:${head.edition.rumor.id}` : undefined;
    };
    const heads = new Map([...coordinates].map((id) => [id, headIdentity(id)]));
    const check = () => {
      this.assertWrite(VSK.GRANT, eid, content);
      if (
        fields.some((field, index) => this.material[field] !== material[index]) ||
        [...heads].some(([id, identity]) => headIdentity(id) !== identity)
      ) throw new Error("staff Grant delivery state changed during preparation");
    };
    const vac = await this.vacFor(this.pubkey);
    check();
    if (!vacVerifier(this.opts.state(), PERM.MANAGE_ROLES)(this.pubkey, vac)) {
      throw new Error("missing current verified Grant delivery authority");
    }
    const controlWrap = await this.opts.prepareControlWrap(member);
    check();
    if (!controlWrap) throw new Error("split staff Grant control root delivery is unavailable");
    grant.control_wrap = controlWrap;
    await this.publishGuardedEdition(VSK.GRANT, eid, JSON.stringify(grant), false, { check });
  }

  /** Register a link_signer coordinate into OUR registry (CORD-05 §5), so the link
   *  counts toward the community being Public. The bundle itself isn't a plane
   *  event, so publishing it stays with the community. */
  async registerInviteLink(linkPubkey: string): Promise<void> {
    const eid = inviteLinksLocator(this.communityIdBytes, this.pubkey);
    const existing = await this.latestEdition(eid);
    const links = existing ? parseInviteRegistry(existing.content) : [];
    if (!links.includes(linkPubkey)) links.push(linkPubkey);
    await this.publishEdition(VSK.INVITE_REGISTRY, eid, JSON.stringify(links));
  }

  /** Remove a link_signer coordinate from OUR registry (CORD-05 §5), usually
   *  after reposting the bundle coordinate as a revocation tombstone. */
  async unregisterInviteLink(linkPubkey: string): Promise<void> {
    const eid = inviteLinksLocator(this.communityIdBytes, this.pubkey);
    const existing = await this.latestEdition(eid);
    const links = existing ? parseInviteRegistry(existing.content) : [];
    const next = links.filter((link) => link !== linkPubkey);
    if (next.length === links.length) return;
    await this.publishEdition(VSK.INVITE_REGISTRY, eid, JSON.stringify(next), INVITE_REGISTRY_UNREGISTER_STAGE);
  }

  //
  // Implemented on the community (they need its keys, sub-engines, and relays) and
  // surfaced here so `admin` is the whole management API rather than the subset that
  // happens to be one plane wide.

  /**
   * Ban several members in one Banlist edition (CORD-04 §§4, 6): validated first, then one edition, the role strips
   * and, with `refound: true`, one shared Refounding. Needs `BAN`, `MANAGE_ROLES` and strict rank over every target;
   * waits for a relay acknowledgment; serialized and rate-limited per community. A ban alone does not remove read
   * access, a Refounding does.
   */
  banMembers(members: string[], options?: BanMembersOptions): Promise<BanMembersResult> {
    return this.opts.community.banMembers(members, options);
  }

  /** Ban one member: {@link banMembers} without a Refounding. Rejects with an outrank or `BAN` error otherwise. */
  ban(member: string): Promise<void> {
    return this.opts.community.ban(member);
  }

  /**
   * Lift a ban. Needs `BAN` and strict rank over the member (the owner can unban anyone), else rejects with
   * `BanlistWriteBlockedError`. Waits for a relay acknowledgment; roles stripped by a ban are not restored.
   */
  unban(member: string): Promise<void> {
    return this.opts.community.unban(member);
  }

  /** Strip a member's roles and publish the Kick. */
  kick(member: string): Promise<void> {
    return this.opts.community.kick(member);
  }

  /** Mint a public invite link and register it (CORD-05 §5). */
  createInvite(options: CreateInviteOptions): Promise<ConcordInviteLink> {
    return this.opts.community.createInvite(options);
  }

  /** Retire a public invite link (bundle tombstone + registry removal). */
  revokeInvite(invite: ConcordInviteLink): Promise<ConcordInviteLink> {
    return this.opts.community.revokeInvite(invite);
  }

  /** Hand a member the current key for one or more private channels we hold (CORD-05 §6). */
  grantChannelAccess(channels: string | string[], member: string): Promise<void> {
    return this.opts.community.grantChannelAccess(channels, member);
  }

  /** Rotate a private channel's key to sever the excluded members (CORD-06). */
  rotateChannel(channelId: string, opts: { keep: string[]; exclude?: string[] }): Promise<void> {
    return this.opts.community.rotateChannel(channelId, opts);
  }

  /** Rotate the community root — the enforcement step behind a ban (CORD-06). */
  refound(opts: {
    keep: string[];
    exclude?: string[];
    channelRekeys?: Array<{ channelId: string; keep: string[] }>;
  }): Promise<RefoundingResult> {
    return this.opts.community.refound(opts);
  }

  /**
   * Remove the stored Refounding only when `refound()` refuses to finish it (CORD-06 §3); resolves whether one was
   * removed. See `ConcordCommunity.discardPendingRefounding`.
   */
  discardPendingRefounding(): Promise<boolean> {
    return this.opts.community.discardPendingRefounding();
  }

  /** Shut the community down. Owner only, and irreversible. */
  dissolve(): Promise<void> {
    return this.opts.community.dissolve();
  }

  /** Resolve a member's effective rank and permissions from the owner-rooted role and
   *  grant chain — the authority every write in this class is gated on. */
  standingOf(member: string): Standing {
    const state = this.opts.state();
    if (member === state.material.owner) return resolveStanding(member, state.material.owner, new Map(), new Map());
    const verification = state.controlVerification;
    const eid = grantLocator(this.communityIdBytes, member);
    const supported = verification?.communityId === state.material.community_id && !state.banlist.has(member) &&
      !verification.suspended.has(eid) && verification.heads.get(eid)?.vsk === VSK.GRANT;
    const roles = new Map<string, Role>(
      state.roles.filter((r) =>
        verification?.heads.get(r.role_id)?.vsk === VSK.ROLE && !verification.suspended.has(r.role_id)
      ).map((r) => [r.role_id, r]),
    );
    return resolveStanding(member, state.material.owner, roles, supported ? state.grants : new Map());
  }

  /** Whether the logged-in user holds `perm` (and outranks `targetPosition`). */
  canDo(perm: bigint, targetPosition = 0xffffffff): boolean {
    if (this.opts.state().dissolved) return false;
    return this.hasPerm(this.pubkey, perm, targetPosition);
  }

  /** Whether `member` holds `perm` — the roster authority check, e.g. for accepting
   *  a channel Rekey from a rotator. */
  hasPerm(member: string, perm: bigint, targetPosition = 0xffffffff): boolean {
    const standing = this.standingOf(member);
    if (!standing.isOwner) {
      const state = this.opts.state();
      const eid = grantLocator(this.communityIdBytes, member);
      const head = state.controlVerification?.heads.get(eid);
      if (!head || !vacVerifier(state, perm)(member, [eid, String(head.version), head.hash])) return false;
    }
    return canActOn(standing, { permissions: 0n, position: targetPosition, isOwner: false, roleIds: [] }, perm);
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
