// Admin actions use the community's folded state. Control editions are built
// here; actions requiring keys or cross-plane I/O use narrow service ports.

import { bytesToHex, hexToBytes } from "@noble/hashes/utils.js";
import { generateSecretKey } from "applesauce-core/helpers/keys";

import { DissolutionFactory, EditionFactory } from "../../factories/control.ts";
import { KickFactory } from "../../factories/guestbook.ts";
import { getEventHash } from "applesauce-core/helpers/event";
import { assertByteCap, DESCRIPTION_MAX_BYTES, NAME_MAX_BYTES } from "../../helpers/caps.ts";
import {
  aclLocator,
  everyoneLocator,
  grantLocator,
  inviteLinksLocator,
  signalLocator,
  syncLocator,
  tenureLocator,
} from "../../helpers/crypto.ts";
import { foldControl, MAX_PAUSE_SECONDS, PAUSE_SIGNAL_ID } from "../../helpers/control.ts";
import { computeEditionHash } from "../../helpers/editions.ts";
import {
  canActOn,
  communityChannelPermissions,
  compareRanks,
  hasPerm,
  isStaffPermissionMask,
  parsePermissions,
  refoundAuthority,
  resolveStanding,
  type Standing,
  vacVerifier,
} from "../../helpers/permissions.ts";
import { isRankKey, readEveryoneRole, readRankedRole } from "../../helpers/roles-v2.ts";
import type { ChannelOverwriteTarget } from "../../helpers/channel-permissions.ts";
import {
  authorizeChannelOverwrite,
  CHANNEL_OVERWRITE_MASK,
  type ChannelAuthorityEvidence,
  type ChannelAuthorityRoster,
  parseChannelOverwrite,
} from "../../helpers/channel-permissions.ts";
import { parseCategory } from "../../helpers/categories.ts";
import { type ChannelSyncEdition, judgeChannelSync, parseChannelSync } from "../../helpers/channel-sync.ts";
import { parseRosterJson, readRosterId, readTenureEntries } from "../../helpers/roles-v2.ts";
import { readEditionWire } from "../../helpers/edition-wire.ts";
import { offsetEditionVersion } from "../../helpers/edition-version.ts";
import type { EditionVersion } from "../../types.ts";
import { editionBinding, writersLocator } from "../../helpers/crypto.ts";
import { buildWritersAppend } from "../../helpers/writers.ts";
import {
  deleteSealedChannelMetadataV2,
  parseChannelMetadataV2,
  sealChannelMetadataV2,
} from "../../helpers/channel-metadata-v2.ts";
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
import type { BanMembersOptions, BanMembersResult } from "./banlist.ts";
import { INVITE_REGISTRY_UNREGISTER_STAGE } from "../invites/revocation.ts";
import type { RefoundingResult } from "./refounding.ts";
import type { ConcordInviteLink, CreateInviteOptions } from "../invites/invite-manager.ts";
import type { ConcordUploader } from "../storage/media/uploader.ts";

/** Options for {@link ConcordCommunityAdmin.createChannel}. */
export interface CreateChannelOptions {
  /** Create a private (key-gated, invite-only) channel. Defaults to `false` — a public channel. */
  private?: boolean;
  /** How the channel is presented (CORD-03 §2). `"forum"` writes `"view": "forum"`; `"chat"` or omitted writes no
   *  view, since chat is the default when absent. Any other value throws a `TypeError` before a key is minted. */
  view?: ChannelViewMode;
  /** Category where this channel is filed; a new public channel also inherits its policy. */
  category?: string;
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
  chainOver?: { version: EditionVersion; hash: string };
}

/** An entity's current head edition — what the next version must chain to. */
export interface EditionHead {
  /** The head's `ev` version. The next edition must be exactly one higher. */
  version: EditionVersion;
  /** The head's `edition_hash`, cited as the next edition's `ep` tag. */
  hash: string;
  /** The head's JSON content, so an edit can patch the current value rather than replace it blind. */
  content: string;
}

/** Control administration accepts authority and publication ports, never the aggregate feature API. */
export interface ControlAdministrationOptions {
  /** Publish a Guestbook action on the accepted route. */
  publishGuestbook: (rumor: Awaited<ReturnType<typeof KickFactory.create>>) => Promise<void>;
  /** Publish the owner-signed terminal marker. */
  publishDissolution: (rumor: Awaited<ReturnType<typeof DissolutionFactory.create>>) => Promise<void>;
  /** Fail closed before permission lookup while the current authority route is unsettled. */
  assertActive?: () => void;
  /** The community's folded state, read as a snapshot at write time: roles/grants
   *  gate authority, and each edit patches the entity's current value. Never
   *  subscribed — the reactive surface lives on the community. */
  state: () => CommunityState;
  /** Committed key material, including freshly minted keys not yet named by a Control edition. */
  material?: () => JoinMaterial;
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
  /** Seed the new channel's initial pin state after its edition is published. */
  seedChannelPins?: (channelId: string, isPrivate: boolean) => Promise<void>;
  /** Reconcile access transitions after a Roles v2 policy write. */
  reconcileAccess?: (before: CommunityState) => Promise<void>;
}

/**
 * Owns Control edition preparation, authority rechecks and guarded publication.
 * Does not delegate to feature services such as Banlist, Invites or Refounding.
 */
export class ControlAdministration {
  /** The acting user's hex pubkey — the authority every write here is checked against. */
  readonly pubkey: string;
  private readonly opts: ControlAdministrationOptions;

  constructor(options: ControlAdministrationOptions) {
    this.opts = options;
    this.pubkey = options.pubkey;
  }

  /** The community's current material, read fresh each time — a Refounding replaces it,
   *  and a cached copy would address the previous epoch. */
  private get material(): JoinMaterial {
    return this.opts.material?.() ?? this.opts.state().material;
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
    this.opts.assertActive?.();
    if (this.opts.state().dissolved) throw new Error("community dissolved");
    const head = this.selectedHead(eid);
    if (head && head.vsk !== vsk && !(head.vsk === VSK.ROLE && vsk === VSK.ROLE_V2)) {
      throw new Error("entity type does not match verified head");
    }
    const state = this.opts.state();
    const modern = !!state.everyone;
    if ((modern || vsk >= VSK.ROLE_V2) && state.controlVerification?.incomplete) {
      throw new Error("Control evidence is incomplete");
    }
    const required = vsk === VSK.PINS
      ? PERM.PIN_MESSAGES
      : vsk === VSK.METADATA
      ? PERM.MANAGE_METADATA
      : vsk === VSK.CHANNEL || vsk === VSK.SIGNALS
      ? PERM.MANAGE_CHANNELS
      : vsk === VSK.ROLE || vsk === VSK.ROLE_V2 || vsk === VSK.GRANT || vsk === VSK.TENURE || vsk === VSK.ACL ||
          vsk === VSK.CHANNEL_SYNC
      ? PERM.MANAGE_ROLES
      : vsk === VSK.CATEGORY || vsk === VSK.WRITERS
      ? PERM.MANAGE_CHANNELS
      : vsk === VSK.BANLIST
      ? PERM.BAN
      : vsk === VSK.INVITE_REGISTRY
      ? PERM.CREATE_INVITE
      : undefined;
    if (required === undefined) {
      throw new Error("unsupported Control document");
    } else if (!this.canDo(required)) throw new Error("missing current permission or verified authority");
    const actor = this.standingOf(this.pubkey);
    const actorRank = actor.rank ?? actor.position;
    const roleRank = (role?: Role): number | string => role?.rank ?? role?.position ?? 0xffffffff;
    const schema = { vsk, eid, marked: true };
    if (vsk === VSK.CATEGORY && (!modern || !parseCategory(schema, content))) throw new Error("invalid Category");
    if (vsk === VSK.WRITERS) {
      if (!modern) throw new Error("Roles v2 is not active");
      const body = JSON.parse(content) as { channel?: string; ledger?: Record<string, unknown>[] };
      const channel = readRosterId(body.channel);
      const entry = body.ledger?.at(-1);
      if (!channel || !entry || writersLocator(this.communityIdBytes, channel) !== eid) {
        throw new Error("invalid Writers ledger");
      }
      const prior = state.controlVerification?.writerLedgers?.get(channel)?.head;
      const expected = buildWritersAppend(this.material.community_id, channel, this.pubkey, Date.now(), entry, prior);
      if (expected.content !== content) throw new Error("Writers ledger must append to its current head");
    }
    if (vsk === VSK.TENURE) {
      const body = parseRosterJson(content) as Record<string, unknown>;
      const member = readRosterId(body.member);
      const entries = readTenureEntries(body.sealed);
      if (
        !modern || !member || member === this.pubkey || member === this.material.owner || !entries ||
        eid !== tenureLocator(this.communityIdBytes, member, this.pubkey)
      ) throw new Error("invalid Tenure");
      const seen = new Set([...state.controlVerification?.heads.values() ?? []].flatMap((head) => [
        head.hash,
        head.prevHash,
      ]));
      for (const entry of entries) {
        if (
          entry.heads.some((hash) => !seen.has(hash)) ||
          (!actor.isOwner && !hasPerm(this.permissionsAbove(entry.rank), PERM.MANAGE_ROLES | entry.permissions))
        ) throw new Error("cannot seal unverified decisions or unsupported Tenure permissions");
      }
    }
    if (vsk === VSK.ACL || vsk === VSK.CHANNEL_SYNC) {
      const roster: ChannelAuthorityRoster = {
        owner: this.material.owner,
        banned: state.banlist,
        roleRank: (id) =>
          state.controlVerification?.suspended.has(id)
            ? undefined
            : state.roles.find((role) => role.role_id === id && !role.deleted)?.rank,
        memberRank: (id) => stateTargetSupportReady(state, id) ? this.standingOf(id).rank ?? null : undefined,
      };
      const evidence: ChannelAuthorityEvidence = {
        signer: this.pubkey,
        hash: "",
        roles: state.roles.flatMap((role) =>
          actor.roleIds.includes(role.role_id) && role.rank && !role.deleted &&
            !state.controlVerification?.suspended.has(role.role_id)
            ? [{ rank: role.rank, permissions: BigInt(role.permissions) }]
            : []
        ),
      };
      if (vsk === VSK.ACL) {
        const overwrite = parseChannelOverwrite(schema, content, this.communityIdBytes);
        const stagedOwner = actor.isOwner && !modern && overwrite?.target.kind === "role" &&
          state.roles.some((role) => role.role_id === (overwrite.target as { id: string }).id && !role.deleted);
        if (!overwrite || (!stagedOwner && !authorizeChannelOverwrite(overwrite, evidence, roster))) {
          throw new Error("cannot author this Channel overwrite");
        }
      } else {
        const document = parseChannelSync(schema, content, this.communityIdBytes);
        if (!modern || !document) throw new Error("invalid Channel sync");
        const currentEdition = head && readEditionWire(head.edition, editionBinding(this.communityIdBytes));
        const currentDocument = currentEdition && parseChannelSync(
          currentEdition,
          head!.edition.rumor.content,
          this.communityIdBytes,
        );
        const predecessor: ChannelSyncEdition | undefined = currentEdition && currentDocument
          ? { edition: currentEdition, document: currentDocument }
          : undefined;
        const draft: ChannelSyncEdition = {
          edition: { ...schema, version: offsetEditionVersion(head?.version ?? 0, 1), prevHash: head?.hash, hash: "" },
          document,
        };
        if (
          judgeChannelSync(
            draft,
            predecessor,
            (scope) => state.suspendedChannelPolicy?.has(scope) ? undefined : state.channelOverwrites?.get(scope) ?? [],
            evidence,
            roster,
          ) !== "admitted"
        ) throw new Error("cannot author this Channel sync");
      }
    }
    if (vsk === VSK.ROLE || vsk === VSK.ROLE_V2) {
      if (modern && vsk === VSK.ROLE) throw new Error("legacy Roles cannot be edited after Roles v2 activation");
      if (vsk === VSK.ROLE_V2 && eid === everyoneLocator(this.communityIdBytes)) {
        const everyone = readEveryoneRole(JSON.parse(content));
        if (!everyone) throw new Error("invalid @everyone document");
        if (!actor.isOwner && (!modern || !hasPerm(this.permissionsAbove(0xffffffff), BigInt(everyone.permissions)))) {
          throw new Error("cannot grant unsupported @everyone permissions");
        }
        return;
      }
      const role = JSON.parse(content) as Role;
      const current = state.roles.find((r) => r.role_id === eid);
      if (vsk === VSK.ROLE_V2 && (!readRankedRole(JSON.parse(content), eid) || (current?.deleted && !role.deleted))) {
        throw new Error("invalid Roles v2 document");
      }
      if (
        role.position === 0 || (!actor.isOwner &&
          (compareRanks(roleRank(role), actorRank) <= 0 ||
            (current && compareRanks(roleRank(current), actorRank) <= 0)))
      ) {
        throw new Error("cannot manage a Role you do not outrank");
      }
      if (modern && !actor.isOwner) {
        const target = compareRanks(roleRank(role), roleRank(current)) <= 0 ? roleRank(role) : roleRank(current);
        if (!hasPerm(this.permissionsAbove(target), PERM.MANAGE_ROLES | BigInt(role.permissions ?? "0"))) {
          throw new Error("cannot carry Role permissions above the supporting rank");
        }
      }
    } else if (vsk === VSK.GRANT) {
      const grant = JSON.parse(content) as { member: string; role_ids: string[] };
      if (eid !== grantLocator(this.communityIdBytes, grant.member)) throw new Error("Grant coordinate mismatch");
      // Armada refuses every Grant a non-owner signs for themselves, so stepping down is not writable here.
      if (grant.member === this.pubkey && !actor.isOwner) throw new Error("cannot edit your own Grant");
      if (
        (grant.member === this.material.owner && (!modern || !actor.isOwner)) ||
        (!actor.isOwner && !stateTargetSupportReady(this.opts.state(), grant.member) ||
          (!actor.isOwner && !canActOn(actor, this.standingOf(grant.member), PERM.MANAGE_ROLES)))
      ) {
        throw new Error("cannot grant to a member you do not outrank");
      }
      let target = this.standingOf(grant.member).rank ?? this.standingOf(grant.member).position;
      for (const id of grant.role_ids) {
        const role = this.opts.state().roles.find((r) => r.role_id === id);
        if (
          !role || role.deleted || this.selectedHead(id)?.vsk !== (modern ? VSK.ROLE_V2 : VSK.ROLE) ||
          (!actor.isOwner && compareRanks(roleRank(role), actorRank) <= 0)
        ) throw new Error("cannot grant an unsupported or senior Role");
        if (compareRanks(roleRank(role), target) < 0) target = roleRank(role);
      }
      if (modern && !actor.isOwner && !hasPerm(this.permissionsAbove(target), PERM.MANAGE_ROLES)) {
        throw new Error("cannot grant with permission from a lower Role");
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

  private permissionsAbove(target: number | string): bigint {
    const state = this.opts.state();
    const ids = new Set(this.standingOf(this.pubkey).roleIds);
    return state.roles.reduce(
      (bits, role) =>
        !role.deleted && ids.has(role.role_id) && role.rank !== undefined && compareRanks(role.rank, target) < 0 &&
          !state.controlVerification?.suspended.has(role.role_id)
          ? bits | parsePermissions(role.permissions)
          : bits,
      0n,
    );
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
    this.assertWrite(vsk, eid, content);
    if (this.opts.state().everyone) await this.prepareReduction(vsk, eid, content);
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
    const version = offsetEditionVersion(prior?.version ?? 0, 1);
    const state = this.opts.state();
    const noCitation = state.everyone && (vsk === VSK.ACL || vsk === VSK.CHANNEL_SYNC);
    const mayOmit = state.everyone && (vsk === VSK.ROLE_V2 || vsk === VSK.TENURE ||
      vsk === VSK.INVITE_REGISTRY ||
      (vsk === VSK.GRANT && (JSON.parse(content) as Grant).role_ids.length > 0));
    const vac = noCitation ? undefined : await this.vacFor(this.pubkey).catch((error: unknown) => {
      if (!mayOmit) throw error;
      return undefined;
    });
    assertCurrent();
    this.assertWrite(vsk, eid, content);
    const marked = !!this.opts.state().everyone || vsk >= VSK.ROLE_V2;
    const communityId = marked ? this.material.community_id : undefined;
    const draft = await EditionFactory.create({ vsk, eid, version, prevHash: prior?.hash, content, vac, communityId });
    const rumor = vsk === VSK.WRITERS
      ? {
        ...draft,
        created_at: Math.floor(
          Math.max(Date.now(), (JSON.parse(content) as { ledger: { at: number }[] }).ledger.at(-1)!.at) / 1000,
        ),
      }
      : draft;
    own.hash = computeEditionHash({
      vsk,
      eid,
      version,
      prevHash: prior?.hash,
      content,
      signer: marked ? this.pubkey : undefined,
    });
    assertCurrent();
    this.assertWrite(vsk, eid, content);
    const affectsPolicy = state.everyone &&
      (vsk === VSK.ROLE_V2 || vsk === VSK.GRANT || vsk === VSK.ACL || vsk === VSK.CHANNEL_SYNC);
    if (affectsPolicy) {
      const before = this.opts.state();
      const verification = before.controlVerification;
      if (!verification || verification.incomplete || verification.suspended.size > 0) {
        throw new Error("channel policy mutation requires settled Control evidence");
      }
      const candidate = {
        ...rumor,
        pubkey: this.pubkey,
        created_at: rumor.created_at ?? Math.floor(Date.now() / 1000),
      };
      const id = getEventHash(candidate);
      const decoded = {
        rumor: { ...candidate, id },
        author: this.pubkey,
        wrapId: id,
        sealKind: 20014,
        ms: candidate.created_at * 1000,
      };
      const preview = foldControl(
        [
          ...[...verification.heads.values()].map((entry) => entry.edition),
          ...(verification.compactionSupport ?? []).map((entry) => entry.edition),
          decoded,
        ],
        before.material,
        verification,
      );
      if (preview.controlVerification?.heads.get(eid)?.hash !== own.hash) {
        throw new Error("proposed Control change does not stand under the verified policy");
      }
      for (const channel of before.channels) {
        if (
          !channel.private ||
          before.material.channels.some((held) => held.id === channel.channel_id && /^[a-f0-9]{64}$/.test(held.key))
        ) continue;
        const members = new Set([...before.members, ...before.grants.keys(), ...preview.grants.keys()]);
        const changes = [...members].some((member) => {
          const previous = communityChannelPermissions(before, channel.channel_id, member);
          const next = communityChannelPermissions(preview, channel.channel_id, member);
          return previous === undefined || next === undefined || ((previous ^ next) & PERM.VIEW_CHANNEL) !== 0n;
        });
        if (changes) throw new Error("cannot change private channel readership without the channel key");
      }
    }
    if (required) {
      if (!this.opts.publishRequired) {
        throw new Error("required publication is not configured: publishRequired is needed for this stage");
      }
      const stage = required === true ? INVITE_REGISTRY_UNREGISTER_STAGE : required;
      await this.opts.publishRequired(rumor, assertCurrent, stage);
    } else {
      await this.opts.publish(rumor, assertCurrent);
    }
    if (affectsPolicy || (state.everyone && vsk === VSK.CHANNEL)) await this.opts.reconcileAccess?.(state);
  }

  private async prepareReduction(vsk: number, eid: string, content: string): Promise<void> {
    const state = this.opts.state();
    if (vsk === VSK.GRANT) {
      const grant = JSON.parse(content) as Grant;
      if (state.grants.get(grant.member)?.some((id) => !grant.role_ids.includes(id))) {
        await this.sealTenure(grant.member, state.banlist.has(grant.member));
      }
    } else if (vsk === VSK.ROLE_V2 && eid !== everyoneLocator(this.communityIdBytes)) {
      const before = state.roles.find((role) => role.role_id === eid);
      const after = readRankedRole(JSON.parse(content), eid);
      if (!before?.rank || !after || before.deleted) return;
      if (
        after.deleted || (after.rank && after.rank > before.rank) ||
        !hasPerm(BigInt(after.permissions), BigInt(before.permissions))
      ) {
        for (const [member, ids] of state.grants) if (ids.includes(eid)) await this.sealTenure(member);
      }
    } else if (vsk === VSK.BANLIST) {
      for (const member of JSON.parse(content) as string[]) {
        if (!state.banlist.has(member)) await this.sealTenure(member, true);
      }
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
    if (options.category) content.category = options.category;
    if (isPrivate && this.opts.state().everyone) {
      const held = this.material.channels.find((key) => key.id === channelId);
      if (!held) throw new Error("missing newly minted private channel key");
      await this.publishEdition(
        VSK.CHANNEL,
        channelId,
        sealChannelMetadataV2({
          channel: channelId,
          epoch: held.epoch,
          key: hexToBytes(held.key),
          fields: { ...content, creator: this.pubkey },
        }),
      );
    } else await this.publishEdition(VSK.CHANNEL, channelId, JSON.stringify(content));
    if (!isPrivate && options.category && this.opts.state().everyone) {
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
    const ch = this.opts.state().channels.find((c) => c.channel_id === channelId);
    if (!ch) return;
    const prior = this.selectedHead(channelId);
    const descriptor = prior && parseChannelMetadataV2(
      { vsk: prior.vsk, eid: prior.eid, prevHash: prior.prevHash },
      prior.edition.rumor.content,
    );
    if (descriptor?.form === "sealed") {
      await this.publishEdition(VSK.CHANNEL, channelId, deleteSealedChannelMetadataV2(descriptor));
      return;
    }
    const { channel_id: _channel_id, ...rest } = ch;
    await this.publishEdition(VSK.CHANNEL, channelId, JSON.stringify({ ...rest, deleted: true }));
  }

  /** Patch current channel presentation without exposing private metadata. */
  async editChannel(
    channelId: string,
    changes: { name?: string; category?: string; position?: string; topic?: string; view?: string },
  ): Promise<void> {
    const state = this.opts.state();
    const current = state.channels.find((channel) => channel.channel_id === channelId);
    const head = this.selectedHead(channelId);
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
      const held = this.material.channels.find((key) => key.id === channelId);
      if (!held) throw new Error("missing private channel key");
      const {
        channel_id: _id,
        private: _private,
        deleted: _deleted,
        sealedEpoch: _epoch,
        metadataReadable: _readable,
        ...fields
      } = current;
      await this.publishGuardedEdition(
        VSK.CHANNEL,
        channelId,
        sealChannelMetadataV2({
          channel: channelId,
          epoch: held.epoch,
          key: hexToBytes(held.key),
          prevHash: head.hash,
          fields: { ...fields, ...changes, name },
        }),
        false,
        guard,
      );
    } else {
      await this.publishGuardedEdition(
        VSK.CHANNEL,
        channelId,
        JSON.stringify({
          ...descriptor?.fields,
          ...changes,
          name,
          private: current.private,
        }),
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
    const modern = !!this.opts.state().everyone;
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
    await this.publishEdition(modern ? VSK.ROLE_V2 : VSK.ROLE, roleId, JSON.stringify(role));
    return roleId;
  }

  /** Patch a role in place, keeping its id. Throws if the role is unknown, since publishing
   *  a version-1 edition for it would fork the chain rather than edit it. */
  async editRole(roleId: string, patch: Partial<Omit<Role, "role_id">>): Promise<void> {
    const current = this.opts.state().roles.find((r) => r.role_id === roleId);
    if (!current) throw new Error("role not found");
    const role = { ...current, ...patch, role_id: roleId };
    assertByteCap(role.name, NAME_MAX_BYTES, "Role name");
    if (!role.name) throw new Error("Role name cannot be empty");
    if (current.rank !== undefined && typeof role.rank === "string") {
      if (role.rank > current.rank || !hasPerm(BigInt(role.permissions), BigInt(current.permissions)) || role.deleted) {
        for (const [member, ids] of this.opts.state().grants) {
          if (ids.includes(roleId)) await this.sealTenure(member);
        }
      }
      if (role.rank < current.rank) {
        // CORD-04 §3: a rank lift cannot strand a Grant signed by someone no
        // longer above the Role. Re-issue under the mover's authority first.
        const state = this.opts.state();
        for (const [member, ids] of state.grants) {
          if (!ids.includes(roleId) || member === this.material.owner) continue;
          const grant = state.controlVerification?.heads.get(grantLocator(this.communityIdBytes, member));
          const signer = grant?.edition.author;
          if (!signer || signer === this.material.owner) continue;
          const signerRank = this.standingOf(signer).rank;
          if (!signerRank || signerRank >= role.rank) await this.grantRoles(member, ids);
        }
      }
    }
    await this.publishEdition(this.opts.state().everyone ? VSK.ROLE_V2 : VSK.ROLE, roleId, JSON.stringify(role));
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
    const modern = !!this.opts.state().everyone;
    if (modern) {
      for (const [member, ids] of this.opts.state().grants) if (ids.includes(roleId)) await this.sealTenure(member);
    }
    await this.publishEdition(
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
    const eid = signalLocator(this.communityIdBytes, PAUSE_SIGNAL_ID);
    await this.publishEdition(VSK.SIGNALS, eid, JSON.stringify({ paused, ...(until !== undefined ? { until } : {}) }));
  }

  /** Replace `member`'s role set wholesale (CORD-04 §3). Split staff-result Grants deliver the
   * current held control root pairwise on every issuance, including recovery reissues.
   * Passing `[]` strips every role, which is how {@link kick} and {@link ban} revoke authority. */
  async grantRoles(member: string, roleIds: string[]): Promise<void> {
    const eid = grantLocator(this.communityIdBytes, member);
    const grant: Grant = { member, role_ids: [...new Set(roleIds)] };
    if (grant.role_ids.length > 64) throw new Error("a member can hold at most 64 Roles");
    const content = JSON.stringify(grant);
    this.assertWrite(VSK.GRANT, eid, content);
    if (
      this.opts.state().everyone && this.opts.state().grants.get(member)?.some((id) => !grant.role_ids.includes(id))
    ) {
      await this.sealTenure(member);
    }
    const state = this.opts.state();
    const roles = new Map(state.roles.map((role) => [role.role_id, role]));
    const permissions = grant.role_ids.reduce(
      (mask, id) => mask | parsePermissions(roles.get(id)!.permissions),
      state.everyone ? BigInt(state.everyone.permissions) : 0n,
    );
    const split = "control_pk" in state.material || "control_root" in state.material;
    if (member === this.material.owner || !split || !isStaffPermissionMask(permissions)) {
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
    const prepared: { content?: string } = {};
    const check = () => {
      this.assertWrite(VSK.GRANT, eid, content);
      if (
        fields.some((field, index) => this.material[field] !== material[index]) ||
        [...heads].some(([id, identity]) => {
          if (headIdentity(id) === identity) return false;
          const head = this.selectedHead(id);
          return !(id === eid && prepared.content && head?.edition.author === this.pubkey &&
            head.edition.rumor.content === prepared.content);
        })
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
    prepared.content = JSON.stringify(grant);
    await this.publishGuardedEdition(VSK.GRANT, eid, prepared.content, false, {
      check,
      expectedHead: this.selectedHead(eid)?.hash ?? null,
    });
  }

  /** Activate Roles v2 as the owner, carrying existing Roles and private-channel grants forward (CORD-04 §2). */
  async activateRolesV2(): Promise<void> {
    const state = this.opts.state();
    if (state.everyone) return;
    if (this.pubkey !== this.material.owner) throw new Error("only the owner can activate Roles v2");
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
      await this.publishEdition(VSK.ROLE_V2, role.role_id, JSON.stringify(carried), "roles-v2-migration");
      if (!role.deleted && role.scope.kind === "channel" && role.scope.channel_id) {
        const scope = role.scope.channel_id;
        const eid = aclLocator(this.communityIdBytes, scope, "role", role.role_id);
        await this.publishEdition(
          VSK.ACL,
          eid,
          JSON.stringify({
            scope,
            target: { kind: "role", id: role.role_id },
            allow: PERM.VIEW_CHANNEL.toString(),
            deny: "0",
          }),
          "roles-v2-migration",
        );
      }
    }
    await this.publishEdition(
      VSK.ROLE_V2,
      everyoneLocator(this.communityIdBytes),
      JSON.stringify({
        permissions: defaults.toString(),
        legacy,
      }),
      "roles-v2-activation",
    );
  }

  /** Replace the defaults inherited by all community members after activation. */
  async setEveryonePermissions(permissions: bigint): Promise<void> {
    const everyone = this.opts.state().everyone;
    if (!everyone) throw new Error("Roles v2 is not active");
    await this.publishEdition(
      VSK.ROLE_V2,
      everyoneLocator(this.communityIdBytes),
      JSON.stringify({
        ...everyone,
        permissions: permissions.toString(),
      }),
    );
  }

  /** Create a category shown in the channel list; its position is an optional rank key. */
  async createCategory(name: string, position?: string): Promise<string> {
    const id = bytesToHex(generateSecretKey());
    await this.editCategory(id, { name, position });
    return id;
  }

  /** Amend category presentation while retaining unknown fields. */
  async editCategory(id: string, changes: { name?: string; position?: string }): Promise<void> {
    if (!this.opts.state().everyone) throw new Error("Roles v2 is not active");
    const prior = this.opts.state().categories?.find((category) => category.id === id);
    const name = changes.name ?? prior?.name ?? "";
    assertByteCap(name, NAME_MAX_BYTES, "Category name");
    if (!name || (changes.position !== undefined && !isRankKey(changes.position))) {
      throw new Error("invalid Category name or position");
    }
    await this.publishEdition(VSK.CATEGORY, id, JSON.stringify({ ...prior?.fields, ...changes, name }));
  }

  /** Delete a category without changing its channel permission overwrites. */
  deleteCategory(id: string): Promise<void> {
    return this.publishEdition(VSK.CATEGORY, id, '{"deleted":true}');
  }

  /** Update a channel or category's overwrite; zero masks clear the rule. */
  async setChannelOverwrite(scope: string, target: ChannelOverwriteTarget, allow: bigint, deny: bigint): Promise<void> {
    const state = this.opts.state();
    if (!state.everyone || !/^[a-f0-9]{64}$/.test(scope)) throw new Error("unknown Roles v2 scope");
    if (((allow | deny) & ~CHANNEL_OVERWRITE_MASK) !== 0n) throw new Error("invalid channel overwrite permission");
    const id = target.kind === "everyone" ? everyoneLocator(this.communityIdBytes) : target.id;
    if (
      !/^[a-f0-9]{64}$/.test(id) || (target.kind === "member" && (id === this.material.owner || state.banlist.has(id)))
    ) {
      throw new Error("invalid channel overwrite target");
    }
    const existing = state.channelOverwrites?.get(scope)?.find((rule) =>
      rule.target.kind === target.kind &&
      (rule.target.kind === "everyone" || (target.kind !== "everyone" && rule.target.id === target.id))
    );
    const targetStanding = target.kind === "member"
      ? this.standingOf(id).rank
      : target.kind === "role"
      ? state.roles.find((role) => role.role_id === id && !role.deleted)?.rank
      : undefined;
    if (target.kind === "role" && targetStanding === undefined) throw new Error("unknown overwrite Role");
    if (
      this.pubkey !== this.material.owner && !hasPerm(
        this.permissionsAbove(targetStanding ?? 0xffffffff),
        PERM.MANAGE_ROLES | allow | deny | (existing?.allow ?? 0n) | (existing?.deny ?? 0n),
      )
    ) throw new Error("missing downward channel overwrite authority");
    for (const channel of state.channels) {
      if (
        channel.private && (state.channelSync?.get(channel.channel_id) ?? channel.channel_id) === scope &&
        !this.material.channels.some(({ id }) => id === channel.channel_id)
      ) {
        throw new Error("cannot change permissions for a private channel without its key");
      }
    }
    await this.publishEdition(
      VSK.ACL,
      aclLocator(this.communityIdBytes, scope, target.kind, id),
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
    const state = this.opts.state();
    const current = state.channels.find((entry) => entry.channel_id === channel);
    if (!state.everyone || !current || (category !== undefined && !/^[a-f0-9]{64}$/.test(category))) {
      throw new Error("unknown Roles v2 channel or category");
    }
    if (current.private && !this.material.channels.some(({ id }) => id === channel)) {
      throw new Error("cannot change permissions for a private channel without its key");
    }
    for (const scope of new Set([channel, category, state.channelSync?.get(channel)])) {
      if (!scope) continue;
      if (state.suspendedChannelPolicy?.has(scope)) throw new Error("channel policy is unsettled");
      for (const rule of state.channelOverwrites?.get(scope) ?? []) {
        if (this.pubkey === this.material.owner || (rule.allow | rule.deny) === 0n) continue;
        const target = rule.target;
        const rank = target.kind === "member"
          ? this.standingOf(target.id).rank
          : target.kind === "role"
          ? state.roles.find((role) => role.role_id === target.id)?.rank
          : undefined;
        if (!hasPerm(this.permissionsAbove(rank ?? 0xffffffff), PERM.MANAGE_ROLES | rule.allow | rule.deny)) {
          throw new Error("missing downward authority for a synchronized scope");
        }
      }
    }
    await this.publishEdition(
      VSK.CHANNEL_SYNC,
      syncLocator(this.communityIdBytes, channel),
      JSON.stringify({
        channel,
        sync: category,
      }),
    );
  }

  /** Preserve a reduced member's already signed decisions before changing their standing (CORD-04 §9). */
  async sealTenure(member: string, removal = false): Promise<void> {
    const state = this.opts.state();
    if (!state.everyone || member === state.material.owner) return;
    const verification = state.controlVerification;
    if (!verification || verification.incomplete || verification.suspended.size) {
      if (removal) return;
      throw new Error("sealing Tenure requires a settled Control fold");
    }
    const standing = this.standingOf(member);
    if (!standing.rank) return;
    const roles = new Set(standing.roleIds);
    const verified = [...verification.heads.values()];
    const witnessed = new Set(verified.flatMap((head) => [head.hash, head.prevHash]));
    const ids = verified.filter((head) => {
      if (
        head.edition.author !== member ||
        !head.edition.rumor.tags.some(([tag, value]) => tag === "eh" && value === "2")
      ) return false;
      if (head.vsk !== VSK.TENURE) return true;
      const body = parseRosterJson(head.edition.rumor.content) as Record<string, unknown>;
      return readTenureEntries(body.sealed)?.every((entry) => entry.heads.every((hash) => witnessed.has(hash))) ===
        true;
    }).sort((a, b) =>
      Number(b.vsk <= VSK.BANLIST || b.vsk === VSK.ROLE_V2 || b.vsk === VSK.TENURE) -
        Number(a.vsk <= VSK.BANLIST || a.vsk === VSK.ROLE_V2 || a.vsk === VSK.TENURE) || a.eid.localeCompare(b.eid)
    );
    if (!ids.length) return;
    let permissions = state.roles.reduce(
      (bits, role) => roles.has(role.role_id) && !role.deleted ? bits | BigInt(role.permissions) : bits,
      0n,
    );
    if (this.pubkey !== this.material.owner) {
      const supported = this.permissionsAbove(standing.rank);
      if (!hasPerm(supported, PERM.MANAGE_ROLES) || !hasPerm(supported, permissions)) {
        if (!removal) throw new Error("cannot seal the standing being reduced");
        if (!hasPerm(supported, PERM.MANAGE_ROLES)) return;
        permissions &= supported;
      }
    }
    if (!removal && ids.length > 512) throw new Error("too many signed heads to seal this reduction");
    const eid = tenureLocator(this.communityIdBytes, member, this.pubkey);
    const current = this.selectedHead(eid);
    const old = current
      ? (JSON.parse(current.edition.rumor.content) as {
        sealed: { rank: string; permissions: string; heads: string[] }[];
      }).sealed
      : [];
    const retained = ids.slice(0, 512).map((head) => head.hash);
    if (
      old.some((entry) =>
        entry.rank === standing.rank && hasPerm(BigInt(entry.permissions), permissions) &&
        retained.every((hash) => entry.heads.includes(hash))
      )
    ) return;
    const stillHeads = new Set(retained);
    const sealed = old.flatMap((entry) => {
      const heads = entry.heads.filter((hash) => stillHeads.has(hash));
      return heads.length ? [{ ...entry, heads }] : [];
    });
    sealed.push({ rank: standing.rank, permissions: permissions.toString(), heads: retained });
    await this.publishEdition(VSK.TENURE, eid, JSON.stringify({ member, sealed }), "roles-v2-tenure");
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

  /** Strip a member's roles and publish the Kick. */
  async kick(member: string): Promise<void> {
    // CORD-04 §4: permission alone is not enough; the actor must outrank the target.
    if (!refoundAuthority(this.opts.state(), PERM.KICK, member)(this.pubkey)) {
      throw new Error(`cannot kick ${member} — you do not outrank them or lack KICK`);
    }
    await this.grantRoles(member, []);
    await this.opts.publishGuestbook(await KickFactory.create(member, await this.vacFor(this.pubkey)));
  }

  /** Shut the community down. Owner only, and irreversible. */
  async dissolve(): Promise<void> {
    if (this.pubkey !== this.material.owner) throw new Error("only the owner can dissolve");
    await this.opts.publishDissolution(await DissolutionFactory.create(this.material.community_id));
  }

  /** Resolve a member's effective rank and permissions from the owner-rooted role and grant chain. */
  standingOf(member: string): Standing {
    const state = this.opts.state();
    if (member === state.material.owner) return resolveStanding(member, state.material.owner, new Map(), state.grants);
    const verification = state.controlVerification;
    const eid = grantLocator(this.communityIdBytes, member);
    const supported = verification?.communityId === state.material.community_id && !state.banlist.has(member) &&
      !verification.suspended.has(eid) && (state.everyone || verification.heads.get(eid)?.vsk === VSK.GRANT);
    const roles = new Map<string, Role>(
      state.roles.filter((r) =>
        verification?.heads.get(r.role_id)?.vsk === (state.everyone ? VSK.ROLE_V2 : VSK.ROLE) &&
        !verification.suspended.has(r.role_id)
      ).map((r) => [r.role_id, r]),
    );
    return resolveStanding(
      member,
      state.material.owner,
      roles,
      supported ? state.grants : new Map(),
      supported && state.everyone ? BigInt(state.everyone.permissions) : 0n,
    );
  }

  /** Whether the logged-in user holds `perm` (and outranks `targetPosition`). */
  canDo(perm: bigint, targetPosition: number | string = 0xffffffff): boolean {
    if (this.opts.state().dissolved) return false;
    return this.hasPerm(this.pubkey, perm, targetPosition);
  }

  /** Whether `member` holds `perm`, optionally against the supplied rank or position. */
  hasPerm(member: string, perm: bigint, targetPosition: number | string = 0xffffffff): boolean {
    const standing = this.standingOf(member);
    if (!standing.isOwner) {
      const state = this.opts.state();
      const eid = grantLocator(this.communityIdBytes, member);
      const head = state.controlVerification?.heads.get(eid);
      if (state.everyone) {
        if (!refoundAuthority(state, perm)(member)) return false;
      } else if (!head || !vacVerifier(state, perm)(member, [eid, String(head.version), head.hash])) return false;
    }
    if (targetPosition === 0xffffffff) return hasPerm(standing.permissions, perm);
    return canActOn(standing, {
      permissions: 0n,
      position: typeof targetPosition === "number" ? targetPosition : 0xffffffff,
      rank: typeof targetPosition === "string" ? targetPosition : undefined,
      isOwner: false,
      roleIds: [],
    }, perm);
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
}

/** The aggregate community-management API, reached as `community.admin`. */
export class ConcordCommunityAdmin extends ControlAdministration {
  /** Invite-link management, also reachable as `community.admin.invites`. */
  readonly invites: ConcordCommunityAdminInvites;
  private readonly actions: FeatureAdministration;

  constructor({ actions, ...control }: ConcordCommunityAdminOptions) {
    super(control);
    this.actions = actions;
    this.invites = new ConcordCommunityAdminInvites(this);
  }

  /** Convert a Roles v2 channel between public and private without changing its identity. */
  setChannelPrivacy(channelId: string, makePrivate: boolean): Promise<void> {
    return this.actions.setChannelPrivacy(channelId, makePrivate);
  }

  /**
   * Ban several members in one Banlist edition (CORD-04 §§4, 6): validated first, then one edition, the role strips
   * and, with `refound: true`, one shared Refounding. Needs `BAN`, `MANAGE_ROLES` and strict rank over every target;
   * waits for a relay acknowledgment; serialized and rate-limited per community. A ban alone does not remove read
   * access, a Refounding does.
   */
  banMembers(members: string[], options?: BanMembersOptions): Promise<BanMembersResult> {
    return this.actions.banMembers(members, options);
  }

  /** Ban one member: {@link banMembers} without a Refounding. Rejects with an outrank or `BAN` error otherwise. */
  ban(member: string): Promise<void> {
    return this.actions.ban(member);
  }

  /**
   * Lift a ban. Needs `BAN` and strict rank over the member (the owner can unban anyone), else rejects with
   * `BanlistWriteBlockedError`. Waits for a relay acknowledgment; roles stripped by a ban are not restored.
   */
  unban(member: string): Promise<void> {
    return this.actions.unban(member);
  }

  /** Mint a public invite link and register it (CORD-05 §5). */
  createInvite(options: CreateInviteOptions): Promise<ConcordInviteLink> {
    return this.actions.createInvite(options);
  }

  /** Retire a public invite link (bundle tombstone + registry removal). */
  revokeInvite(invite: ConcordInviteLink): Promise<ConcordInviteLink> {
    return this.actions.revokeInvite(invite);
  }

  /** Hand a member the current key for one or more private channels we hold (CORD-05 §6). */
  grantChannelAccess(channels: string | string[], member: string): Promise<void> {
    return this.actions.grantChannelAccess(channels, member);
  }

  /** Rotate a private channel's key to sever the excluded members (CORD-06). */
  rotateChannel(channelId: string, opts: { keep: string[]; exclude?: string[] }): Promise<void> {
    return this.actions.rotateChannel(channelId, opts);
  }

  /** Rotate the community root — the enforcement step behind a ban (CORD-06). */
  refound(opts: {
    keep: string[];
    exclude?: string[];
    channelRekeys?: Array<{ channelId: string; keep: string[] }>;
  }): Promise<RefoundingResult> {
    return this.actions.refound(opts);
  }

  /**
   * Remove the stored Refounding only when `refound()` refuses to finish it (CORD-06 §3); resolves whether one was
   * removed.
   */
  discardPendingRefounding(): Promise<boolean> {
    return this.actions.discardPendingRefounding();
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
