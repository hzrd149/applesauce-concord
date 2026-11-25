// The Control edition writer: authority rechecks and guarded, chained publication of Control editions. Services that
// write Control documents (pins, banlist, writer ledgers, channel administration) take this port; the public admin
// facade composes it rather than being it.

import { type CommunityClock, foldAt } from "../runtime/clock.ts";
import { hexToBytes } from "@noble/hashes/utils.js";

import { EditionFactory } from "../../factories/control.ts";
import { getEventHash } from "applesauce-core/helpers/event";
import { everyoneLocator, grantLocator, tenureLocator } from "../../helpers/crypto.ts";
import { foldControl } from "../../helpers/control.ts";
import { computeEditionHash } from "../../helpers/editions.ts";
import {
  canActOn,
  communityChannelPermissions,
  compareRanks,
  hasPerm,
  parsePermissions,
  refoundAuthority,
  resolveStanding,
  type Standing,
  vacVerifier,
} from "../../helpers/permissions.ts";
import { readEveryoneRole, readRankedRole } from "../../helpers/roles-v2.ts";
import {
  authorizeChannelOverwrite,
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
import { stateTargetSupportReady } from "../../helpers/authority-support.ts";
import {
  type CommunityState,
  type Grant,
  type JoinMaterial,
  PERM,
  type Role,
  type RumorTemplate,
  type VerifiedControlHead,
  VSK,
} from "../../types.ts";
// Type-only: erased at runtime, so this doesn't create an import cycle with the
// community module that constructs us.
import { INVITE_REGISTRY_UNREGISTER_STAGE } from "../invites/revocation.ts";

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

/** The authority snapshot and Control Plane publication ports one {@link ControlEditionWriter} writes through. */
export interface ControlEditionWriterOptions {
  /** The community clock Control folds judge time-bounded evidence against; the wall clock when omitted. */
  now?: CommunityClock;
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
  /** Seal + wrap + publish a rumor onto the Control Plane (a plaintext seal, so a
   *  later Refounding can re-wrap the signed edition into the new epoch). When supplied,
   *  assertCurrent must run after each signer await and before registration/echo/publication. */
  publish: (rumor: RumorTemplate, assertCurrent?: () => void) => Promise<string>;
  /** Publish a control rumor only after at least one relay acknowledges it. `stage` labels a
   *  failure (`RequiredPublishError.stage`); it defaults to the invite registry unregister stage. */
  publishRequired?: (rumor: RumorTemplate, assertCurrent?: () => void, stage?: string) => Promise<string>;
  /** Reconcile access transitions after a Roles v2 policy write. */
  reconcileAccess?: (before: CommunityState) => Promise<void>;
}

/**
 * Owns Control edition preparation, authority rechecks and guarded publication (CORD-04 §§1–5), including the Tenure
 * seal a reducing write publishes first (CORD-04 §9). Does not delegate to feature services.
 */
export class ControlEditionWriter {
  /** The acting user's hex pubkey — the authority every write here is checked against. */
  readonly pubkey: string;
  private readonly opts: ControlEditionWriterOptions;

  /** @param options The authority snapshot and publication ports. */
  constructor(options: ControlEditionWriterOptions) {
    this.opts = options;
    this.pubkey = options.pubkey;
  }

  /** The community's folded state, read fresh at each call. */
  state(): CommunityState {
    return this.opts.state();
  }

  /** The community's current material, read fresh each time — a Refounding replaces it,
   *  and a cached copy would address the previous epoch. */
  get material(): JoinMaterial {
    return this.opts.material?.() ?? this.opts.state().material;
  }

  /** The community id as bytes, for the locator hashes entity coordinates derive from. */
  get communityIdBytes(): Uint8Array {
    return hexToBytes(this.material.community_id);
  }

  /** Validate the selected head against same-community, unsuspended verification. */
  selectedHead(eid: string): VerifiedControlHead | undefined {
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
  assertWrite(vsk: number, eid: string, content: string): void {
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

  /** The permission bits our Roles ranked strictly above `target` confer (the supporting-rank rule, CORD-04 §2). */
  permissionsAbove(target: number | string): bigint {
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
  async publishGuardedEdition(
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
        foldAt(this.opts.now),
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
