// CORD-04 §§1–5: the Control write-path authority checks — selected verified heads, owner-rooted standing, the
// supporting-rank rule and the per-document permission and strict target-rank checks a Control edition must pass
// before it is authored. Pure over a folded state snapshot: no client state, network or clock reads.

import { hexToBytes } from "@noble/hashes/utils.js";

import { stateTargetSupportReady } from "./authority-support.ts";
import { parseCategory } from "./categories.ts";
import {
  authorizeChannelOverwrite,
  type ChannelAuthorityEvidence,
  type ChannelAuthorityRoster,
  parseChannelOverwrite,
} from "./channel-permissions.ts";
import { type ChannelSyncEdition, judgeChannelSync, parseChannelSync } from "./channel-sync.ts";
import { editionBinding, everyoneLocator, grantLocator, tenureLocator, writersLocator } from "./crypto.ts";
import { offsetEditionVersion } from "./edition-version.ts";
import { readEditionWire } from "./edition-wire.ts";
import {
  canActOn,
  compareRanks,
  hasPerm,
  parsePermissions,
  refoundAuthority,
  resolveStanding,
  type Standing,
  vacVerifier,
} from "./permissions.ts";
import { parseRosterJson, readEveryoneRole, readRankedRole, readRosterId, readTenureEntries } from "./roles-v2.ts";
import { buildWritersAppend } from "./writers.ts";
import { type CommunityState, type JoinMaterial, PERM, type Role, type VerifiedControlHead, VSK } from "../types.ts";

/** The authority snapshot a Control write is checked against. */
export interface ControlWriteView {
  /** The community's folded state. */
  state: CommunityState;
  /** The material whose community id addresses entity locators; may be newer than `state.material`. */
  material: JoinMaterial;
  /** The acting user's hex pubkey. */
  actor: string;
}

/**
 * The selected verified head for `eid`, validated against same-community, unsuspended verification.
 *
 * @param state The folded state.
 * @param eid The entity id.
 * @returns The verified head, or `undefined` when the entity has none.
 * @throws When the entity is suspended or its selected head is not the verified one.
 */
export function selectedControlHead(state: CommunityState, eid: string): VerifiedControlHead | undefined {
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

/** Shared active-Roster candidate selection; keep display Roles out of authority when their support is suspended. */
function verifiedRoleCandidates(state: CommunityState): Role[] {
  const verification = state.controlVerification;
  return state.roles.filter((role) =>
    verification?.heads.get(role.role_id)?.vsk === (state.everyone ? VSK.ROLE_V2 : VSK.ROLE) &&
    !verification.suspended.has(role.role_id)
  );
}

/**
 * Currently standing, nondeleted Roles from a verified folded snapshot (CORD-04 §§1–2, §8).
 *
 * Unlike display `roles$`, this excludes suspended Roles and mismatched or missing selected-head evidence.
 * Uses the active legacy or Roles v2 Roster without resolving new authority or changing the snapshot.
 * Missing or foreign-community verification returns no Roles.
 */
export function standingRoles(state: CommunityState): Role[] {
  const verification = state.controlVerification;
  if (!verification || verification.communityId !== state.material.community_id) return [];
  return verifiedRoleCandidates(state).filter((role) => {
    if (role.deleted) return false;
    try {
      return selectedControlHead(state, role.role_id) !== undefined;
    } catch {
      return false;
    }
  });
}

/**
 * A member's effective rank and permissions from the owner-rooted role and grant chain.
 *
 * @param view The authority snapshot.
 * @param member The member's hex pubkey.
 * @returns The member's standing.
 */
export function controlStanding(view: ControlWriteView, member: string): Standing {
  const state = view.state;
  if (member === state.material.owner) return resolveStanding(member, state.material.owner, new Map(), state.grants);
  const verification = state.controlVerification;
  const eid = grantLocator(hexToBytes(view.material.community_id), member);
  const supported = verification?.communityId === state.material.community_id && !state.banlist.has(member) &&
    !verification.suspended.has(eid) && (state.everyone || verification.heads.get(eid)?.vsk === VSK.GRANT);
  const roles = new Map<string, Role>(verifiedRoleCandidates(state).map((role) => [role.role_id, role]));
  return resolveStanding(
    member,
    state.material.owner,
    roles,
    supported ? state.grants : new Map(),
    supported && state.everyone ? BigInt(state.everyone.permissions) : 0n,
  );
}

/**
 * Whether `member` holds `perm` under current verified authority, optionally against a target rank or position.
 *
 * @param view The authority snapshot.
 * @param member The member's hex pubkey.
 * @param perm The required permission bits.
 * @param targetPosition The target's rank or legacy position; `0xffffffff` checks the permission alone.
 * @returns Whether the member may act.
 */
export function controlMemberHasPerm(
  view: ControlWriteView,
  member: string,
  perm: bigint,
  targetPosition: number | string = 0xffffffff,
): boolean {
  const standing = controlStanding(view, member);
  if (!standing.isOwner) {
    const state = view.state;
    const eid = grantLocator(hexToBytes(view.material.community_id), member);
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

/**
 * Whether the actor holds `perm` (and outranks `targetPosition`) in an undissolved community.
 *
 * @param view The authority snapshot.
 * @param perm The required permission bits.
 * @param targetPosition The target's rank or legacy position; `0xffffffff` checks the permission alone.
 * @returns Whether the actor may act.
 */
export function controlCanDo(
  view: ControlWriteView,
  perm: bigint,
  targetPosition: number | string = 0xffffffff,
): boolean {
  if (view.state.dissolved) return false;
  return controlMemberHasPerm(view, view.actor, perm, targetPosition);
}

/**
 * The permission bits the actor's Roles ranked strictly above `target` confer (the supporting-rank rule, CORD-04 §2).
 *
 * @param view The authority snapshot.
 * @param target The rank or legacy position to compare against.
 * @returns The supported permission bits.
 */
export function controlPermissionsAbove(view: ControlWriteView, target: number | string): bigint {
  const state = view.state;
  const ids = new Set(controlStanding(view, view.actor).roleIds);
  return state.roles.reduce(
    (bits, role) =>
      !role.deleted && ids.has(role.role_id) && role.rank !== undefined && compareRanks(role.rank, target) < 0 &&
        !state.controlVerification?.suspended.has(role.role_id)
        ? bits | parsePermissions(role.permissions)
        : bits,
    0n,
  );
}

/**
 * Check current permissions, strict target rank and the selected entity before writing a Control edition.
 *
 * @param view The authority snapshot.
 * @param vsk The edition's document kind.
 * @param eid The entity id.
 * @param content The edition's JSON content.
 * @param nowMs The current time in Unix milliseconds, used to rebuild a Writers ledger append.
 * @throws When the actor may not author this edition.
 */
export function assertControlWrite(
  view: ControlWriteView,
  vsk: number,
  eid: string,
  content: string,
  nowMs: number,
): void {
  // CORD-04 §§2–5: write-path checks consume the shared current citation
  // predicate and rank math, never reconstruct authority from raw rumors.
  const communityIdBytes = hexToBytes(view.material.community_id);
  if (view.state.dissolved) throw new Error("community dissolved");
  const head = selectedControlHead(view.state, eid);
  if (head && head.vsk !== vsk && !(head.vsk === VSK.ROLE && vsk === VSK.ROLE_V2)) {
    throw new Error("entity type does not match verified head");
  }
  const state = view.state;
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
  } else if (!controlCanDo(view, required)) throw new Error("missing current permission or verified authority");
  const actor = controlStanding(view, view.actor);
  const actorRank = actor.rank ?? actor.position;
  const roleRank = (role?: Role): number | string => role?.rank ?? role?.position ?? 0xffffffff;
  const schema = { vsk, eid, marked: true };
  if (vsk === VSK.CATEGORY && (!modern || !parseCategory(schema, content))) throw new Error("invalid Category");
  if (vsk === VSK.WRITERS) {
    if (!modern) throw new Error("Roles v2 is not active");
    const body = JSON.parse(content) as { channel?: string; ledger?: Record<string, unknown>[] };
    const channel = readRosterId(body.channel);
    const entry = body.ledger?.at(-1);
    if (!channel || !entry || writersLocator(communityIdBytes, channel) !== eid) {
      throw new Error("invalid Writers ledger");
    }
    const prior = state.controlVerification?.writerLedgers?.get(channel)?.head;
    const expected = buildWritersAppend(view.material.community_id, channel, view.actor, nowMs, entry, prior);
    if (expected.content !== content) throw new Error("Writers ledger must append to its current head");
  }
  if (vsk === VSK.TENURE) {
    const body = parseRosterJson(content) as Record<string, unknown>;
    const member = readRosterId(body.member);
    const entries = readTenureEntries(body.sealed);
    if (
      !modern || !member || member === view.actor || member === view.material.owner || !entries ||
      eid !== tenureLocator(communityIdBytes, member, view.actor)
    ) throw new Error("invalid Tenure");
    const seen = new Set([...state.controlVerification?.heads.values() ?? []].flatMap((head) => [
      head.hash,
      head.prevHash,
    ]));
    for (const entry of entries) {
      if (
        entry.heads.some((hash) => !seen.has(hash)) ||
        (!actor.isOwner && !hasPerm(controlPermissionsAbove(view, entry.rank), PERM.MANAGE_ROLES | entry.permissions))
      ) throw new Error("cannot seal unverified decisions or unsupported Tenure permissions");
    }
  }
  if (vsk === VSK.ACL || vsk === VSK.CHANNEL_SYNC) {
    const roster: ChannelAuthorityRoster = {
      owner: view.material.owner,
      banned: state.banlist,
      roleRank: (id) =>
        state.controlVerification?.suspended.has(id)
          ? undefined
          : state.roles.find((role) => role.role_id === id && !role.deleted)?.rank,
      memberRank: (id) => stateTargetSupportReady(state, id) ? controlStanding(view, id).rank ?? null : undefined,
    };
    const evidence: ChannelAuthorityEvidence = {
      signer: view.actor,
      hash: "",
      roles: state.roles.flatMap((role) =>
        actor.roleIds.includes(role.role_id) && role.rank && !role.deleted &&
          !state.controlVerification?.suspended.has(role.role_id)
          ? [{ rank: role.rank, permissions: BigInt(role.permissions) }]
          : []
      ),
    };
    if (vsk === VSK.ACL) {
      const overwrite = parseChannelOverwrite(schema, content, communityIdBytes);
      const stagedOwner = actor.isOwner && !modern && overwrite?.target.kind === "role" &&
        state.roles.some((role) => role.role_id === (overwrite.target as { id: string }).id && !role.deleted);
      if (!overwrite || (!stagedOwner && !authorizeChannelOverwrite(overwrite, evidence, roster))) {
        throw new Error("cannot author this Channel overwrite");
      }
    } else {
      const document = parseChannelSync(schema, content, communityIdBytes);
      if (!modern || !document) throw new Error("invalid Channel sync");
      const currentEdition = head && readEditionWire(head.edition, editionBinding(communityIdBytes));
      const currentDocument = currentEdition && parseChannelSync(
        currentEdition,
        head!.edition.rumor.content,
        communityIdBytes,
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
    if (vsk === VSK.ROLE_V2 && eid === everyoneLocator(communityIdBytes)) {
      const everyone = readEveryoneRole(JSON.parse(content));
      if (!everyone) throw new Error("invalid @everyone document");
      if (
        !actor.isOwner && (!modern || !hasPerm(controlPermissionsAbove(view, 0xffffffff), BigInt(everyone.permissions)))
      ) {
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
      if (!hasPerm(controlPermissionsAbove(view, target), PERM.MANAGE_ROLES | BigInt(role.permissions ?? "0"))) {
        throw new Error("cannot carry Role permissions above the supporting rank");
      }
    }
  } else if (vsk === VSK.GRANT) {
    const grant = JSON.parse(content) as { member: string; role_ids: string[] };
    if (eid !== grantLocator(communityIdBytes, grant.member)) throw new Error("Grant coordinate mismatch");
    // Armada refuses every Grant a non-owner signs for themselves, so stepping down is not writable here.
    if (grant.member === view.actor && !actor.isOwner) throw new Error("cannot edit your own Grant");
    if (
      (grant.member === view.material.owner && (!modern || !actor.isOwner)) ||
      (!actor.isOwner && !stateTargetSupportReady(view.state, grant.member) ||
        (!actor.isOwner && !canActOn(actor, controlStanding(view, grant.member), PERM.MANAGE_ROLES)))
    ) {
      throw new Error("cannot grant to a member you do not outrank");
    }
    let target = controlStanding(view, grant.member).rank ?? controlStanding(view, grant.member).position;
    for (const id of grant.role_ids) {
      const role = view.state.roles.find((r) => r.role_id === id);
      if (
        !role || role.deleted || selectedControlHead(view.state, id)?.vsk !== (modern ? VSK.ROLE_V2 : VSK.ROLE) ||
        (!actor.isOwner && compareRanks(roleRank(role), actorRank) <= 0)
      ) throw new Error("cannot grant an unsupported or senior Role");
      if (compareRanks(roleRank(role), target) < 0) target = roleRank(role);
    }
    if (modern && !actor.isOwner && !hasPerm(controlPermissionsAbove(view, target), PERM.MANAGE_ROLES)) {
      throw new Error("cannot grant with permission from a lower Role");
    }
  } else if (vsk === VSK.BANLIST) {
    const members = JSON.parse(content) as string[];
    for (const member of members) {
      if (view.state.banlist.has(member)) continue;
      if (
        member === view.material.owner || (!actor.isOwner && !stateTargetSupportReady(view.state, member)) ||
        !canActOn(actor, controlStanding(view, member), PERM.BAN)
      ) {
        throw new Error("cannot ban a member you do not outrank");
      }
    }
  }
}
