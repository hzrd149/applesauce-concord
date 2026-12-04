// The Control edition writer: authority rechecks and guarded, chained publication of Control editions. Services that
// write Control documents (pins, banlist, writer ledgers, channel administration) take this port; the public admin
// facade composes it rather than being it.

import { type CommunityClock, foldAt, wallClock } from "../runtime/clock.ts";
import { hexToBytes } from "@noble/hashes/utils.js";

import { EditionFactory } from "../../factories/control.ts";
import { getEventHash } from "../../helpers/crypto-provider.ts";
import { everyoneLocator, grantLocator, tenureLocator } from "../../helpers/crypto.ts";
import { foldControl } from "../../helpers/control.ts";
import {
  assertControlWrite,
  controlCanDo,
  controlMemberHasPerm,
  controlPermissionsAbove,
  controlStanding,
  type ControlWriteView,
  selectedControlHead,
} from "../../helpers/control-write.ts";
import { computeEditionHash } from "../../helpers/editions.ts";
import { communityChannelPermissions, hasPerm, type Standing, vacVerifier } from "../../helpers/permissions.ts";
import { parseRosterJson, readRankedRole, readTenureEntries } from "../../helpers/roles-v2.ts";
import { offsetEditionVersion } from "../../helpers/edition-version.ts";
import type { EditionVersion } from "../../types.ts";
import {
  type CommunityState,
  type Grant,
  type JoinMaterial,
  PERM,
  type RumorTemplate,
  type VerifiedControlHead,
  VSK,
} from "../../types.ts";
// Type-only: erased at runtime, so this doesn't create an import cycle with the
// community module that constructs us.
import { INVITE_REGISTRY_UNREGISTER_STAGE } from "../invites/revocation.ts";
import { type ConcordWriteOptions, WriteOperation } from "../runtime/write-operation.ts";

/** Entities that never decide a Role, Grant, ban or overwrite, so a gap in one can't change a policy preview. */
const POLICY_NEUTRAL: ReadonlySet<number> = new Set([VSK.METADATA, VSK.INVITE_REGISTRY, VSK.PINS, VSK.SIGNALS]);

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
  publish: (rumor: RumorTemplate, assertCurrent?: () => void, operation?: WriteOperation) => Promise<string>;
  /** Publish a control rumor only after at least one relay acknowledges it. `stage` labels a
   *  failure (`RequiredPublishError.stage`); it defaults to the invite registry unregister stage. */
  publishRequired?: (
    rumor: RumorTemplate,
    assertCurrent?: () => void,
    stage?: string,
    operation?: WriteOperation,
  ) => Promise<string>;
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
    return selectedControlHead(this.opts.state(), eid);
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

  /** Check current permissions, strict target rank and the selected entity before writing (CORD-04 §§2–5). */
  assertWrite(vsk: number, eid: string, content: string): void {
    this.opts.assertActive?.();
    assertControlWrite(this.view(), vsk, eid, content, this.now());
  }

  /** The permission bits our Roles ranked strictly above `target` confer (the supporting-rank rule, CORD-04 §2). */
  permissionsAbove(target: number | string): bigint {
    return controlPermissionsAbove(this.view(), target);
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
    options?: ConcordWriteOptions,
  ): Promise<void> {
    await this.publishGuardedEdition(vsk, eid, content, required, guard, options);
  }

  /** Carry an optional issuance snapshot check and head guard across every asynchronous draft boundary. */
  async publishGuardedEdition(
    vsk: number,
    eid: string,
    content: string,
    required: boolean | string = false,
    guard: EditionGuard = {},
    options?: ConcordWriteOptions,
  ): Promise<void> {
    const operation = WriteOperation.from(options);
    operation.check();
    this.assertWrite(vsk, eid, content);
    if (this.opts.state().everyone) await this.prepareReduction(vsk, eid, content, operation);
    // Unset until the edition is built; then the hash of this call's own edition, which becomes the head once
    // the optimistic local echo is folded and must not read as a moved head.
    const own: { hash?: string } = {};
    const assertCurrent = () => {
      operation.check();
      guard.check?.();
      if (guard.expectedHead === undefined) return;
      const current = this.opts.state().controlVerification?.heads.get(eid)?.hash ?? null;
      if (current !== guard.expectedHead && current !== own.hash) {
        throw guard.headChanged?.() ?? new Error("edition head changed since it was read");
      }
    };
    assertCurrent();
    const latest = await operation.wait(this.latestEdition(eid));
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
    const vac = noCitation ? undefined : await operation.wait(
      this.vacFor(this.pubkey).catch((error: unknown) => {
        if (!mayOmit) throw error;
        return undefined;
      }),
    );
    assertCurrent();
    this.assertWrite(vsk, eid, content);
    const marked = !!this.opts.state().everyone || vsk >= VSK.ROLE_V2;
    const communityId = marked ? this.material.community_id : undefined;
    const draft = await EditionFactory.create({ vsk, eid, version, prevHash: prior?.hash, content, vac, communityId });
    const rumor = vsk === VSK.WRITERS
      ? {
        ...draft,
        created_at: Math.floor(
          Math.max(this.now(), (JSON.parse(content) as { ledger: { at: number }[] }).ledger.at(-1)!.at) / 1000,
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
      // CORD-04 §1 fails closed per entity: only a suspended entity that can bear on permissions blocks a policy write.
      const blocking = [...verification?.suspended ?? []].some((id) => {
        const suspendedVsk = verification!.heads.get(id)?.vsk;
        return suspendedVsk === undefined || !POLICY_NEUTRAL.has(suspendedVsk);
      });
      if (!verification || verification.incomplete || blocking) {
        throw new Error("channel policy mutation requires settled Control evidence");
      }
      const candidate = {
        ...rumor,
        pubkey: this.pubkey,
        created_at: rumor.created_at ?? Math.floor(this.now() / 1000),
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
      await this.opts.publishRequired(rumor, assertCurrent, stage, operation);
    } else {
      await this.opts.publish(rumor, assertCurrent, operation);
    }
    if (affectsPolicy || (state.everyone && vsk === VSK.CHANNEL)) await this.opts.reconcileAccess?.(state);
  }

  private async prepareReduction(vsk: number, eid: string, content: string, operation: WriteOperation): Promise<void> {
    const state = this.opts.state();
    if (vsk === VSK.GRANT) {
      const grant = JSON.parse(content) as Grant;
      if (state.grants.get(grant.member)?.some((id) => !grant.role_ids.includes(id))) {
        await this.sealTenure(grant.member, state.banlist.has(grant.member), operation);
      }
    } else if (vsk === VSK.ROLE_V2 && eid !== everyoneLocator(this.communityIdBytes)) {
      const before = state.roles.find((role) => role.role_id === eid);
      const after = readRankedRole(JSON.parse(content), eid);
      if (!before?.rank || !after || before.deleted) return;
      if (
        after.deleted || (after.rank && after.rank > before.rank) ||
        !hasPerm(BigInt(after.permissions), BigInt(before.permissions))
      ) {
        for (const [member, ids] of state.grants) {
          if (ids.includes(eid)) await this.sealTenure(member, false, operation);
        }
      }
    } else if (vsk === VSK.BANLIST) {
      for (const member of JSON.parse(content) as string[]) {
        if (!state.banlist.has(member)) await this.sealTenure(member, true, operation);
      }
    }
  }

  /** Preserve a reduced member's already signed decisions before changing their standing (CORD-04 §9). */
  async sealTenure(member: string, removal = false, options?: ConcordWriteOptions): Promise<void> {
    const operation = WriteOperation.from(options);
    operation.check();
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
    await this.publishEdition(VSK.TENURE, eid, JSON.stringify({ member, sealed }), "roles-v2-tenure", {}, operation);
  }

  /** Resolve a member's effective rank and permissions from the owner-rooted role and grant chain. */
  standingOf(member: string): Standing {
    return controlStanding(this.view(), member);
  }

  /** Whether the logged-in user holds `perm` (and outranks `targetPosition`). */
  canDo(perm: bigint, targetPosition: number | string = 0xffffffff): boolean {
    return controlCanDo(this.view(), perm, targetPosition);
  }

  /** Whether `member` holds `perm`, optionally against the supplied rank or position. */
  hasPerm(member: string, perm: bigint, targetPosition: number | string = 0xffffffff): boolean {
    return controlMemberHasPerm(this.view(), member, perm, targetPosition);
  }

  /** The community clock's current Unix ms: writes are judged and stamped at the time Authority folds at. */
  private now(): number {
    return (this.opts.now ?? wallClock)();
  }

  /** The authority snapshot the pure write checks read: state, the addressing material and the actor. */
  private view(): ControlWriteView {
    return { state: this.opts.state(), material: this.material, actor: this.pubkey };
  }
}
