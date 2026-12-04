import type { ConcordCommunity } from "@applesauce/concord/client";
import { PERM, type Role } from "@applesauce/concord";
import { isRankKey, rankKeyBetween } from "@applesauce/concord/helpers";
import { filter, firstValueFrom, map, timeout } from "rxjs";
import { CliError } from "../../rpc/errors.ts";
import type { CategoryDto, RoleDto } from "../../rpc/types.ts";
import { roleDto } from "../dto.ts";
import type { Handlers } from "../main.ts";
import { pick, resolveCommunity } from "../resolve.ts";
import { current, type SessionAccess } from "../session.ts";
import { liveCategories } from "./channel.ts";
import { whenAuthoritative } from "./community.ts";

/** Where a Role goes in the ranking: an explicit rank key, or just above or below another Role. */
export interface RankPlacement {
  rank?: string;
  above?: string;
  below?: string;
}

/**
 * Pick a Roles v2 rank key (CORD-04 §3: a smaller key ranks higher). `ranks` are the other live Roles' keys; `above`
 * and `below` name one of them. With no placement the Role goes below every other, the least privileged spot.
 */
export function placeRank(ranks: readonly string[], placement: RankPlacement): string {
  if (placement.rank !== undefined) {
    if (!isRankKey(placement.rank)) {
      throw new CliError("BAD_REQUEST", `Not a rank key: ${placement.rank}`, "Rank keys are 1-32 letters or digits.");
    }
    return placement.rank;
  }
  const sorted = [...new Set(ranks)].sort((a, b) => a < b ? -1 : a > b ? 1 : 0);
  const at = (key: string) => {
    const i = sorted.indexOf(key);
    if (i === -1) throw new CliError("NOT_FOUND", `No live role has rank ${key}`);
    return i;
  };
  if (placement.above !== undefined) {
    const i = at(placement.above);
    return rankKeyBetween(sorted[i - 1], sorted[i]);
  }
  if (placement.below !== undefined) {
    const i = at(placement.below);
    return rankKeyBetween(sorted[i], sorted[i + 1]);
  }
  return rankKeyBetween(sorted.at(-1), undefined);
}

const PERM_NAMES = Object.keys(PERM) as (keyof typeof PERM)[];

/** Parse permission names (comma or space separated, any case) into a mask. */
export function parsePermissionNames(names: readonly string[]): bigint {
  let mask = 0n;
  for (const name of names.flatMap((n) => n.split(/[\s,]+/)).filter(Boolean)) {
    const key = name.toUpperCase() as keyof typeof PERM;
    if (!(key in PERM)) {
      throw new CliError("BAD_REQUEST", `Unknown permission: ${name}`, `Known: ${PERM_NAMES.join(" ")}`);
    }
    mask |= PERM[key];
  }
  return mask;
}

/** Role and Category management (needs MANAGE_ROLES or MANAGE_CHANNELS). */
export function roleHandlers(session: SessionAccess): Handlers {
  const liveRoles = async (community: ConcordCommunity) =>
    (await current(community.roles$, [])).filter((r) => !r.deleted);
  const findRole = async (community: ConcordCommunity, ref: string): Promise<Role> => {
    const roles = await liveRoles(community);
    const found = pick(roles.map((role) => ({ id: role.role_id, name: role.name, role })), ref, "role");
    if (!found) throw new CliError("NOT_FOUND", `No role matches "${ref}"`, "List them with `concord role list`.");
    return found.role;
  };
  const findCategory = async (community: ConcordCommunity, ref: string) => {
    const categories = await liveCategories(community);
    const found = pick(categories.map((c) => ({ id: c.id, name: c.name })), ref, "category");
    if (!found) {
      throw new CliError("NOT_FOUND", `No category matches "${ref}"`, "List them with `concord category list`.");
    }
    return found.id;
  };
  /** The rank for a Roles v2 community, or a numeric position for a legacy one. */
  const position = async (community: ConcordCommunity, placement: RankPlacement, except?: string) => {
    const others = (await liveRoles(community)).filter((r) => r.role_id !== except);
    if (community.state$.value.everyone) {
      const byRef = async (ref?: string) => ref === undefined ? undefined : (await findRole(community, ref)).rank;
      return placeRank(others.flatMap((r) => r.rank ? [r.rank] : []), {
        rank: placement.rank,
        above: await byRef(placement.above),
        below: await byRef(placement.below),
      });
    }
    if (placement.above !== undefined || placement.below !== undefined || placement.rank !== undefined) {
      throw new CliError("BAD_REQUEST", "This community uses legacy numeric role positions", "Pass --position.");
    }
    return Math.max(0, ...others.map((r) => r.position ?? 0)) + 1;
  };
  const waitForRole = async (community: ConcordCommunity, id: string, ready: (role: Role) => boolean) => {
    const role = await firstValueFrom(
      community.roles$.pipe(
        map((roles: readonly Role[]) => roles.find((r) => r.role_id === id)),
        filter((r): r is Role => r !== undefined && ready(r)),
        timeout({ first: 10_000 }),
      ),
    ).catch(() => undefined);
    if (!role) throw new CliError("TIMEOUT", "The role change was published but has not shown up yet");
    return roleDto(role);
  };
  const categoryDto = async (community: ConcordCommunity, id: string, name?: string): Promise<CategoryDto> => {
    const found = (await liveCategories(community)).find((c) => c.id === id);
    return { id, name: name ?? found?.name, position: found?.position };
  };

  return {
    "role.create": async (params, ctx): Promise<RoleDto> => {
      const community = resolveCommunity(await session.client(), params.community);
      await whenAuthoritative(community, ctx);
      const permissions = parsePermissionNames(params.permissions ?? []);
      const at = params.position ?? await position(community, params);
      const id = await community.admin.createRole(params.name, at, permissions, undefined, { signal: ctx.signal });
      if (params.mentionable || params.color !== undefined) {
        await community.admin.editRole(id, {
          ...(params.mentionable ? { mentionable: true } : {}),
          ...(params.color !== undefined ? { color: params.color } : {}),
        }, { signal: ctx.signal });
      }
      return await waitForRole(
        community,
        id,
        (r) => !params.mentionable || ("mentionable" in r && r.mentionable === true),
      );
    },
    "role.edit": async (params, ctx): Promise<RoleDto> => {
      const community = resolveCommunity(await session.client(), params.community);
      await whenAuthoritative(community, ctx);
      const role = await findRole(community, params.role);
      // Fields of either Role shape; editRole merges the patch into the stored document.
      const patch: Record<string, unknown> = {};
      if (params.name !== undefined) patch.name = params.name;
      if (params.permissions !== undefined || params.add !== undefined || params.remove !== undefined) {
        let mask = params.permissions !== undefined
          ? parsePermissionNames(params.permissions)
          : BigInt(role.permissions);
        mask |= parsePermissionNames(params.add ?? []);
        mask &= ~parsePermissionNames(params.remove ?? []);
        patch.permissions = mask.toString();
      }
      if (params.mentionable !== undefined) patch.mentionable = params.mentionable;
      if (params.color !== undefined) patch.color = params.color;
      if (params.rank !== undefined || params.above !== undefined || params.below !== undefined) {
        const at = await position(community, params, role.role_id);
        if (typeof at === "string") patch.rank = at;
      }
      if (params.position !== undefined) patch.position = params.position;
      if (Object.keys(patch).length === 0) {
        throw new CliError("BAD_REQUEST", "Nothing to change", "See `concord role edit --help`.");
      }
      await community.admin.editRole(role.role_id, patch as Partial<Omit<Role, "role_id">>, { signal: ctx.signal });
      return await waitForRole(
        community,
        role.role_id,
        (r) => Object.entries(patch).every(([key, value]) => (r as unknown as Record<string, unknown>)[key] === value),
      );
    },
    "role.delete": async ({ community: ref, role: roleRef }, ctx) => {
      const community = resolveCommunity(await session.client(), ref);
      await whenAuthoritative(community, ctx);
      const role = await findRole(community, roleRef);
      await community.admin.deleteRole(role.role_id, { signal: ctx.signal });
      return { deleted: role.role_id };
    },
    "category.create": async ({ community: ref, name }, ctx) => {
      const community = resolveCommunity(await session.client(), ref);
      await whenAuthoritative(community, ctx);
      const id = await community.admin.createCategory(name, { signal: ctx.signal });
      return await categoryDto(community, id, name);
    },
    "category.rename": async ({ community: ref, category, name }, ctx) => {
      const community = resolveCommunity(await session.client(), ref);
      await whenAuthoritative(community, ctx);
      const id = await findCategory(community, category);
      await community.admin.editCategory(id, { name }, { signal: ctx.signal });
      return await categoryDto(community, id, name);
    },
    "category.move": async ({ community: ref, category, before, after }, ctx) => {
      const community = resolveCommunity(await session.client(), ref);
      await whenAuthoritative(community, ctx);
      const id = await findCategory(community, category);
      await community.admin.moveCategory(id, {
        before: before === undefined ? undefined : await findCategory(community, before),
        after: after === undefined ? undefined : await findCategory(community, after),
      }, { signal: ctx.signal });
      return await categoryDto(community, id);
    },
    "category.delete": async ({ community: ref, category }, ctx) => {
      const community = resolveCommunity(await session.client(), ref);
      await whenAuthoritative(community, ctx);
      const id = await findCategory(community, category);
      await community.admin.deleteCategory(id, { signal: ctx.signal });
      return { deleted: id };
    },
  };
}
