import type { ConcordClient, ConcordCommunity } from "@applesauce/concord/client";
import { normalizeToPubkey } from "applesauce-core/helpers/pointers";
import { filter, firstValueFrom, map, timeout } from "rxjs";
import { CliError } from "../rpc/errors.ts";

interface Candidate {
  id: string;
  name?: string;
}

/**
 * Pick one candidate by exact id, unique id prefix (≥ 4 chars), exact name, or unique name prefix (≥ 3 chars;
 * case-insensitive). Short prefixes are refused so a stray letter cannot aim a write at the wrong target.
 * Returns `undefined` when nothing matches; throws `AMBIGUOUS` with the candidates when several do.
 */
export function pick<T extends Candidate>(candidates: T[], ref: string, kind: string): T | undefined {
  const needle = ref.trim().toLowerCase();
  const tiers: ((c: T) => boolean)[] = [
    (c) => c.id.toLowerCase() === needle,
    (c) => needle.length >= 4 && c.id.toLowerCase().startsWith(needle),
    (c) => c.name?.toLowerCase() === needle,
    (c) => needle.length >= 3 && !!c.name?.toLowerCase().startsWith(needle),
  ];
  for (const test of tiers) {
    const matches = candidates.filter(test);
    if (matches.length === 1) return matches[0];
    if (matches.length > 1) {
      throw new CliError(
        "AMBIGUOUS",
        `"${ref}" matches ${matches.length} ${kind}s`,
        "Use a longer id prefix.",
        matches.map((c) => `${c.id}  ${c.name ?? ""}`.trim()),
      );
    }
  }
  return undefined;
}

/** Resolve a community by id, id prefix or name among the client's joined communities. */
export function resolveCommunity(client: ConcordClient, ref: string): ConcordCommunity {
  const candidates = client.communities$.value.map((state) => ({
    id: state.material.community_id,
    name: state.metadata?.name,
  }));
  const found = pick(candidates, ref, "community");
  const community = found && client.getCommunity(found.id);
  if (!community) {
    throw new CliError("NOT_FOUND", `No joined community matches "${ref}"`, "List them with `concord community list`.");
  }
  return community;
}

/**
 * Resolve a channel by id, id prefix or name (a leading `#` is ignored). Channel metadata arrives incrementally while
 * a community syncs, so this waits up to `wait` ms for a match to appear.
 */
export async function resolveChannelId(community: ConcordCommunity, ref: string, wait = 10_000): Promise<string> {
  const needle = ref.replace(/^#/, "");
  const match = (views: { channel_id: string; name: string }[]) =>
    pick(views.map((v) => ({ id: v.channel_id, name: v.name })), needle, "channel");
  const found = await firstValueFrom(
    community.channelViews$.pipe(map(match), filter((c) => c !== undefined), timeout({ first: wait })),
    { defaultValue: undefined },
  ).catch((error) => {
    if (error instanceof CliError) throw error;
    return undefined;
  });
  if (!found) {
    throw new CliError(
      "NOT_FOUND",
      `No channel matches "${ref}"`,
      "List them with `concord channel list <community>`.",
    );
  }
  return found.id;
}

/** Resolve a member given as npub, nprofile or hex pubkey. */
export function resolveMember(ref: string): string {
  const pubkey = /^[0-9a-f]{64}$/i.test(ref) ? ref.toLowerCase() : normalizeToPubkey(ref.trim());
  if (!pubkey) throw new CliError("BAD_REQUEST", `Not a pubkey or npub: ${ref}`);
  return pubkey;
}
