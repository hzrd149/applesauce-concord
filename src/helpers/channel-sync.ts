import { syncLocator } from "./crypto.ts";
import type { EditionWire, EditionWire64 } from "./edition-wire.ts";
import { PERM } from "../types.ts";
import {
  authorizeChannelOverwrite,
  type ChannelAuthorityEvidence,
  type ChannelAuthorityRoster,
  type ChannelOverwrite,
  hasDownwardChannelPermissions,
} from "./channel-permissions.ts";

const HEX32 = /^[0-9a-f]{64}$/i;

/** CORD-04 §8: Channel ACL scope, independent of whether its metadata is filed in a Category. */
export interface ChannelSyncDocument {
  channel: string;
  /** Undefined is an explicit return to the Channel scope. */
  sync?: string;
}

/**
 * Read a CORD-04 §§1, 8 sync after authenticating its seal and verifying community binding.
 * A malformed `sync` value means unsynced; a malformed `channel` or a mismatched coordinate isn't a sync.
 */
export function parseChannelSync(
  edition: Pick<EditionWire, "vsk" | "eid" | "marked">,
  content: string,
  communityId: Uint8Array,
): ChannelSyncDocument | undefined {
  if (edition.vsk !== 17 || !edition.marked) return;
  try {
    const raw: unknown = JSON.parse(content);
    if (raw === null || typeof raw !== "object" || Array.isArray(raw)) return;
    const { channel, sync } = raw as Record<string, unknown>;
    if (typeof channel !== "string" || !HEX32.test(channel)) return;
    const id = channel.toLowerCase();
    if (edition.eid !== syncLocator(communityId, id)) return;
    return { channel: id, sync: typeof sync === "string" && HEX32.test(sync) ? sync.toLowerCase() : undefined };
  } catch {
    return;
  }
}

/** Authenticated, Community-bound wire evidence for a sync body. */
export interface ChannelSyncEdition {
  edition: EditionWire | EditionWire64;
  document: ChannelSyncDocument;
}

/**
 * CORD-04 §8/CORD-06 §3: verify the exact same-entity predecessor that must ride alongside a head
 * during compaction. A verified genesis needs none. The supplied copy must be authenticated even
 * when its author no longer has authority; it is evidence of the scope named by the signed link.
 */
export function channelSyncCompactionEvidence<T extends ChannelSyncEdition>(
  head: T,
  predecessor: T | undefined,
): readonly T[] | undefined {
  const { edition } = head;
  const version = BigInt(edition.version);
  if (version <= 0n) return;
  if (!edition.prevHash) return version === 1n ? [head] : undefined;
  if (
    !predecessor || predecessor.edition.hash !== edition.prevHash ||
    predecessor.edition.eid !== edition.eid || predecessor.document.channel !== head.document.channel ||
    BigInt(predecessor.edition.version) <= 0n || BigInt(predecessor.edition.version) + 1n !== version
  ) return;
  return [head, predecessor];
}

/** Judgment of a CORD-04 §8 sync under the current Roster and current ACLs. */
export type ChannelSyncJudgment = "admitted" | "refused" | "pending";

/**
 * CORD-04 §8: a sync replaces the Channel's own rules with another scope's (or the reverse), so
 * its actor must support every standing overwrite in the Channel, entering and leaving scopes.
 * A missing predecessor or unverified scope is pending, never interpreted as unsynced or empty.
 * The authority judgment ignores any `vac`. Exact Tenure support may cover the sync itself.
 */
export function judgeChannelSync(
  head: ChannelSyncEdition,
  predecessor: ChannelSyncEdition | undefined,
  overwritesAt: (scope: string) => readonly ChannelOverwrite[] | undefined,
  actor: ChannelAuthorityEvidence,
  roster: ChannelAuthorityRoster,
): ChannelSyncJudgment {
  if (head.edition.hash !== actor.hash) return "refused";
  const version = BigInt(head.edition.version);
  if (version <= 0n || (version === 1n ? !!head.edition.prevHash : !head.edition.prevHash)) return "refused";
  const evidence = channelSyncCompactionEvidence(head, predecessor);
  if (!evidence) return "pending";
  if (!hasDownwardChannelPermissions(actor, roster, null, PERM.MANAGE_ROLES)) return "refused";

  const scopes = new Set([head.document.channel, head.document.sync, evidence[1]?.document.sync]);
  for (const scope of scopes) {
    if (scope === undefined) continue;
    const overwrites = overwritesAt(scope);
    if (overwrites === undefined) return "pending";
    for (const overwrite of overwrites) {
      if (overwrite.scope !== scope) return "pending";
      if (overwrite.allow === 0n && overwrite.deny === 0n) continue;
      if (!authorizeChannelOverwrite(overwrite, actor, roster)) return "refused";
    }
  }
  return "admitted";
}
