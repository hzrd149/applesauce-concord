import type { ConcordClient } from "@applesauce/concord/client";
import { join } from "@std/path";
import type { Subscription } from "rxjs";

/** Marks this daemon's temporary download files, so a sweep can tell them from ones a crashed daemon left behind. */
const RUN = crypto.randomUUID().slice(0, 8);
const PART = ".part";

/** Where `media get` saves a community's decrypted attachments by default. */
export function communityMediaDir(mediaDir: string, communityId: string): string {
  return join(mediaDir, communityId);
}

/** A unique temporary path beside `path`, which this daemon renames into place once the file is written. */
export function partPath(path: string): string {
  return `${path}.${RUN}-${crypto.randomUUID().slice(0, 8)}${PART}`;
}

/** Whether `name` is a temporary download file that no running write owns: one from an earlier daemon. */
function stalePart(name: string): boolean {
  return name.endsWith(PART) && !name.includes(`.${RUN}-`);
}

/** Delete a path and everything under it; a missing path is fine. */
export async function removeTree(path: string): Promise<void> {
  try {
    await Deno.remove(path, { recursive: true });
  } catch (error) {
    if (!(error instanceof Deno.errors.NotFound)) throw error;
  }
}

/** The running cleanup: stop it, or wait for the deletions it started. */
export interface MediaRetirement {
  /** Stop deleting; deletions already started still finish. */
  unsubscribe(): void;
  /** Resolves once every deletion started so far, and the sweep if it began, have settled. */
  idle(): Promise<void>;
}

/**
 * Keep the decrypted-file cache in step with membership. A community the user leaves (here or on another device, or
 * that a Refounding removed) gets a tombstone in the Community List, and its folder is deleted at once. Once `started`
 * resolves, every entry under `mediaDir` that is not a joined community's folder is removed, which catches leaves made
 * while the daemon was down, as are temporary files an earlier daemon left behind. A dissolved community stays joined,
 * so its files stay. The sweep is skipped when the start failed or a locked list fragment may hide memberships.
 */
export function retireMedia(
  client: Pick<ConcordClient, "memberships$" | "memberships">,
  mediaDir: string,
  started: Promise<void>,
  log: (line: string) => void,
): MediaRetirement {
  const pending = new Set<Promise<void>>();
  const track = (work: Promise<void>) => {
    const done = work.catch((error) => {
      if (!(error instanceof Deno.errors.NotFound)) log(`media cleanup failed: ${(error as Error).message}`);
    }).finally(() => pending.delete(done));
    pending.add(done);
  };
  const retired = new Set<string>();
  // Membership, not running engines: an engine can stop or fail to build while its community is still joined.
  const subscription: Subscription = client.memberships$.subscribe(({ tombstones }) => {
    for (const { community_id: id } of tombstones) {
      if (retired.has(id)) continue;
      retired.add(id);
      track(removeTree(communityMediaDir(mediaDir, id)));
    }
  });
  /** Remove one entry of `mediaDir` unless it is a joined community's folder, whose stale temporary files go. */
  const clean = async (entry: Deno.DirEntry) => {
    const path = join(mediaDir, entry.name);
    // Read the list per entry, so a community joined while the sweep runs keeps its folder.
    if (!entry.isDirectory || !client.memberships().entries.some((joined) => joined.community_id === entry.name)) {
      return removeTree(path);
    }
    for await (const file of Deno.readDir(path)) {
      if (stalePart(file.name)) await removeTree(join(path, file.name));
    }
  };
  const sweep = async () => {
    for await (const entry of Deno.readDir(mediaDir)) {
      if (subscription.closed) return;
      if (client.memberships().locked) return log("media cleanup skipped: the community list is locked");
      // A folder deleted meanwhile (a leave, a logout) is fine; the sweep goes on with the rest.
      await clean(entry).catch((error) => {
        if (!(error instanceof Deno.errors.NotFound)) throw error;
      });
    }
  };
  // A start that fails sweeps nothing: the joined list is not known.
  started.then(() => {
    if (!subscription.closed) track(sweep());
  }, () => {});
  return {
    unsubscribe: () => subscription.unsubscribe(),
    async idle() {
      while (pending.size) await Promise.all(pending);
    },
  };
}
