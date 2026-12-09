import type { ConcordClient } from "@applesauce/concord/client";
import { join } from "@std/path";

/** Marks this daemon's temporary download files, so a sweep can tell them from ones a crashed daemon left behind. */
const RUN = crypto.randomUUID().slice(0, 8);
const PART = ".part";
const HEX64 = /^[0-9a-f]{64}$/;

/**
 * Where `media get` saves a community's decrypted attachments by default: `media/<pubkey>/<community id>/`. The
 * identity in the path keeps one identity's files from ever being served to, or kept for, another.
 */
export function communityMediaDir(mediaDir: string, pubkey: string, communityId: string): string {
  if (!HEX64.test(pubkey) || !HEX64.test(communityId)) throw new Error("Not a hex pubkey or community id");
  return join(mediaDir, pubkey, communityId);
}

/** A unique temporary path beside `path`, which this daemon renames into place once the file is written. */
export function partPath(path: string): string {
  return `${path}.${RUN}-${crypto.randomUUID().slice(0, 8)}${PART}`;
}

/** Whether `name` is a temporary download file that no running write owns: one from an earlier daemon. */
function stalePart(name: string): boolean {
  return name.endsWith(PART) && !name.includes(`.${RUN}-`);
}

/** Delete a path and everything under it; a missing path is fine. Retries once, for a file written meanwhile. */
export async function removeTree(path: string): Promise<void> {
  for (let attempt = 0;; attempt++) {
    try {
      return await Deno.remove(path, { recursive: true });
    } catch (error) {
      if (error instanceof Deno.errors.NotFound) return;
      if (attempt) throw error;
    }
  }
}

/** The running cleanup: stop it, or wait for the deletions it started. */
export interface MediaRetirement {
  /** Stop deleting; deletions already started still finish. */
  unsubscribe(): void;
  /** Resolves once every deletion started so far has settled, or after `within` ms. */
  idle(within?: number): Promise<void>;
}

/**
 * Keep the decrypted-file cache in step with the identity and its memberships. Folders of other identities go at once.
 * A community's folder goes when the community stops being a live membership (a leave here or elsewhere, or a
 * Refounding removal); a re-join makes it live again with an empty folder. Once `started` resolves and the list is
 * unlocked, every entry that is not a live community's folder is removed, which catches leaves made while the daemon
 * was down, as are temporary files an earlier daemon left behind. A dissolved community stays joined, so its files
 * stay. Nothing membership-based is deleted while a locked list fragment may hide memberships. `remove` deletes one
 * path (tests replace it).
 */
export function retireMedia(
  client: Pick<ConcordClient, "memberships$" | "memberships">,
  mediaDir: string,
  pubkey: string,
  started: Promise<void>,
  log: (line: string) => void,
  remove: (path: string) => Promise<void> = removeTree,
): MediaRetirement {
  const root = join(mediaDir, pubkey);
  const pending = new Set<Promise<void>>();
  const track = (work: Promise<void>) => {
    const done = work.catch((error) => {
      if (!(error instanceof Deno.errors.NotFound)) log(`media cleanup failed: ${(error as Error).message}`);
    }).finally(() => pending.delete(done));
    pending.add(done);
  };
  let stopped = false;
  const isLive = (id: string) => client.memberships().entries.some((entry) => entry.community_id === id);

  /**
   * Remove `dir`'s entries that `keep` rejects. With `sweep`, also stale temporary files inside kept folders, and stop
   * (returning false) once unsubscribed or the list locks.
   */
  const prune = async (dir: string, keep: (entry: Deno.DirEntry) => boolean, sweep = false) => {
    for await (const entry of Deno.readDir(dir)) {
      if (sweep && (stopped || client.memberships().locked)) return false;
      const path = join(dir, entry.name);
      // An entry deleted meanwhile (a leave, a logout) is fine; the sweep goes on with the rest.
      if (!keep(entry)) await remove(path);
      else if (sweep) await prune(path, (file) => !stalePart(file.name)).catch(notFound);
    }
    return true;
  };
  track(prune(mediaDir, (entry) => entry.isDirectory && entry.name === pubkey).then(() => {}));

  // Membership, not running engines: an engine can stop or fail to build while its community is still joined.
  let ready = false;
  let swept = false;
  const sweepOnce = () => {
    if (!ready || swept || stopped || client.memberships().locked) return;
    swept = true;
    // Read the list per entry, so a community joined while the sweep runs keeps its folder. A lock met midway leaves
    // the sweep for the next unlocked list.
    track(
      prune(root, (entry) => entry.isDirectory && isLive(entry.name), true).then((done) => {
        if (!done) swept = false;
      }),
    );
  };
  let live = new Set<string>();
  const removed = new Set<string>();
  const subscription = client.memberships$.subscribe(({ entries, tombstones, locked }) => {
    if (locked) return;
    const now = new Set(entries.map((entry) => entry.community_id));
    for (const id of [...live, ...tombstones.map((tombstone) => tombstone.community_id)]) {
      if (now.has(id) || removed.has(id) || !HEX64.test(id)) continue;
      removed.add(id);
      track(remove(communityMediaDir(mediaDir, pubkey, id)));
    }
    for (const id of now) removed.delete(id);
    live = now;
    sweepOnce();
  });
  // A start that fails sweeps nothing: the joined list is not known.
  started.then(() => {
    ready = true;
    sweepOnce();
  }, () => {});
  return {
    unsubscribe: () => {
      stopped = true;
      subscription.unsubscribe();
    },
    async idle(within) {
      let timer: number | undefined;
      const limit = within === undefined
        ? undefined
        : new Promise<void>((resolve) => timer = setTimeout(resolve, within));
      const drained = (async () => {
        while (pending.size) await Promise.all(pending);
      })();
      try {
        await (limit ? Promise.race([drained, limit]) : drained);
      } finally {
        clearTimeout(timer);
      }
    },
  };
}

function notFound(error: unknown): void {
  if (!(error instanceof Deno.errors.NotFound)) throw error;
}
