import { expect } from "@std/expect";
import type { ConcordClient } from "@applesauce/concord/client";
import { BehaviorSubject } from "rxjs";
import { FakeTime } from "@std/testing/time";
import { communityMediaDir, partPath, retireMedia } from "../media-files.ts";

type Memberships = { entries: { community_id: string }[]; tombstones: { community_id: string }[]; locked: boolean };

const a = "a".repeat(64);
const b = "b".repeat(64);
const c = "c".repeat(64);
const me = "e".repeat(64);
const other = "f".repeat(64);

/** A client whose Community List is a subject the test drives. */
function fakeClient(joined: string[], tombstones: string[] = []) {
  const memberships$ = new BehaviorSubject<Memberships>({
    entries: joined.map((community_id) => ({ community_id })),
    tombstones: tombstones.map((community_id) => ({ community_id })),
    locked: false,
  });
  const client = {
    memberships$,
    memberships: () => memberships$.value,
  } as unknown as Pick<ConcordClient, "memberships$" | "memberships">;
  const leave = (id: string) =>
    memberships$.next({
      ...memberships$.value,
      entries: memberships$.value.entries.filter((entry) => entry.community_id !== id),
      tombstones: [...memberships$.value.tombstones, { community_id: id }],
    });
  const join = (id: string) =>
    memberships$.next({ ...memberships$.value, entries: [...memberships$.value.entries, { community_id: id }] });
  return { client, memberships$, leave, join };
}

/** A media dir holding one file in each named community folder of `owner`. */
async function mediaDir(root: string, communities: string[], owner = me): Promise<string> {
  const dir = `${root}/media`;
  for (const id of communities) {
    await Deno.mkdir(communityMediaDir(dir, owner, id), { recursive: true });
    await Deno.writeTextFile(`${communityMediaDir(dir, owner, id)}/file.png`, id);
  }
  return dir;
}

function list(dir: string): string[] {
  return [...Deno.readDirSync(dir)].map((entry) => entry.name).sort();
}

const never = new Promise<void>(() => {});

/** Run `fn` with a fresh temp dir, removed afterwards. */
async function inTemp(fn: (root: string) => Promise<void>): Promise<void> {
  const root = await Deno.makeTempDir();
  try {
    await fn(root);
  } finally {
    await Deno.remove(root, { recursive: true });
  }
}

Deno.test("retireMedia deletes only the folder of a community that is left", () =>
  inTemp(async (root) => {
    const dir = await mediaDir(root, [a, b]);
    const { client, leave } = fakeClient([a, b]);
    const retirement = retireMedia(client, dir, me, never, () => {});
    await retirement.idle();
    expect(list(`${dir}/${me}`)).toEqual([a, b]);
    leave(a);
    await retirement.idle();
    expect(list(`${dir}/${me}`)).toEqual([b]);
    retirement.unsubscribe();
  }));

Deno.test("retireMedia deletes other identities' folders and stray root entries at once", () =>
  inTemp(async (root) => {
    const dir = await mediaDir(root, [a], other);
    await mediaDir(root, [a]);
    await Deno.writeTextFile(`${dir}/legacy.png`, "flat");
    const retirement = retireMedia(fakeClient([a]).client, dir, me, never, () => {});
    await retirement.idle();
    expect(list(dir)).toEqual([me]);
    expect(list(`${dir}/${me}`)).toEqual([a]);
    retirement.unsubscribe();
  }));

Deno.test("retireMedia keeps a re-joined community's folder and deletes it again on the next leave", () =>
  inTemp(async (root) => {
    const dir = await mediaDir(root, [a]);
    // A re-join keeps the old tombstone beside the newer live entry.
    const { client, leave, join } = fakeClient([a], [a]);
    const retirement = retireMedia(client, dir, me, Promise.resolve(), () => {});
    await retirement.idle();
    expect(list(`${dir}/${me}`)).toEqual([a]);
    leave(a);
    await retirement.idle();
    expect(list(`${dir}/${me}`)).toEqual([]);
    join(a);
    await mediaDir(root, [a]);
    await retirement.idle();
    expect(list(`${dir}/${me}`)).toEqual([a]);
    leave(a);
    await retirement.idle();
    expect(list(`${dir}/${me}`)).toEqual([]);
    retirement.unsubscribe();
  }));

Deno.test("retireMedia deletes at startup the folder of a community the mirror already shows left", () =>
  inTemp(async (root) => {
    const dir = await mediaDir(root, [a, b]);
    const retirement = retireMedia(fakeClient([b], [a]).client, dir, me, never, () => {});
    await retirement.idle();
    expect(list(`${dir}/${me}`)).toEqual([b]);
    retirement.unsubscribe();
  }));

Deno.test("retireMedia sweeps orphans, root files and stale temp files once started, keeping joined folders", () =>
  inTemp(async (root) => {
    const dir = await mediaDir(root, [a, b]);
    await Deno.writeTextFile(`${dir}/${me}/stray.png`, "flat");
    await Deno.writeTextFile(`${communityMediaDir(dir, me, a)}/x.png.dead0000-11111111.part`, "crashed");
    const live = partPath(`${communityMediaDir(dir, me, a)}/y.png`);
    await Deno.writeTextFile(live, "in flight");
    const { client } = fakeClient([a]);
    let start!: () => void;
    const started = new Promise<void>((resolve) => start = resolve);
    const retirement = retireMedia(client, dir, me, started, () => {});
    await retirement.idle();
    expect(list(`${dir}/${me}`)).toEqual([a, b, "stray.png"]);
    start();
    await started;
    await retirement.idle();
    expect(list(`${dir}/${me}`)).toEqual([a]);
    expect(list(communityMediaDir(dir, me, a))).toEqual(["file.png", live.split("/").pop()!].sort());
    retirement.unsubscribe();
  }));

Deno.test("retireMedia sweeps nothing when the start fails, and waits for a locked list to unlock", () =>
  inTemp(async (root) => {
    const dir = await mediaDir(root, [a, b]);
    const failed = retireMedia(fakeClient([a]).client, dir, me, Promise.reject(new Error("offline")), () => {});
    await failed.idle();
    expect(list(`${dir}/${me}`)).toEqual([a, b]);
    failed.unsubscribe();

    // While locked, a hidden fragment may hold b: neither its absence nor its tombstone deletes anything.
    const { client, memberships$ } = fakeClient([a], [b]);
    memberships$.next({ ...memberships$.value, locked: true });
    const started = Promise.resolve();
    const locked = retireMedia(client, dir, me, started, () => {});
    await started;
    await locked.idle();
    expect(list(`${dir}/${me}`)).toEqual([a, b]);
    memberships$.next({ ...memberships$.value, entries: [{ community_id: a }, { community_id: c }], locked: false });
    await locked.idle();
    expect(list(`${dir}/${me}`)).toEqual([a]);
    locked.unsubscribe();
  }));

Deno.test("retireMedia stops deleting once unsubscribed", () =>
  inTemp(async (root) => {
    const dir = await mediaDir(root, [a, b]);
    const { client, leave } = fakeClient([a, b]);
    let start!: () => void;
    const started = new Promise<void>((resolve) => start = resolve);
    const retirement = retireMedia(client, dir, me, started, () => {});
    retirement.unsubscribe();
    leave(a);
    start();
    await started;
    await Deno.writeTextFile(`${dir}/${me}/orphan.png`, "kept");
    await retirement.idle();
    expect(list(`${dir}/${me}`)).toEqual([a, b, "orphan.png"]);
  }));

Deno.test("retireMedia accepts a missing media dir and old tombstones", () =>
  inTemp(async (root) => {
    const lines: string[] = [];
    const { client, leave } = fakeClient([a, b], [c]);
    const started = Promise.resolve();
    const retirement = retireMedia(client, `${root}/media`, me, started, (line) => lines.push(line));
    await started;
    leave(a);
    await retirement.idle();
    expect(lines).toEqual([]);
    retirement.unsubscribe();
  }));

Deno.test("retireMedia's bounded idle returns while a deletion is still pending", async () => {
  using time = new FakeTime();
  const { client, leave } = fakeClient([a]);
  // A deletion that never settles, as a stuck filesystem call would.
  const stuck = retireMedia(client, "/nonexistent-concord-media", me, never, () => {}, () => new Promise(() => {}));
  leave(a);
  let returned = false;
  const idle = stuck.idle(5_000).then(() => returned = true);
  await time.tickAsync(4_999);
  expect(returned).toBe(false);
  await time.tickAsync(1);
  await idle;
  expect(returned).toBe(true);
  stuck.unsubscribe();
});

Deno.test("communityMediaDir refuses ids that are not 64 lowercase hex characters", () => {
  expect(() => communityMediaDir("/m", me, "../escape")).toThrow();
  expect(() => communityMediaDir("/m", me, "A".repeat(64))).toThrow();
  expect(communityMediaDir("/m", me, a)).toBe(`/m/${me}/${a}`);
});
