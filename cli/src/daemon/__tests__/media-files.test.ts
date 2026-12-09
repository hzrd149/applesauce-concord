import { expect } from "@std/expect";
import type { ConcordClient } from "@applesauce/concord/client";
import { BehaviorSubject } from "rxjs";
import { communityMediaDir, partPath, retireMedia } from "../media-files.ts";

type Memberships = { entries: { community_id: string }[]; tombstones: { community_id: string }[]; locked: boolean };

const a = "a".repeat(64);
const b = "b".repeat(64);
const c = "c".repeat(64);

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
  return { client, memberships$, leave };
}

/** A media dir holding one file in each named community folder. */
async function mediaDir(root: string, communities: string[]): Promise<string> {
  const dir = `${root}/media`;
  for (const id of communities) {
    await Deno.mkdir(communityMediaDir(dir, id), { recursive: true });
    await Deno.writeTextFile(`${communityMediaDir(dir, id)}/file.png`, id);
  }
  return dir;
}

function list(dir: string): string[] {
  return [...Deno.readDirSync(dir)].map((entry) => entry.name).sort();
}

const never = new Promise<void>(() => {});

Deno.test("retireMedia deletes only the folder of a community that is left", async () => {
  const root = await Deno.makeTempDir();
  try {
    const dir = await mediaDir(root, [a, b]);
    const { client, leave } = fakeClient([a, b]);
    const retirement = retireMedia(client, dir, never, () => {});
    await retirement.idle();
    expect(list(dir)).toEqual([a, b]);
    leave(a);
    await retirement.idle();
    expect(list(dir)).toEqual([b]);
    retirement.unsubscribe();
  } finally {
    await Deno.remove(root, { recursive: true });
  }
});

Deno.test("retireMedia sweeps orphans, root files and stale temp files once started, keeping joined folders", async () => {
  const root = await Deno.makeTempDir();
  try {
    const dir = await mediaDir(root, [a, b]);
    await Deno.writeTextFile(`${dir}/legacy.png`, "flat");
    await Deno.writeTextFile(`${communityMediaDir(dir, a)}/x.png.dead0000-11111111.part`, "crashed");
    const live = partPath(`${communityMediaDir(dir, a)}/y.png`);
    await Deno.writeTextFile(live, "in flight");
    const { client } = fakeClient([a]);
    let start!: () => void;
    const started = new Promise<void>((resolve) => start = resolve);
    const retirement = retireMedia(client, dir, started, () => {});
    await retirement.idle();
    expect(list(dir)).toEqual([a, b, "legacy.png"]);
    start();
    await started;
    await retirement.idle();
    expect(list(dir)).toEqual([a]);
    expect(list(communityMediaDir(dir, a))).toEqual(["file.png", live.split("/").pop()!].sort());
    retirement.unsubscribe();
  } finally {
    await Deno.remove(root, { recursive: true });
  }
});

Deno.test("retireMedia sweeps nothing when the start fails or the list is locked", async () => {
  const root = await Deno.makeTempDir();
  try {
    const dir = await mediaDir(root, [a, b]);
    const failed = retireMedia(fakeClient([a]).client, dir, Promise.reject(new Error("offline")), () => {});
    await failed.idle();
    expect(list(dir)).toEqual([a, b]);
    failed.unsubscribe();

    const { client, memberships$ } = fakeClient([a]);
    memberships$.next({ ...memberships$.value, locked: true });
    const lines: string[] = [];
    const started = Promise.resolve();
    const locked = retireMedia(client, dir, started, (line) => lines.push(line));
    await started;
    await locked.idle();
    expect(list(dir)).toEqual([a, b]);
    expect(lines).toEqual(["media cleanup skipped: the community list is locked"]);
    locked.unsubscribe();
  } finally {
    await Deno.remove(root, { recursive: true });
  }
});

Deno.test("retireMedia stops deleting once unsubscribed", async () => {
  const root = await Deno.makeTempDir();
  try {
    const dir = await mediaDir(root, [a, b]);
    const { client, leave } = fakeClient([a, b]);
    let start!: () => void;
    const started = new Promise<void>((resolve) => start = resolve);
    const retirement = retireMedia(client, dir, started, () => {});
    retirement.unsubscribe();
    leave(a);
    start();
    await started;
    await Deno.writeTextFile(`${dir}/orphan.png`, "kept");
    await retirement.idle();
    expect(list(dir)).toEqual([a, b, "orphan.png"]);
  } finally {
    await Deno.remove(root, { recursive: true });
  }
});

Deno.test("retireMedia accepts a missing media dir and old tombstones", async () => {
  const root = await Deno.makeTempDir();
  try {
    const lines: string[] = [];
    const { client, leave } = fakeClient([a, b], [c]);
    const started = Promise.resolve();
    const retirement = retireMedia(client, `${root}/media`, started, (line) => lines.push(line));
    await started;
    leave(a);
    await retirement.idle();
    expect(lines).toEqual([]);
    retirement.unsubscribe();
  } finally {
    await Deno.remove(root, { recursive: true });
  }
});
