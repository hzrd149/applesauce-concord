import { expect } from "@std/expect";
import type { ConcordMediaResult } from "@applesauce/concord/client";
import { BehaviorSubject, of, Subject } from "rxjs";
import { NoBlossomServersError } from "../../../media/uploader.ts";
import { resolvePaths } from "../../../paths.ts";
import { CliError } from "../../../rpc/errors.ts";
import type { HandlerContext } from "../../server.ts";
import type { SessionAccess } from "../../session.ts";
import { channelHandlers } from "../channel.ts";
import { mediaHandlers } from "../media.ts";
import { replyHandlers } from "../reply.ts";

const communityId = "c".repeat(64);
const plainHash = "2".repeat(64);
const message = {
  id: "d".repeat(64),
  kind: 9,
  pubkey: "b".repeat(64),
  created_at: 1,
  content: "files",
  tags: [
    [
      "imeta",
      "url https://blossom.example/1",
      "m image/png",
      `ox ${plainHash}`,
      "encryption-algorithm aes-gcm",
      `decryption-key ${"ab".repeat(32)}`,
      `decryption-nonce ${"cd".repeat(16)}`,
    ],
    ["imeta", "url https://blossom.example/2", "m application/pdf"],
  ],
};
const bare = { ...message, id: "e".repeat(64), tags: [] };

/** One channel holding `message`, whose writes and media reads are scripted. */
function world(dataDir: string, options: {
  load?: (attachment: { url?: string }) => ConcordMediaResult;
  send?: () => Promise<string>;
  reply?: () => Promise<unknown>;
} = {}) {
  const memberships = { entries: [{ community_id: communityId }], tombstones: [] as { community_id: string }[] };
  const seen: { send?: Record<string, unknown>; reply?: Record<string, unknown>; loads: string[] } = { loads: [] };
  const channel = {
    id: "ch",
    sendMessage: (opts: Record<string, unknown>) => {
      seen.send = opts;
      return options.send?.() ?? Promise.resolve("w".repeat(64));
    },
    findRumor: (ref: string) => Promise.resolve([message, bare].find((m) => m.id === ref)),
    messageWindow$: () =>
      of({
        rows: [message, bare].map((rumor) => ({ rumor, content: rumor.content })),
        provisional: false,
        complete: true,
      }),
    writeReadiness$: () => new BehaviorSubject({ ready: true }),
    media: {
      load: (attachment: { url?: string }) => {
        seen.loads.push(attachment.url ?? "");
        return Promise.resolve(
          options.load?.(attachment) ?? { status: "ready", blob: new Blob([new Uint8Array([1, 2, 3])]) },
        );
      },
    },
  };
  const community = {
    communityId,
    channels$: new BehaviorSubject([channel]),
    channelViews$: new BehaviorSubject([{ channel_id: "ch", name: "general" }]),
    getChannel: () => channel,
    findMessage: () => Promise.resolve(undefined),
    reply: (_id: string, opts: Record<string, unknown>) => {
      seen.reply = opts;
      return options.reply?.() ?? Promise.resolve({ id: "r".repeat(64), channel: "ch" });
    },
  };
  const client = {
    communities$: new BehaviorSubject([{ material: { community_id: communityId }, metadata: { name: "Test" } }]),
    getCommunity: () => community,
    memberships: () => memberships,
  };
  const session = {
    paths: resolvePaths(dataDir),
    client: () => Promise.resolve(client),
    directory: () =>
      Promise.resolve({
        get: () => ({ members: [], roles: [] }),
        lookup: () => ({ user: () => undefined, role: () => undefined }),
      }),
  } as unknown as SessionAccess;
  return { seen, session, memberships };
}

function ctx() {
  const progress: string[] = [];
  const context = {
    signal: new AbortController().signal,
    warn: () => {},
    progress: (message: string) => progress.push(message),
    emit: () => {},
  } as unknown as HandlerContext;
  return { context, progress };
}

async function code(promise: Promise<unknown>): Promise<string | undefined> {
  try {
    await promise;
  } catch (error) {
    if (error instanceof CliError) return error.code;
    throw error;
  }
  return undefined;
}

const ref = { community: "Test", channel: "general" };

Deno.test("message.send reads attached files, types them by extension and reports upload progress", async () => {
  const dir = await Deno.makeTempDir();
  try {
    await Deno.writeTextFile(`${dir}/photo.png`, "png bytes");
    await Deno.writeTextFile(`${dir}/notes`, "plain");
    const { seen, session } = world(dir);
    const { context, progress } = ctx();
    await channelHandlers(session)["message.send"]!(
      { ...ref, text: "", raw: true, files: [`${dir}/photo.png`, `${dir}/notes`] },
      context,
    );
    const files = seen.send!.files as File[];
    expect(files.map((f) => [f.name, f.type, f.size])).toEqual([
      ["photo.png", "image/png", 9],
      ["notes", "application/octet-stream", 5],
    ]);
    (seen.send!.onUploadProgress as (p: unknown) => void)({ total: 2, done: 1, phase: "uploading" });
    (seen.send!.onUploadProgress as (p: unknown) => void)({ total: 2, done: 2, phase: "uploading" });
    expect(progress).toEqual(["uploading file 2/2"]);
  } finally {
    await Deno.remove(dir, { recursive: true });
  }
});

Deno.test("message.send refuses bad file paths and an empty message before sending", async () => {
  const dir = await Deno.makeTempDir();
  try {
    const { seen, session } = world(dir);
    const send = channelHandlers(session)["message.send"]!;
    for (const files of [["relative.png"], [`${dir}/missing.png`], [dir]]) {
      expect(await code(Promise.resolve(send({ ...ref, text: "hi", raw: true, files }, ctx().context))))
        .toBe("BAD_REQUEST");
    }
    expect(await code(Promise.resolve(send({ ...ref, text: "", raw: true }, ctx().context)))).toBe("BAD_REQUEST");
    expect(seen.send).toBeUndefined();
  } finally {
    await Deno.remove(dir, { recursive: true });
  }
});

Deno.test("message.send turns a missing Blossom server list into a hint", async () => {
  const dir = await Deno.makeTempDir();
  try {
    await Deno.writeTextFile(`${dir}/a.txt`, "a");
    const { session } = world(dir, { send: () => Promise.reject(new NoBlossomServersError()) });
    const error = await Promise.resolve(
      channelHandlers(session)["message.send"]!(
        { ...ref, text: "", raw: true, files: [`${dir}/a.txt`] },
        ctx().context,
      ),
    ).catch((e) => e);
    expect(error).toBeInstanceOf(CliError);
    expect(error.code).toBe("BAD_REQUEST");
    expect(error.hint).toContain("kind 10063");
  } finally {
    await Deno.remove(dir, { recursive: true });
  }
});

Deno.test("message.reply refuses files for a thread target instead of retrying without them", async () => {
  const dir = await Deno.makeTempDir();
  try {
    await Deno.writeTextFile(`${dir}/a.txt`, "a");
    let attempts = 0;
    const { session } = world(dir, {
      reply: () => {
        attempts++;
        return Promise.reject(new Error("Thread replies support text and custom emoji only"));
      },
    });
    const pending = replyHandlers(session)["message.reply"]!(
      { community: "Test", message: message.id, text: "", raw: true, files: [`${dir}/a.txt`] },
      ctx().context,
    );
    expect(await code(Promise.resolve(pending))).toBe("BAD_REQUEST");
    expect(attempts).toBe(1);
  } finally {
    await Deno.remove(dir, { recursive: true });
  }
});

Deno.test("media.get saves the decrypted file under media/<community>/, named by content hash", async () => {
  const dir = await Deno.makeTempDir();
  try {
    const { seen, session } = world(dir);
    const { context, progress } = ctx();
    const file = await mediaHandlers(session)["media.get"]!({ ...ref, message: message.id.slice(0, 8) }, context) as {
      path: string;
      size: number;
      type: string;
      index: number;
    };
    expect(file.path).toBe(`${dir}/media/${communityId}/${plainHash}.png`);
    expect(file).toMatchObject({ size: 3, type: "image/png", index: 0 });
    expect(await Deno.readFile(file.path)).toEqual(new Uint8Array([1, 2, 3]));
    expect((await Deno.stat(file.path)).mode! & 0o777).toBe(0o600);
    expect(seen.loads).toEqual(["https://blossom.example/1"]);
    expect(progress).toEqual(["downloading https://blossom.example/1"]);
  } finally {
    await Deno.remove(dir, { recursive: true });
  }
});

Deno.test("media.get picks by url and saves into an output directory or file", async () => {
  const dir = await Deno.makeTempDir();
  try {
    const { session } = world(dir);
    const get = mediaHandlers(session)["media.get"]!;
    const byUrl = await get(
      { ...ref, message: message.id, url: "https://blossom.example/2", output: dir },
      ctx().context,
    );
    expect((byUrl as { index: number; path: string }).index).toBe(1);
    expect((byUrl as { path: string }).path.startsWith(`${dir}/`)).toBe(true);
    expect((byUrl as { path: string }).path.endsWith(".pdf")).toBe(true);
    const named = await get({ ...ref, message: message.id, output: `${dir}/out.png` }, ctx().context);
    expect((named as { path: string }).path).toBe(`${dir}/out.png`);
  } finally {
    await Deno.remove(dir, { recursive: true });
  }
});

Deno.test("media.get maps unavailable reads and bad selections to error codes", async () => {
  const dir = await Deno.makeTempDir();
  try {
    const cases: [ConcordMediaResult, string][] = [
      [{ status: "unavailable", reason: "absent" }, "NOT_FOUND"],
      [{ status: "unavailable", reason: "too-large" }, "BAD_REQUEST"],
      [{ status: "unavailable", reason: "unencrypted" }, "BAD_REQUEST"],
      [{ status: "unavailable", reason: "integrity-failed" }, "BAD_REQUEST"],
      [{ status: "unavailable", reason: "timeout" }, "TIMEOUT"],
      [{ status: "unavailable", reason: "transport-unavailable" }, "NOT_READY"],
    ];
    for (const [result, expected] of cases) {
      const { session } = world(dir, { load: () => result });
      expect(
        await code(
          Promise.resolve(mediaHandlers(session)["media.get"]!({ ...ref, message: message.id }, ctx().context)),
        ),
      )
        .toBe(expected);
    }
    const { session } = world(dir);
    const get = mediaHandlers(session)["media.get"]!;
    expect(await code(Promise.resolve(get({ ...ref, message: message.id, index: 5 }, ctx().context)))).toBe(
      "NOT_FOUND",
    );
    expect(await code(Promise.resolve(get({ ...ref, message: bare.id }, ctx().context)))).toBe("NOT_FOUND");
    expect(await code(Promise.resolve(get({ ...ref, message: message.id, output: "rel/path" }, ctx().context))))
      .toBe("BAD_REQUEST");
  } finally {
    await Deno.remove(dir, { recursive: true });
  }
});

Deno.test("media.get drops a default-saved file when the community is left or the client replaced meanwhile", async () => {
  const dir = await Deno.makeTempDir();
  try {
    const leaving = world(dir, {
      load: () => {
        leaving.memberships.tombstones.push({ community_id: communityId });
        return { status: "ready", blob: new Blob([new Uint8Array([1])]) };
      },
    });
    const get = mediaHandlers(leaving.session)["media.get"]!;
    expect(await code(Promise.resolve(get({ ...ref, message: message.id }, ctx().context)))).toBe("NOT_FOUND");
    expect([...Deno.readDirSync(`${dir}/media/${communityId}`)]).toEqual([]);
    // A file the user named is theirs to keep.
    const kept = await get({ ...ref, message: message.id, output: `${dir}/kept.png` }, ctx().context);
    expect(await Deno.readFile((kept as { path: string }).path)).toEqual(new Uint8Array([1]));

    const replaced$ = new Subject<undefined>();
    const swapping = world(dir, {
      load: () => {
        replaced$.next(undefined);
        return { status: "ready", blob: new Blob([new Uint8Array([2])]) };
      },
    });
    const session = { ...swapping.session, paths: swapping.session.paths, replaced$ } as SessionAccess;
    expect(
      await code(Promise.resolve(mediaHandlers(session)["media.get"]!({ ...ref, message: message.id }, ctx().context))),
    )
      .toBe("NOT_FOUND");
    expect([...Deno.readDirSync(`${dir}/media/${communityId}`)]).toEqual([]);
  } finally {
    await Deno.remove(dir, { recursive: true });
  }
});
