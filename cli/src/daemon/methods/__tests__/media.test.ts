import { expect } from "@std/expect";
import { type ConcordMediaResult, type ConcordUploadTargets, Media } from "@applesauce/concord/client";
import { BehaviorSubject, of } from "rxjs";
import { BlossomUploadRefusedError } from "../../../media/blossom.ts";
import { NoBlossomServersError } from "../../../media/uploader.ts";
import { resolvePaths } from "../../../paths.ts";
import { CliError } from "../../../rpc/errors.ts";
import type { HandlerContext } from "../../server.ts";
import type { SessionAccess } from "../../session.ts";
import { channelHandlers, shellWord } from "../channel.ts";
import { mediaHandlers } from "../media.ts";
import { replyHandlers } from "../reply.ts";
import { threadHandlers } from "../thread.ts";
import { MAX_UPLOAD_BYTES } from "../uploads.ts";

const communityId = "c".repeat(64);
const owner = "a".repeat(64);
/** SHA-256 of the scripted download's bytes [1, 2, 3]. */
const plainHash = "039058c6f2c0cb492c533b0a4d14ef77cc0f78abccced5287d84a1a2011cfb81";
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
/** A thread reply to `message` carrying one encrypted attachment. */
const threadReply = {
  id: "f".repeat(64),
  kind: 1111,
  pubkey: owner,
  created_at: 2,
  content: "in thread\nhttps://blossom.example/3",
  tags: [
    ["K", "9"],
    ["E", message.id, "", message.pubkey],
    ["P", message.pubkey],
    ["k", "9"],
    ["e", message.id, "", message.pubkey],
    ["p", message.pubkey],
    [
      "imeta",
      "url https://blossom.example/3",
      "m text/plain",
      "encryption-algorithm aes-gcm",
      `decryption-key ${"ef".repeat(32)}`,
      `decryption-nonce ${"01".repeat(16)}`,
    ],
  ],
};
const rumors = [message, bare, threadReply];

/** One channel holding `message`, whose writes and media reads are scripted. */
function world(dataDir: string, options: {
  load?: (attachment: { url?: string }) => ConcordMediaResult;
  send?: () => Promise<string>;
  reply?: () => Promise<unknown>;
  targets?: ConcordUploadTargets | (() => ConcordUploadTargets);
  readiness?: BehaviorSubject<{ ready: boolean; reason?: string }>;
  found?: unknown;
} = {}) {
  const memberships = {
    entries: [{ community_id: communityId }] as { community_id: string }[],
    tombstones: [] as { community_id: string }[],
  };
  const seen: {
    send?: Record<string, unknown>;
    reply?: Record<string, unknown>;
    thread?: Record<string, unknown>;
    loads: string[];
  } = { loads: [] };
  const channel = {
    id: "ch",
    sendMessage: (opts: Record<string, unknown>) => {
      seen.send = opts;
      return options.send?.() ?? Promise.resolve("w".repeat(64));
    },
    replyToThread: (parent: { id: string }, text: string, _emojis: unknown, opts: Record<string, unknown>) => {
      seen.thread = { parent: parent.id, text, ...opts };
      return options.reply?.() ?? Promise.resolve("t".repeat(64));
    },
    findRumor: (ref: string) => Promise.resolve(rumors.find((m) => m.id === ref)),
    messageWindow$: () =>
      of({
        rows: rumors.map((rumor) => ({ rumor, content: rumor.content })),
        provisional: false,
        complete: true,
      }),
    writeReadiness$: () => options.readiness ?? new BehaviorSubject({ ready: true }),
    media: {
      load: (attachment: { url?: string }, opts?: { onDownload?: () => void }) => {
        seen.loads.push(attachment.url ?? "");
        const result = options.load?.(attachment) ?? { status: "ready", blob: new Blob([new Uint8Array([1, 2, 3])]) };
        // Like the library: a download is announced only when one starts, never for a refused host.
        if (result.status === "ready") opts?.onDownload?.();
        return Promise.resolve(result);
      },
    },
  };
  const community = {
    communityId,
    channels$: new BehaviorSubject([channel]),
    channelViews$: new BehaviorSubject([{ channel_id: "ch", name: "general" }]),
    getChannel: () => channel,
    findMessage: () => Promise.resolve(options.found),
    resolveUploadTargets: () =>
      Promise.resolve(
        (typeof options.targets === "function" ? options.targets() : options.targets) ??
          { servers: ["https://b.example/"], source: "user", fallback: [] },
      ),
    reply: (_id: string, opts: Record<string, unknown>) => {
      seen.reply = opts;
      return options.reply?.() ?? Promise.resolve({ id: "r".repeat(64), channel: "ch" });
    },
  };
  const client = {
    pubkey: owner,
    communities$: new BehaviorSubject([{ material: { community_id: communityId }, metadata: { name: "Test" } }]),
    getCommunity: () => community,
    memberships: () => memberships,
  };
  /**
   * What `session.client()` and `session.profiles()` serve; a test swaps them to act out a signer or config
   * transition. A `client` that is an Error is a client that failed to start.
   */
  const running: { client: unknown; pubkey?: string; settled?: Promise<void> } = { client, pubkey: owner };
  const session = {
    paths: resolvePaths(dataDir),
    client: async () => {
      await running.settled;
      if (running.client instanceof Error) throw running.client;
      if (!running.client) throw new CliError("NO_SIGNER", "none");
      return running.client;
    },
    profiles: async () => {
      await running.settled;
      if (!running.pubkey) throw new CliError("NO_SIGNER", "none");
      return { pubkey: running.pubkey };
    },
    directory: () =>
      Promise.resolve({
        get: () => ({ members: [], roles: [] }),
        lookup: () => ({ user: () => undefined, role: () => undefined }),
      }),
  } as unknown as SessionAccess;
  return { seen, session, memberships, client, running };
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
    // The library's sequence for two files: each phase, then each file's completion.
    const report = seen.send!.onUploadProgress as (p: unknown) => void;
    for (
      const [done, phase] of [[0, "encrypting"], [0, "uploading"], [1, "uploading"], [1, "encrypting"], [
        1,
        "uploading",
      ], [2, "uploading"]]
    ) {
      report({ total: 2, done, phase });
    }
    expect(progress).toEqual([
      "encrypting file 1/2",
      "uploading file 1/2",
      "encrypting file 2/2",
      "uploading file 2/2",
    ]);
  } finally {
    await Deno.remove(dir, { recursive: true });
  }
});

Deno.test("message.send refuses bad file paths and an empty message before sending", async () => {
  const dir = await Deno.makeTempDir();
  try {
    const { seen, session } = world(dir);
    const send = channelHandlers(session)["message.send"]!;
    // A sparse file one byte over the library's upload limit, which the CLI shares.
    expect(MAX_UPLOAD_BYTES).toBe(Media.MAX_UPLOAD_BYTES);
    await Deno.writeFile(`${dir}/huge.bin`, new Uint8Array());
    await Deno.truncate(`${dir}/huge.bin`, MAX_UPLOAD_BYTES + 1);
    for (const files of [["relative.png"], [`${dir}/missing.png`], [dir], [`${dir}/huge.bin`]]) {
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
    expect(error.hint).toContain("media-servers");
  } finally {
    await Deno.remove(dir, { recursive: true });
  }
});

Deno.test("message.send with files and no upload server fails before sending, with a hint", async () => {
  const dir = await Deno.makeTempDir();
  try {
    await Deno.writeTextFile(`${dir}/a.txt`, "a");
    const { seen, session } = world(dir, { targets: { servers: [], source: "none", fallback: [] } });
    const error = await Promise.resolve(
      channelHandlers(session)["message.send"]!(
        { ...ref, text: "", raw: true, files: [`${dir}/a.txt`] },
        ctx().context,
      ),
    ).catch((e) => e);
    expect(error.code).toBe("BAD_REQUEST");
    expect(error.hint).toContain("concord profile blossom set");
    expect(seen.send).toBeUndefined();
  } finally {
    await Deno.remove(dir, { recursive: true });
  }
});

Deno.test("every server refusing the files is REFUSED, and only unreachable servers are TIMEOUT", async () => {
  const dir = await Deno.makeTempDir();
  try {
    await Deno.writeTextFile(`${dir}/a.txt`, "a");
    const send = (error: Error) =>
      Promise.resolve(
        channelHandlers(world(dir, { send: () => Promise.reject(error) }).session)["message.send"]!(
          { ...ref, text: "", raw: true, files: [`${dir}/a.txt`] },
          ctx().context,
        ),
      ).catch((e) => e);
    const refused = await send(
      new BlossomUploadRefusedError(["https://b.example"], ["https://b.example: HTTP 400 nope"], false),
    );
    expect(refused).toBeInstanceOf(CliError);
    expect(refused.code).toBe("REFUSED");
    expect(refused.message).toContain("https://b.example");
    expect(refused.hint).toContain("refused again");
    expect(refused.data).toEqual(["https://b.example: HTTP 400 nope"]);

    const unreachable = await send(
      new BlossomUploadRefusedError(["https://b.example"], ["https://b.example: HTTP 503"], true),
    );
    expect(unreachable.code).toBe("TIMEOUT");
    expect(unreachable.hint).toContain("retry");
  } finally {
    await Deno.remove(dir, { recursive: true });
  }
});

Deno.test("message.send checks upload servers only once the channel is ready and the metadata has loaded", async () => {
  const dir = await Deno.makeTempDir();
  try {
    await Deno.writeTextFile(`${dir}/a.txt`, "a");
    const readiness = new BehaviorSubject<{ ready: boolean; reason?: string }>({ ready: false, reason: "loading" });
    // Before the community's state loads, its media servers are unknown.
    let loaded = false;
    const { seen, session } = world(dir, {
      readiness,
      targets: () =>
        loaded
          ? { servers: ["https://c.example/"], source: "community", fallback: [] }
          : { servers: [], source: "none", fallback: [] },
    });
    const sending = channelHandlers(session)["message.send"]!(
      { ...ref, text: "", raw: true, files: [`${dir}/a.txt`] },
      ctx().context,
    );
    await Promise.resolve();
    loaded = true;
    readiness.next({ ready: true });
    await sending;
    expect((seen.send!.files as File[]).length).toBe(1);
  } finally {
    await Deno.remove(dir, { recursive: true });
  }
});

Deno.test("message.reply with files to a thread target sends them in the thread reply", async () => {
  const dir = await Deno.makeTempDir();
  try {
    await Deno.writeTextFile(`${dir}/a.txt`, "a");
    const comment = { ...bare, kind: 1111 };
    const found = {
      channel: { id: "ch", writeReadiness$: () => new BehaviorSubject({ ready: true }) },
      rumor: comment,
    };
    const params = { community: "Test", message: comment.id, text: "", raw: true, files: [`${dir}/a.txt`] };
    // No upload server: the check inside the write-ready path fails before anything is sent.
    const none = world(dir, { targets: { servers: [], source: "none", fallback: [] }, found });
    const error = await Promise.resolve(replyHandlers(none.session)["message.reply"]!(params, ctx().context))
      .catch((e) => e);
    expect([error.code, error.hint]).toEqual(["BAD_REQUEST", expect.stringContaining("concord profile blossom set")]);
    expect(none.seen.reply).toBeUndefined();

    const { seen, session } = world(dir, {
      found,
      reply: () => Promise.resolve({ id: "r".repeat(64), channel: "ch", thread: message.id }),
    });
    const sent = await replyHandlers(session)["message.reply"]!(params, ctx().context);
    expect(sent).toMatchObject({ id: "r".repeat(64), thread: message.id });
    expect((seen.reply!.files as File[]).map((f) => f.name)).toEqual(["a.txt"]);
    expect(typeof seen.reply!.onUploadProgress).toBe("function");
  } finally {
    await Deno.remove(dir, { recursive: true });
  }
});

Deno.test("message.send turns refused community media servers into an allow-hosts hint", async () => {
  const dir = await Deno.makeTempDir();
  try {
    await Deno.writeTextFile(`${dir}/a.txt`, "a");
    const refused = Object.assign(new Error("refused"), { name: "ConcordMediaRefused" });
    const { session } = world(dir, { send: () => Promise.reject(refused) });
    const error = await Promise.resolve(
      channelHandlers(session)["message.send"]!(
        { ...ref, text: "", raw: true, files: [`${dir}/a.txt`] },
        ctx().context,
      ),
    ).catch((e) => e);
    expect(error).toBeInstanceOf(CliError);
    expect(error.code).toBe("PERMISSION");
    expect(error.hint).toContain("allow-hosts");
  } finally {
    await Deno.remove(dir, { recursive: true });
  }
});

Deno.test("message.reply keeps the files when a thread target makes it retry without role tags", async () => {
  const dir = await Deno.makeTempDir();
  try {
    await Deno.writeTextFile(`${dir}/a.txt`, "a");
    const drafts: Record<string, unknown>[] = [];
    let attempts = 0;
    const w = world(dir, {
      reply: () => {
        drafts.push(w.seen.reply!);
        return attempts++ ? Promise.resolve({ id: "r".repeat(64), channel: "ch", thread: message.id }) : Promise.reject(
          new TypeError("Thread replies support text, files and custom emoji only, not roles or subject"),
        );
      },
    });
    await replyHandlers(w.session)["message.reply"]!(
      { community: "Test", message: message.id, text: "", raw: true, files: [`${dir}/a.txt`] },
      ctx().context,
    );
    expect(attempts).toBe(2);
    expect(drafts.map((draft) => (draft.files as File[]).length)).toEqual([1, 1]);
  } finally {
    await Deno.remove(dir, { recursive: true });
  }
});

Deno.test("message.send --reply-to a thread reply points at thread reply with shell-quoted names", async () => {
  const dir = await Deno.makeTempDir();
  try {
    await Deno.writeTextFile(`${dir}/a.txt`, "a");
    const { seen, session } = world(dir);
    const error = await Promise.resolve(
      channelHandlers(session)["message.send"]!(
        {
          community: "Test",
          channel: "general",
          replyTo: threadReply.id,
          text: "",
          raw: true,
          files: [`${dir}/a.txt`],
        },
        ctx().context,
      ),
    ).catch((e) => e);
    expect(error.code).toBe("BAD_REQUEST");
    expect(error.hint).toContain('`concord thread reply Test general ffffffff "…" --file …`');
    expect(seen.send).toBeUndefined();
    expect(shellWord("Dev Team's")).toBe(`'Dev Team'\\''s'`);
    expect(shellWord("general")).toBe("general");
  } finally {
    await Deno.remove(dir, { recursive: true });
  }
});

Deno.test("thread.reply --file uploads the files with the thread reply once the channel is ready", async () => {
  const dir = await Deno.makeTempDir();
  try {
    await Deno.writeTextFile(`${dir}/photo.png`, "png bytes");
    const params = { ...ref, target: threadReply.id, text: "", raw: true, files: [`${dir}/photo.png`] };
    const none = world(dir, { targets: { servers: [], source: "none", fallback: [] } });
    expect(await code(Promise.resolve(threadHandlers(none.session)["thread.reply"]!(params, ctx().context))))
      .toBe("BAD_REQUEST");
    expect(none.seen.thread).toBeUndefined();

    const { seen, session } = world(dir);
    const { context, progress } = ctx();
    const sent = await threadHandlers(session)["thread.reply"]!(params, context);
    // A reply to a reply answers in its thread, whose root is the reply's `E` tag.
    expect(sent).toMatchObject({ id: "t".repeat(64), thread: message.id });
    expect(seen.thread).toMatchObject({ parent: threadReply.id, text: "" });
    expect((seen.thread!.files as File[]).map((f) => [f.name, f.type])).toEqual([["photo.png", "image/png"]]);
    (seen.thread!.onUploadProgress as (p: unknown) => void)({ total: 1, done: 0, phase: "encrypting" });
    expect(progress).toEqual(["encrypting file 1/1"]);
    expect(await code(Promise.resolve(threadHandlers(session)["thread.reply"]!({ ...params, files: [] }, context))))
      .toBe("BAD_REQUEST");
  } finally {
    await Deno.remove(dir, { recursive: true });
  }
});

Deno.test("a thread reply's DTO lists its attachments, and media.get fetches one by the reply's id", async () => {
  const dir = await Deno.makeTempDir();
  try {
    const { seen, session } = world(dir);
    const shown = await channelHandlers(session)["message.show"]!({ ...ref, message: threadReply.id }, ctx().context);
    expect((shown as { attachments?: unknown[] }).attachments).toEqual([
      { index: 0, url: "https://blossom.example/3", type: "text/plain", encrypted: true },
    ]);
    const file = await mediaHandlers(session)["media.get"]!({ ...ref, message: threadReply.id }, ctx().context);
    expect(file).toMatchObject({ message: threadReply.id, index: 0, url: "https://blossom.example/3", size: 3 });
    expect(seen.loads).toEqual(["https://blossom.example/3"]);
  } finally {
    await Deno.remove(dir, { recursive: true });
  }
});

Deno.test("media.get saves the decrypted file under media/<identity>/<community>/, named by content hash", async () => {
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
    expect(file.path).toBe(`${dir}/media/${owner}/${communityId}/${plainHash}.png`);
    expect(file).toMatchObject({ size: 3, type: "image/png", index: 0 });
    expect(await Deno.readFile(file.path)).toEqual(new Uint8Array([1, 2, 3]));
    expect((await Deno.stat(file.path)).mode! & 0o777).toBe(0o600);
    expect(seen.loads).toEqual(["https://blossom.example/1"]);
    expect(progress).toEqual(["downloading https://blossom.example/1"]);
  } finally {
    await Deno.remove(dir, { recursive: true });
  }
});

Deno.test("media.get reports no download for a host the network policy refuses", async () => {
  const dir = await Deno.makeTempDir();
  try {
    const { session } = world(dir, { load: () => ({ status: "unavailable", reason: "refused" }) });
    const { context, progress } = ctx();
    const error = await Promise.resolve(mediaHandlers(session)["media.get"]!({ ...ref, message: message.id }, context))
      .catch((e) => e);
    expect([error.code, error.hint]).toEqual(["PERMISSION", expect.stringContaining("allow-hosts")]);
    expect(progress).toEqual([]);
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

Deno.test("media.get drops a default-saved file, and its empty folders, when the community is left meanwhile", async () => {
  const dir = await Deno.makeTempDir();
  try {
    const leaving = world(dir, {
      load: () => {
        leaving.memberships.entries = [];
        leaving.memberships.tombstones.push({ community_id: communityId });
        return { status: "ready", blob: new Blob([new Uint8Array([1])]) };
      },
    });
    const get = mediaHandlers(leaving.session)["media.get"]!;
    expect(await code(Promise.resolve(get({ ...ref, message: message.id }, ctx().context)))).toBe("NOT_FOUND");
    expect(await exists(`${dir}/media`)).toBe(false);
    // A file the user named is theirs to keep.
    const kept = await get({ ...ref, message: message.id, output: `${dir}/kept.png` }, ctx().context);
    expect(await Deno.readFile((kept as { path: string }).path)).toEqual(new Uint8Array([1]));
  } finally {
    await Deno.remove(dir, { recursive: true });
  }
});

Deno.test("media.get saves into a re-joined community, whose old tombstone stays beside the new entry", async () => {
  const dir = await Deno.makeTempDir();
  try {
    const { session, memberships } = world(dir);
    memberships.tombstones.push({ community_id: communityId });
    const file = await mediaHandlers(session)["media.get"]!({ ...ref, message: message.id }, ctx().context);
    expect(await Deno.readFile((file as { path: string }).path)).toEqual(new Uint8Array([1, 2, 3]));
  } finally {
    await Deno.remove(dir, { recursive: true });
  }
});

Deno.test("media.get keeps a file across a config reload or the same key set again", async () => {
  const dir = await Deno.makeTempDir();
  try {
    // The transition replaces the client with a new one for the same identity, still joined.
    const reloading = world(dir, {
      load: () => {
        reloading.running.client = { ...reloading.client };
        return { status: "ready", blob: new Blob([new Uint8Array([1, 2, 3])]) };
      },
    });
    const file = await mediaHandlers(reloading.session)["media.get"]!({ ...ref, message: message.id }, ctx().context);
    expect(await Deno.readFile((file as { path: string }).path)).toEqual(new Uint8Array([1, 2, 3]));
  } finally {
    await Deno.remove(dir, { recursive: true });
  }
});

Deno.test("media.get drops a file, and media/, when the identity changes or logs out meanwhile", async () => {
  const dir = await Deno.makeTempDir();
  try {
    for (const pubkey of ["b".repeat(64), undefined]) {
      const swapping = world(dir, {
        load: () => {
          swapping.running.pubkey = pubkey;
          swapping.running.client = pubkey ? { ...swapping.client, pubkey } : undefined;
          return { status: "ready", blob: new Blob([new Uint8Array([2])]) };
        },
      });
      const get = mediaHandlers(swapping.session)["media.get"]!;
      const error = await Promise.resolve(get({ ...ref, message: message.id }, ctx().context)).catch((e) => e);
      expect([error.code, error.message]).toEqual(["NOT_FOUND", "The identity changed while the file downloaded"]);
      expect(await exists(`${dir}/media`)).toBe(false);
    }
  } finally {
    await Deno.remove(dir, { recursive: true });
  }
});

Deno.test("media.get keeps a file when a reload for the same identity leaves no running client", async () => {
  const dir = await Deno.makeTempDir();
  try {
    // A config change with a bad relay: the signer stays, the new client fails to start.
    const failing = world(dir, {
      load: () => {
        failing.running.client = new CliError("NOT_READY", "Client failed to start");
        return { status: "ready", blob: new Blob([new Uint8Array([1, 2, 3])]) };
      },
    });
    const file = await mediaHandlers(failing.session)["media.get"]!({ ...ref, message: message.id }, ctx().context);
    expect(await Deno.readFile((file as { path: string }).path)).toEqual(new Uint8Array([1, 2, 3]));
  } finally {
    await Deno.remove(dir, { recursive: true });
  }
});

Deno.test("media.get drops a file when a transition never settles and the call is cancelled", async () => {
  const dir = await Deno.makeTempDir();
  try {
    const abort = new AbortController();
    const hanging = world(dir, {
      load: () => {
        hanging.running.settled = new Promise(() => {});
        return { status: "ready", blob: new Blob([new Uint8Array([1])]) };
      },
    });
    const { context } = ctx();
    const pending = Promise.resolve(
      mediaHandlers(hanging.session)["media.get"]!({ ...ref, message: message.id }, {
        ...context,
        signal: abort.signal,
      }),
    ).catch((e) => e);
    // Let the write land, then cancel the wait for the transition.
    while (!await exists(`${dir}/media/${owner}/${communityId}`)) await Promise.resolve();
    abort.abort();
    expect([(await pending).code, (await pending).message]).toEqual(["TIMEOUT", "The download was cancelled"]);
    expect(await exists(`${dir}/media`)).toBe(false);
  } finally {
    await Deno.remove(dir, { recursive: true });
  }
});

function exists(path: string): Promise<boolean> {
  return Deno.stat(path).then(() => true, () => false);
}
