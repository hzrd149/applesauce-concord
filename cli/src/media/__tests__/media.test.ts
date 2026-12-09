import { expect } from "@std/expect";
import { decryptMedia, normalizeMediaAttachment } from "@applesauce/concord/helpers";
import type { EventTemplate } from "applesauce-core/helpers/event";
import { Media } from "@applesauce/concord/client";
import type { ConcordUploadTargets } from "@applesauce/concord/client";
import { BlossomUploadRefusedError, createUploadBlob, type UploadBlob, uploadToServers } from "../blossom.ts";
import { encryptMedia } from "../encrypt.ts";
import { extensionFor, mimeFor } from "../mime.ts";
import { publicMediaTransport } from "../transport.ts";
import { parseHosts } from "../../config.ts";
import { allowHostsPolicy } from "../../network.ts";
import { createBlossomUploader, NoBlossomServersError } from "../uploader.ts";

const sign = (draft: EventTemplate) =>
  Promise.resolve({ ...draft, id: "e".repeat(64), pubkey: "f".repeat(64), sig: "0".repeat(128) });

/** Upload targets as the library would resolve them from a user's own list. */
const targets = (servers: string[]): ConcordUploadTargets => ({
  servers,
  source: servers.length ? "user" : "none",
  fallback: [],
});

async function sha256Hex(bytes: BufferSource): Promise<string> {
  return Array.from(new Uint8Array(await crypto.subtle.digest("SHA-256", bytes)))
    .map((b) => b.toString(16).padStart(2, "0")).join("");
}

/** An SDK upload stand-in: each server either stores the blob or throws. */
function servers(behavior: Record<string, "ok" | "fail" | "wrong-hash">) {
  const calls: { server: string; auth: unknown; type: string }[] = [];
  const upload = (async (server: string | URL, blob: Blob, options?: { auth?: unknown }) => {
    const origin = new URL(server).origin;
    calls.push({ server: origin, auth: options?.auth, type: blob.type });
    const bytes = new Uint8Array(await blob.arrayBuffer());
    if (behavior[origin] === "fail") throw new Error("HTTP 500");
    const sha256 = behavior[origin] === "wrong-hash" ? "0".repeat(64) : await sha256Hex(bytes);
    return { url: `${origin}/${sha256}`, sha256, size: bytes.byteLength, uploaded: 0 };
  }) as unknown as UploadBlob;
  return { calls, upload };
}

Deno.test("encryptMedia output decrypts with the library's decryptMedia", async () => {
  const plaintext = new TextEncoder().encode("hello attachment");
  const encrypted = await encryptMedia(plaintext);
  expect(encrypted.ciphertext).not.toEqual(plaintext);
  const decrypted = await decryptMedia(
    encrypted.ciphertext,
    normalizeMediaAttachment({
      url: "https://blossom.example/x",
      type: "text/plain",
      sha256: encrypted.sha256,
      originalSha256: encrypted.originalSha256,
      encryption: encrypted.encryption,
    }),
  );
  expect(new TextDecoder().decode(decrypted)).toBe("hello attachment");
});

Deno.test("the uploader stores only ciphertext and returns an encrypted attachment", async () => {
  const { calls, upload } = servers({ "https://a.example": "ok" });
  const uploader = createBlossomUploader({ sign, upload });
  const phases: string[] = [];
  const file = new File([new TextEncoder().encode("secret text")], "note.txt", { type: "text/plain" });
  const attachment = await uploader.upload(file, "c".repeat(64), {
    targets: targets(["https://a.example/"]),
    onProgress: (phase) => phases.push(phase),
  });
  expect(phases).toEqual(["encrypting", "uploading"]);
  expect(calls).toHaveLength(1);
  expect(calls[0].type).toBe("application/octet-stream");
  expect((calls[0].auth as { kind: number }).kind).toBe(24242);
  expect(attachment.type).toBe("text/plain");
  expect(attachment.encryption?.algorithm).toBe("aes-gcm");
  expect(attachment.url).toBe(`https://a.example/${attachment.sha256}`);
  expect(attachment.originalSha256).toBe(await sha256Hex(new TextEncoder().encode("secret text")));
});

Deno.test("the uploader falls back past failing servers and servers that store a different hash", async () => {
  const { calls, upload } = servers({
    "https://a.example": "fail",
    "https://b.example": "wrong-hash",
    "https://c.example": "ok",
  });
  const uploader = createBlossomUploader({ sign, upload });
  const attachment = await uploader.upload(new File(["x"], "x.bin"), "c".repeat(64), {
    targets: targets(["https://a.example/", "https://b.example/", "https://c.example/"]),
  });
  expect(calls.map((c) => c.server)).toEqual(["https://a.example", "https://b.example", "https://c.example"]);
  expect(attachment.url?.startsWith("https://c.example/")).toBe(true);
});

Deno.test("the uploader reports every server's failure, and a missing server list", async () => {
  const { upload } = servers({ "https://a.example": "fail" });
  const uploader = createBlossomUploader({ sign, upload });
  await expect(uploader.upload(new File(["x"], "x"), "c", { targets: targets(["https://a.example/"]) })).rejects
    .toThrow("https://a.example: HTTP 500");
  await expect(uploader.upload(new File(["x"], "x"), "c", { targets: targets([]) })).rejects
    .toBeInstanceOf(NoBlossomServersError);
});

Deno.test("the uploader never falls back from refusing community servers to the identity's own", async () => {
  const { calls, upload } = servers({ "https://community.example": "fail", "https://mine.example": "ok" });
  const uploader = createBlossomUploader({ sign, upload });
  const community: ConcordUploadTargets = {
    servers: ["https://community.example/"],
    source: "community",
    fallback: ["https://mine.example/"],
  };
  await expect(uploader.upload(new File(["x"], "x"), "c", { targets: community })).rejects.toThrow("HTTP 500");
  expect(calls.map((c) => c.server)).toEqual(["https://community.example"]);
});

/** A Blossom server stand-in for `fetch`: answers the preflight with `head`, and stores PUTs whose token it accepts. */
function blossomFetch(head: number, accepts: (authorization: string) => boolean = () => true) {
  const requests: { method: string; authorization: string; redirect?: RequestRedirect }[] = [];
  const fetcher = (async (input: string | URL | Request, init?: RequestInit) => {
    const headers = new Headers(init?.headers);
    const authorization = headers.get("authorization") ?? "";
    requests.push({ method: init?.method ?? "GET", authorization, redirect: init?.redirect });
    if (init?.method === "HEAD") return new Response(null, { status: head, headers: { "x-reason": "no preflight" } });
    if (!accepts(authorization)) return new Response(null, { status: 401, headers: { "x-reason": "invalid token" } });
    const bytes = new Uint8Array(await (init!.body as Blob).arrayBuffer());
    const sha256 = await sha256Hex(bytes);
    return Response.json({
      url: new URL(`/${sha256}`, input as URL).href,
      sha256,
      size: bytes.byteLength,
      uploaded: 1,
    });
  }) as typeof fetch;
  return { requests, fetcher };
}

const decodeToken = (authorization: string) =>
  JSON.parse(atob(authorization.slice(6).replace(/-/g, "+").replace(/_/g, "/")));

Deno.test("an upload still PUTs after a refused or unsupported preflight, but not after a size refusal", async () => {
  const blob = new Blob([new Uint8Array([1, 2, 3])]);
  const sha256 = await sha256Hex(new Uint8Array([1, 2, 3]));
  for (const head of [200, 400, 404, 405]) {
    const { requests, fetcher } = blossomFetch(head);
    const stored = await uploadToServers([new URL("https://a.example/")], blob, sha256, sign, {
      upload: createUploadBlob(fetcher),
    });
    expect(stored).toEqual({ url: `https://a.example/${sha256}`, sha256, size: 3 });
    expect(requests.map((r) => r.method)).toEqual(["HEAD", "PUT"]);
    // BUD-11 base64url without padding first.
    expect(requests[1].authorization).toMatch(/^Nostr [A-Za-z0-9_-]+$/);
    expect(decodeToken(requests[1].authorization).kind).toBe(24242);
  }
  const { requests, fetcher } = blossomFetch(413);
  await expect(uploadToServers([new URL("https://a.example/")], blob, sha256, sign, {
    upload: createUploadBlob(fetcher),
  })).rejects.toThrow("https://a.example: HTTP 413 no preflight");
  expect(requests.map((r) => r.method)).toEqual(["HEAD"]);
});

Deno.test("an upload retries a refused token once in padded standard base64", async () => {
  const bytes = new Uint8Array([4, 5]);
  const sha256 = await sha256Hex(bytes);
  // Grow the content until the event's JSON needs base64 padding.
  let auth = await sign({ kind: 24242, created_at: 1, content: "", tags: [["t", "upload"], ["x", sha256]] });
  while (JSON.stringify(auth).length % 3 === 0) auth = { ...auth, content: auth.content + "a" };
  const { requests, fetcher } = blossomFetch(404, (authorization) => authorization.endsWith("="));
  const stored = await createUploadBlob(fetcher)(new URL("https://a.example/"), new Blob([bytes]), { auth });
  expect(stored.sha256).toBe(sha256);
  const puts = requests.filter((r) => r.method === "PUT");
  expect(puts).toHaveLength(2);
  expect(puts[0].authorization).toMatch(/^Nostr [A-Za-z0-9_-]+$/);
  expect(puts[1].authorization).toMatch(/^Nostr [A-Za-z0-9+/]+=+$/);
  expect(decodeToken(puts[1].authorization)).toEqual(auth);
});

Deno.test("every server refusing names the servers tried", async () => {
  const { fetcher } = blossomFetch(500);
  const refused = await uploadToServers(
    [new URL("https://a.example/"), new URL("https://b.example/")],
    new Blob(["x"]),
    "0".repeat(64),
    sign,
    { upload: createUploadBlob(fetcher) },
  ).catch((error) => error);
  expect(refused).toBeInstanceOf(BlossomUploadRefusedError);
  expect(refused.servers).toEqual(["https://a.example", "https://b.example"]);
  // Only 5xx answers: a retry may get through.
  expect(refused.retryable).toBe(true);
});

Deno.test("a refusal is retryable only when every failure was a network error or a 5xx answer", async () => {
  const servers = [new URL("https://a.example/"), new URL("https://b.example/")];
  const blob = new Blob(["x"]);
  const failing = (fail: (server: URL) => Error): UploadBlob => (server) => Promise.reject(fail(server));
  const unreachable = await uploadToServers(servers, blob, "0".repeat(64), sign, {
    upload: failing(() => new TypeError("fetch failed")),
  }).catch((error) => error);
  expect(unreachable.retryable).toBe(true);
  // One 4xx refusal (too large) among network errors: retrying meets the same refusal.
  const { fetcher } = blossomFetch(413);
  const upload = createUploadBlob(fetcher);
  const mixed = await uploadToServers(servers, blob, "0".repeat(64), sign, {
    upload: (server, b, options) =>
      server.origin === "https://a.example"
        ? Promise.reject(new TypeError("fetch failed"))
        : upload(server, b, options),
  }).catch((error) => error);
  expect(mixed.retryable).toBe(false);
  expect(mixed.failures[1]).toContain("HTTP 413");
});

Deno.test("an upload refuses redirects, so a server cannot send the file to another host", async () => {
  const { requests, fetcher } = blossomFetch(200);
  const redirecting = ((input: string | URL | Request, init?: RequestInit) =>
    // What fetch does with `redirect: "error"` when the server answers with a redirect.
    init?.method === "PUT" && init.redirect === "error"
      ? (requests.push({ method: "PUT", authorization: "", redirect: init.redirect }),
        Promise.reject(new TypeError("redirect")))
      : fetcher(input, init)) as typeof fetch;
  const refused = await uploadToServers([new URL("https://a.example/")], new Blob(["x"]), "0".repeat(64), sign, {
    upload: createUploadBlob(redirecting),
  }).catch((error) => error);
  expect(refused).toBeInstanceOf(BlossomUploadRefusedError);
  expect(requests.map((r) => [r.method, r.redirect])).toEqual([["HEAD", "error"], ["PUT", "error"]]);
});

Deno.test("the public transport allows any public HTTP(S) origin and refuses local and malformed ones", async () => {
  const allowed: string[][] = [];
  const transport = publicMediaTransport({
    create: (options) => {
      allowed.push([...options.allowedOrigins]);
      return Media.createFetchMediaTransport(options);
    },
  });
  const signal = new AbortController().signal;
  for (const url of ["ftp://blossom.example/x", "not a url"]) {
    await expect(transport(url, { signal, maxBytes: 10 })).rejects.toThrow("Media download failed");
  }
  // A local host is a policy refusal, which keeps its own name so the library reports it as "refused".
  for (const url of ["https://localhost/x", "http://10.0.0.1/x", "http://printer.local/x"]) {
    await expect(transport(url, { signal, maxBytes: 10 })).rejects.toMatchObject({ name: "ConcordMediaRefused" });
  }
  // A public origin builds a transport allowing exactly that origin (the fetch itself is not exercised here).
  const fake = publicMediaTransport({
    create: (options) => {
      allowed.push([...options.allowedOrigins]);
      return () => Promise.resolve(new Uint8Array([1]));
    },
  });
  expect(await fake("https://blossom.example/abc", { signal, maxBytes: 10 })).toEqual(new Uint8Array([1]));
  expect(allowed.at(-1)).toEqual(["https://blossom.example/"]);
  const onion = "http://2gzyxa5ihm7nsggfxnu52rck2vv4rvmdlkiu3zzui5du4xyclen53wid.onion";
  for (const url of ["http://blossom.example/abc", `${onion}/abc`]) {
    expect(await fake(url, { signal, maxBytes: 10 })).toEqual(new Uint8Array([1]));
    expect(allowed.at(-1)).toEqual([`${new URL(url).origin}/`]);
  }
});

Deno.test("allow-hosts lets the public transport download from a local Blossom server", async () => {
  const fetched: string[] = [];
  const fetchStub = (input: string | URL | Request) => {
    fetched.push(String(input));
    return Promise.resolve(new Response(new Uint8Array([7])));
  };
  const original = globalThis.fetch;
  globalThis.fetch = fetchStub as typeof fetch;
  try {
    const signal = new AbortController().signal;
    const refused = publicMediaTransport();
    await expect(refused("http://localhost:24242/abc", { signal, maxBytes: 10 })).rejects.toMatchObject({
      name: "ConcordMediaRefused",
    });
    const transport = publicMediaTransport({ networkPolicy: allowHostsPolicy(parseHosts(["localhost"])) });
    expect(await transport("http://localhost:24242/abc", { signal, maxBytes: 10 })).toEqual(new Uint8Array([7]));
    await expect(transport("http://10.0.0.1/abc", { signal, maxBytes: 10 })).rejects.toMatchObject({
      name: "ConcordMediaRefused",
    });
    expect(fetched).toEqual(["http://localhost:24242/abc"]);
  } finally {
    globalThis.fetch = original;
  }
});

Deno.test("mime types follow file extensions both ways", () => {
  expect(mimeFor("photo.JPG")).toBe("image/jpeg");
  expect(mimeFor("README")).toBe("application/octet-stream");
  expect(extensionFor("image/jpeg")).toBe("jpg");
  expect(extensionFor("text/plain; charset=utf-8")).toBe("txt");
  expect(extensionFor(undefined)).toBe("bin");
});
