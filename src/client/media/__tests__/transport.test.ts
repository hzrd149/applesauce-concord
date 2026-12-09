import { expect } from "@std/expect";
import { describe, it } from "@std/testing/bdd";
import { stub } from "@std/testing/mock";
import { createFetchMediaTransport } from "@/client/media/transport.ts";

describe("explicit fetch media transport", () => {
  it("denies unsafe destinations without fetching, even when configured", async () => {
    let calls = 0;
    using _fetch = stub(globalThis, "fetch", async () => {
      calls++;
      return new Response();
    });
    for (
      const origin of [
        "ftp://example.com",
        "javascript:alert(1)",
        "http://localhost",
        "http://10.0.0.1",
        "http://user:secret@example.com",
        "https://localhost",
        "https://127.1",
        "https://10.0.0.1",
        "https://172.16.0.1",
        "https://192.168.0.1",
        "https://169.254.1.1",
        "https://[::1]",
        "https://[fc00::1]",
        "https://[fe80::1]",
        "https://[::ffff:127.0.0.1]",
        "https://user:secret@example.com",
        "https://example.com/path",
      ]
    ) expect(() => createFetchMediaTransport({ allowedOrigins: [origin] })).toThrow();
    const transport = createFetchMediaTransport({ allowedOrigins: ["https://example.com"] });
    for (
      const url of [
        "https://other.example",
        "https://example.com.evil",
        "http://example.com",
        "file:///etc/passwd",
        "https://user:secret@example.com",
        "https://example.com:444/file",
      ]
    ) await expect(transport(url, { signal: new AbortController().signal, maxBytes: 100 })).rejects.toThrow();
    await expect(
      createFetchMediaTransport({ allowedOrigins: [] })("https://example.com", {
        signal: new AbortController().signal,
        maxBytes: 100,
      }),
    ).rejects.toThrow();
    expect(calls).toBe(0);
  });

  it("omits credentials/referrers, rejects redirects and uses exact canonical origins", async () => {
    using _fetch = stub(globalThis, "fetch", async (input, init) => {
      expect(input).toBe("https://example.com/file?q=1");
      expect(init?.credentials).toBe("omit");
      expect(init?.referrerPolicy).toBe("no-referrer");
      expect(init?.redirect).toBe("error");
      return new Response(new Uint8Array([1, 2, 3]), { headers: { "content-type": "text/html" } });
    });
    const transport = createFetchMediaTransport({ allowedOrigins: ["https://EXAMPLE.com:443"] });
    expect(
      await transport("https://example.com/file?q=1", {
        signal: new AbortController().signal,
        maxBytes: 3,
      }),
    ).toEqual(new Uint8Array([1, 2, 3]));
  });

  it("bounds declared and streamed bytes and cancels/releases rejected response readers", async () => {
    for (const mode of ["declared", "streamed", "http", "invalid-length"]) {
      let cancelled = false;
      const stream = new ReadableStream<Uint8Array>({
        start(controller) {
          controller.enqueue(new Uint8Array(5));
        },
        cancel() {
          cancelled = true;
        },
      });
      using _fetch = stub(globalThis, "fetch", async () =>
        new Response(stream, {
          status: mode === "http" ? 403 : 200,
          headers: mode === "declared"
            ? { "content-length": "100" }
            : mode === "invalid-length"
            ? { "content-length": "bad" }
            : {},
        }));
      const transport = createFetchMediaTransport({ allowedOrigins: ["https://example.com"] });
      await expect(transport("https://example.com/file", {
        signal: new AbortController().signal,
        maxBytes: 2,
      })).rejects.toThrow();
      expect(cancelled).toBe(true);
      expect(stream.locked).toBe(false);
    }
  });

  it("cancels an in-progress reader on abort and does not leak the destination in errors", async () => {
    let cancelled = false;
    let started!: () => void;
    const ready = new Promise<void>((resolve) => started = resolve);
    const stream = new ReadableStream<Uint8Array>({
      pull() {
        started();
      },
      cancel() {
        cancelled = true;
      },
    });
    using _fetch = stub(globalThis, "fetch", async () => new Response(stream));
    const transport = createFetchMediaTransport({ allowedOrigins: ["https://example.com"] });
    const controller = new AbortController();
    const pending = transport("https://example.com/secret", { signal: controller.signal, maxBytes: 100 });
    await ready;
    controller.abort();
    await expect(pending).rejects.toThrow("Media download failed");
    expect(cancelled).toBe(true);
    expect(stream.locked).toBe(false);
  });
});

describe("fetch media transport schemes", () => {
  const onion = "http://2gzyxa5ihm7nsggfxnu52rck2vv4rvmdlkiu3zzui5du4xyclen53wid.onion";

  it("fetches from allowlisted http:// origins, including .onion hosts", async () => {
    const fetched: string[] = [];
    using _fetch = stub(globalThis, "fetch", (input) => {
      fetched.push(String(input));
      return Promise.resolve(new Response(new Uint8Array([1, 2])));
    });
    const transport = createFetchMediaTransport({ allowedOrigins: ["http://blossom.example", `${onion}/`] });
    const options = { signal: new AbortController().signal, maxBytes: 100 };
    expect(await transport("http://blossom.example/a", options)).toEqual(new Uint8Array([1, 2]));
    expect(await transport(`${onion}/b`, options)).toEqual(new Uint8Array([1, 2]));
    expect(fetched).toEqual(["http://blossom.example/a", `${onion}/b`]);
  });

  it("keeps http:// and https:// origins distinct", async () => {
    let calls = 0;
    using _fetch = stub(globalThis, "fetch", () => {
      calls++;
      return Promise.resolve(new Response());
    });
    const options = { signal: new AbortController().signal, maxBytes: 100 };
    const http = createFetchMediaTransport({ allowedOrigins: ["http://blossom.example"] });
    await expect(http("https://blossom.example/a", options)).rejects.toThrow();
    const https = createFetchMediaTransport({ allowedOrigins: ["https://blossom.example"] });
    await expect(https("http://blossom.example/a", options)).rejects.toThrow();
    expect(calls).toBe(0);
  });

  it("refuses .local hosts by default and fetches a LAN host an app policy allows", async () => {
    const fetched: string[] = [];
    using _fetch = stub(globalThis, "fetch", (input) => {
      fetched.push(String(input));
      return Promise.resolve(new Response(new Uint8Array([3])));
    });
    expect(() => createFetchMediaTransport({ allowedOrigins: ["http://blossom.local"] })).toThrow();
    expect(() => createFetchMediaTransport({ allowedOrigins: ["http://192.168.1.20"] })).toThrow();
    const transport = createFetchMediaTransport({
      allowedOrigins: ["http://192.168.1.20"],
      networkPolicy: (url, use) => use === "media" && url.hostname === "192.168.1.20",
    });
    const options = { signal: new AbortController().signal, maxBytes: 100 };
    await expect(
      createFetchMediaTransport({ allowedOrigins: ["https://blossom.example"] })("http://10.0.0.1/x", options),
    )
      .rejects.toMatchObject({ name: "ConcordMediaRefused" });
    expect(await transport("http://192.168.1.20/blob", options)).toEqual(new Uint8Array([3]));
    expect(fetched).toEqual(["http://192.168.1.20/blob"]);
  });
});
