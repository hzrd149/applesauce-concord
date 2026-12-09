import { expect } from "@std/expect";
import { resolvePaths } from "../../paths.ts";
import { generateKey, loadStoredSigner, pubkeyOf, saveStoredSigner } from "../../signer.ts";
import { saveConfig } from "../../config.ts";
import { BehaviorSubject } from "rxjs";
import { clientWait, Session, STARTED } from "../session.ts";

Deno.test("a session without a signer reports NO_SIGNER with a hint and rejects bad keys", async () => {
  const dir = await Deno.makeTempDir();
  const session = new Session(resolvePaths(dir));
  session.start();
  const error = await session.client().catch((e) => e);
  expect([error.code, typeof error.hint]).toEqual(["NO_SIGNER", "string"]);
  expect((await session.status()).signer).toEqual({ type: "none", state: "none" });
  const handlers = session.handlers();
  await expect(Promise.resolve().then(() => handlers["signer.setKey"]!({ key: "bad" }, ctx()))).rejects.toThrow(
    "Not a valid",
  );
  await expect(Promise.resolve().then(() => handlers["config.set"]!({ key: "nope", values: [] }, ctx()))).rejects
    .toThrow("Unknown config key");
  for (
    const call of [
      (): unknown => handlers["profile.get"]!({}, ctx()),
      (): unknown => handlers["profile.set"]!({ fields: { name: "x" } }, ctx()),
      (): unknown => handlers["nickname.set"]!({ community: "c", name: "x" }, ctx()),
    ]
  ) {
    await expect(Promise.resolve().then(call)).rejects.toMatchObject({ code: "NO_SIGNER" });
  }
  await session.dispose();
  await Deno.remove(dir, { recursive: true });
});

Deno.test("signer changes refuse to replace a stored identity without force", async () => {
  const dir = await Deno.makeTempDir();
  const paths = resolvePaths(dir);
  const key = generateKey();
  await saveStoredSigner(paths, { type: "key", key });
  // Not started, so nothing activates: only the guard runs.
  const handlers = new Session(paths).handlers();
  const refused = { code: "SIGNER_EXISTS" };
  await expect(Promise.resolve(handlers["signer.setKey"]!({ generate: true }, ctx()))).rejects.toMatchObject(refused);
  await expect(Promise.resolve(handlers["signer.connect"]!({ uri: "bunker://x" }, ctx()))).rejects.toMatchObject(
    refused,
  );
  await expect(Promise.resolve(handlers["signer.nostrconnect"]!({ relays: ["wss://r"] }, ctx()))).rejects
    .toMatchObject(refused);
  await expect(Promise.resolve(handlers["signer.logout"]!({}, ctx()))).rejects.toMatchObject(refused);
  expect(await loadStoredSigner(paths)).toEqual({ type: "key", key });
  await Deno.remove(dir, { recursive: true });
});

function ctx() {
  return { emit: () => {}, warn: () => {}, progress: () => {}, signal: new AbortController().signal };
}

Deno.test("clientWait serves community commands once restored, and membership commands only once started", async () => {
  const restored$ = new BehaviorSubject(false);
  let finish!: () => void;
  const started = new Promise<void>((resolve) => finish = resolve);
  const order: string[] = [];
  const community = clientWait(restored$, started).then(() => order.push("community"));
  const membership = clientWait(restored$, started, STARTED).then(() => order.push("membership"));
  restored$.next(true);
  await community;
  expect(order).toEqual(["community"]);
  finish();
  await membership;
  expect(order).toEqual(["community", "membership"]);
});

Deno.test("clientWait rejects with a failed start instead of waiting for a restore that never comes", async () => {
  const started = Promise.reject(new Error("signer refused"));
  started.catch(() => {});
  const error = await clientWait(new BehaviorSubject(false), started).catch((e: Error) => e.message);
  expect(error).toBe("signer refused");
});

Deno.test("a session announces every in-process client replacement, and which identity runs", async () => {
  const dir = await Deno.makeTempDir();
  const paths = resolvePaths(dir);
  // An unroutable relay: the client starts offline, without any external traffic.
  await saveConfig(paths, { relays: ["ws://127.0.0.1:1"] });
  await saveStoredSigner(paths, { type: "key", key: generateKey() });
  const session = new Session(paths);
  const seen: (string | undefined)[] = [];
  const sub = session.replaced$!.subscribe((client) => seen.push(client?.pubkey));
  const until = async (count: number) => {
    for (let i = 0; i < 500 && seen.length < count; i++) {
      await new Promise((resolve) => setTimeout(resolve, 10));
    }
  };
  session.start();
  await until(1); // the restored client
  const first = seen[0];
  // A config change reloads the client in-process: a new instance for the same identity.
  await session.handlers()["config.set"]!({ key: "relays", values: ["ws://127.0.0.1:2"] }, ctx());
  await until(2);
  expect(seen[1]).toBe(first);
  // Replacing the signer replaces the identity.
  await session.handlers()["signer.setKey"]!({ generate: true, force: true }, ctx());
  await until(3);
  expect(seen[2]).toBeTruthy();
  expect(seen[2]).not.toBe(first);
  // Logging out leaves no client at all.
  await session.handlers()["signer.logout"]!({ force: true }, ctx());
  await until(4);
  expect(seen[3]).toBeUndefined();
  sub.unsubscribe();
  await session.dispose();
  await Deno.remove(dir, { recursive: true });
});

Deno.test("a new identity or a logout deletes the saved media of the old one", async () => {
  const dir = await Deno.makeTempDir();
  const paths = resolvePaths(dir);
  await saveConfig(paths, { relays: ["ws://127.0.0.1:1"] });
  await saveStoredSigner(paths, { type: "key", key: generateKey() });
  const session = new Session(paths);
  const save = () => Deno.mkdir(`${paths.media}/${"c".repeat(64)}`, { recursive: true });
  session.start();
  await save();
  await session.handlers()["signer.setKey"]!({ generate: true, force: true }, ctx());
  expect(await exists(paths.media)).toBe(false);
  await save();
  await session.handlers()["signer.logout"]!({ force: true }, ctx());
  expect(await exists(paths.media)).toBe(false);
  await session.dispose();
  await Deno.remove(dir, { recursive: true });
});

Deno.test("a session deletes another identity's saved media at startup, and keeps its own across reloads", async () => {
  const dir = await Deno.makeTempDir();
  const paths = resolvePaths(dir);
  await saveConfig(paths, { relays: ["ws://127.0.0.1:1"] });
  const key = generateKey();
  await saveStoredSigner(paths, { type: "key", key });
  // The daemon last ran as another identity (a changed CONCORD_NSEC, or a key replaced while it was down).
  const mine = `${paths.media}/${pubkeyOf(key)}`;
  const theirs = `${paths.media}/${"f".repeat(64)}/${"c".repeat(64)}`;
  await Deno.mkdir(mine, { recursive: true });
  await Deno.mkdir(theirs, { recursive: true });
  await Deno.writeTextFile(`${theirs}/x.png`, "old identity");
  const session = new Session(paths);
  session.start();
  // A config reload shuts the first client down, which waits for its cleanup to finish.
  await session.handlers()["config.set"]!({ key: "relays", values: ["ws://127.0.0.1:2"] }, ctx());
  expect(await exists(`${paths.media}/${"f".repeat(64)}`)).toBe(false);
  expect(await exists(mine)).toBe(true);
  // Setting the same key again is no identity change.
  await session.handlers()["signer.setKey"]!({ key }, ctx());
  expect(await exists(mine)).toBe(true);
  await session.dispose();
  await Deno.remove(dir, { recursive: true });
});

function exists(path: string): Promise<boolean> {
  return Deno.stat(path).then(() => true, () => false);
}
