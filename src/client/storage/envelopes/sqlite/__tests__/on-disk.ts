// Explicit native acceptance check. This is not part of `deno task test`.
// deno bundle src/client/storage/envelopes/sqlite/__tests__/on-disk.ts -o /tmp/opencode/concord-envelope-on-disk.mjs
// node /tmp/opencode/concord-envelope-on-disk.mjs
import { expect } from "@std/expect";
import { fixture } from "@/client/storage/envelopes/__tests__/conformance.ts";
import {
  type ConcordEnvelopeDatabase,
  EnvelopeOperationUnknownError,
  type PartitionLease,
  StalePartitionLeaseError,
} from "@/client/storage/envelopes/database.ts";
import { SqliteEnvelopeDatabase } from "@/client/storage/envelopes/sqlite/database.ts";
import { openSQLite } from "./driver.ts";

interface NativeProcess {
  argv: string[];
  execPath: string;
  pid: number;
  kill(pid: number, signal: string): void;
  once(event: "message" | "disconnect", listen: (message: unknown) => void): void;
  removeListener(event: "message" | "disconnect", listen: (message: unknown) => void): void;
  send?: (message: string) => void;
}

interface NativeFS {
  existsSync(path: string): boolean;
  mkdtempSync(prefix: string): string;
  rmSync(path: string, options: { recursive: boolean; force: boolean }): void;
  writeSync(fd: number, value: string): number;
}

interface NativeChildProcess {
  spawnSync(command: string, args: string[], options: {
    encoding: "utf8";
    timeout: number;
  }): { stdout: string; stderr: string; signal: string | null; status: number | null; error?: Error };
  fork(script: string, args: string[]): NativeChild;
}

interface NativeChild {
  once(event: "message" | "exit", listen: (message: unknown) => void): void;
  removeListener(event: "message" | "exit", listen: (message: unknown) => void): void;
  send(message: string): void;
  kill(): void;
}

const identity = { accountPubkey: "native-account", communityId: "native-community" };
const privatePartition = "channel:private";
const publicPartition = "channels";
const seedRows = 80;
const crashMarker = "crash";

async function killDuringErasure(
  filename: string,
  lease: PartitionLease,
  process: NativeProcess,
  fs: NativeFS,
): Promise<never> {
  const { sqlite } = openSQLite(filename);
  sqlite.prepare("PRAGMA cache_size = 8").all();
  let deleting = 0;
  let committed = 0;
  const cleaner = new SqliteEnvelopeDatabase({
    execute(sql, params = []) {
      const result = sqlite.prepare(sql).all(...params);
      // Match a content delete, not the preceding cleanup of the multi-entry indexes.
      if (sql.startsWith("DELETE FROM concord_envelope_envelopes WHERE")) {
        deleting++;
        if (committed > 0) {
          if (!fs.existsSync(`${filename}-journal`)) throw new Error("SQLite rollback journal was not created");
          fs.writeSync(1, `${crashMarker}:${committed}\n`);
          // No JS error, finally, SQLite close or explicit ROLLBACK can run.
          process.kill(process.pid, "SIGKILL");
          throw new Error("SIGKILL did not terminate the erasure worker");
        }
      }
      if (sql === "COMMIT") {
        committed += deleting;
        deleting = 0;
      }
      return result;
    },
  }, identity);
  await cleaner.closePartition(lease);
  await cleaner.erasePartition(lease);
  throw new Error("Interrupted erasure check never reached its crash point");
}

function openFile(filename: string) {
  const { driver, sqlite } = openSQLite(filename);
  const db = new SqliteEnvelopeDatabase(driver, identity);
  return {
    db,
    sqlite,
    close: async () => {
      await db.close();
      sqlite.close();
    },
  };
}

async function checkLostCommitAcknowledgement(filename: string): Promise<void> {
  const connection = openSQLite(filename);
  let failAcknowledgement = false;
  const db = new SqliteEnvelopeDatabase({
    execute(sql, params = []) {
      const rows = connection.driver.execute(sql, params);
      if (sql === "COMMIT" && failAcknowledgement) {
        failAcknowledgement = false;
        throw new Error("Commit acknowledgement lost after native COMMIT");
      }
      return rows;
    },
  }, identity);
  let lease: PartitionLease;
  try {
    lease = await db.openPartition("fault");
    const notices: unknown[] = [];
    const subscription = db.changes$.subscribe((change) => notices.push(change));
    try {
      failAcknowledgement = true;
      await expect(db.closePartition(lease)).rejects.toThrow(EnvelopeOperationUnknownError);
      expect(notices).toEqual([]);
      await expect(db.partitionState(lease.partition)).rejects.toThrow(/quarantined/);
    } finally {
      subscription.unsubscribe();
    }
  } finally {
    await db.close();
    connection.sqlite.close();
  }

  const recovered = openFile(filename);
  try {
    // Native COMMIT really persisted the state, although the adapter never received a success acknowledgement.
    expect(await recovered.db.partitionState(lease.partition)).toMatchObject({ ...lease, state: "closing" });
    await expect(recovered.db.setCheckpoint("stale", true, lease)).rejects.toThrow(StalePartitionLeaseError);
    await recovered.db.erasePartition(lease);
  } finally {
    await recovered.close();
  }
}

const holdPartition = "channel:race";
const channelMaxBytes = 4 * 1024 * 1024;
const held = { disposition: "held" as const, judgmentRevision: 2 };
const challenger = (index: number) =>
  fixture(holdPartition, 2 + index, { ms: 50_000 * (index + 1), size: 1_000, author: `challenger-${index}` });

function attemptHold(db: ConcordEnvelopeDatabase, lease: PartitionLease, index: number, stillCurrent?: () => boolean) {
  const candidate = challenger(index);
  const extra = fixture(holdPartition, 4 + index);
  return db.transition(
    {
      put: [{
        ...candidate,
        sources: [...candidate.sources, { ...candidate.sources[0], rootId: `race-${index}` }],
        relays: [...candidate.relays, { type: "returned", url: `wss://race-${index}.example` }],
      }, extra],
      mark: [{ wrapId: candidate.wrapId, expectedRevision: 1, projection: held }],
      nowMs: 1_000,
      preserveHistoryOnOverflow: true,
    },
    lease,
    stillCurrent,
  );
}

async function runHoldContender(filename: string, generation: string, process: NativeProcess): Promise<void> {
  const peer = openFile(filename);
  const lease = { partition: holdPartition, generation };
  try {
    // Warm the adapter before the race so contention is on the held transition's own BEGIN IMMEDIATE, not schema DDL.
    expect(await peer.db.partitionState(lease.partition)).toMatchObject(lease);
    const nextCommand = (reply: string) =>
      new Promise<unknown>((resolve) => {
        const command = (message: unknown) => {
          process.removeListener("disconnect", disconnected);
          resolve(message);
        };
        const disconnected = () => {
          process.removeListener("message", command);
          resolve("finish");
        };
        process.once("message", command);
        process.once("disconnect", disconnected);
        process.send!(reply);
      });
    let response = "ready";
    while (await nextCommand(response) === "hold") {
      try {
        response = (await attemptHold(peer.db, lease, 1)).status;
      } catch (error) {
        if (error instanceof Error && /database is locked/.test(error.message)) response = "SQLITE_BUSY";
        else throw error;
      }
    }
  } finally {
    await peer.close();
  }
}

function receiveContender(child: NativeChild): Promise<unknown> {
  return new Promise((resolve, reject) => {
    const settle = () => {
      clearTimeout(timer);
      child.removeListener("message", received);
      child.removeListener("exit", exited);
    };
    const received = (message: unknown) => {
      settle();
      resolve(message);
    };
    const exited = () => {
      settle();
      reject(new Error("Native contender exited without a response"));
    };
    const timer = setTimeout(() => {
      settle();
      reject(new Error("Timed out waiting for native contender"));
    }, 15_000);
    child.once("message", received);
    child.once("exit", exited);
  });
}

async function checkNativeHeldRace(filename: string, process: NativeProcess, cp: NativeChildProcess): Promise<void> {
  const { driver, sqlite } = openSQLite(filename);
  const observer = openFile(filename);
  let race: (() => Promise<void>) | undefined;
  let child: NativeChild | undefined;
  const first = new SqliteEnvelopeDatabase({
    async execute(sql, params) {
      const result = await driver.execute(sql, params);
      if (sql === "BEGIN IMMEDIATE" && race) {
        const compete = race;
        race = undefined;
        try {
          await compete();
        } catch (error) {
          await driver.execute("ROLLBACK");
          throw error;
        }
      }
      return result;
    },
  }, identity);
  try {
    const lease = await first.openPartition(holdPartition);
    const incumbent = fixture(holdPartition, 1, { ms: 1_000, size: channelMaxBytes - 1_000 });
    await first.transition({
      put: [incumbent],
      mark: [{ wrapId: incumbent.wrapId, expectedRevision: 0, projection: held }],
      nowMs: 1_000,
    }, lease);
    const targets = [challenger(0), challenger(1)];
    await first.put(targets, lease);
    await first.mark(
      targets.map(({ wrapId }) => wrapId),
      { disposition: "history", judgmentRevision: 1 },
      lease,
      0,
    );
    const readHeld = async () => (await observer.db.held(lease, { limit: 1 })).rows[0];
    expect(await readHeld()).toMatchObject({ count: 1, bytes: channelMaxBytes - 1_000 });
    const contender = child = cp.fork(process.argv[1], ["--hold-contender", filename, lease.generation]);
    expect(await receiveContender(contender)).toBe("ready");
    const runPeer = () => {
      const outcome = receiveContender(contender);
      contender.send("hold");
      return outcome;
    };
    race = async () => {
      // First owns the native write lock while a second initialized connection bypasses the in-process queue.
      expect(await runPeer()).toBe("SQLITE_BUSY");
    };
    const winner = await attemptHold(first, lease, 0);
    expect(race).toBeUndefined();
    expect(winner).toMatchObject({ status: "applied", evicted: [] });
    expect(await readHeld()).toMatchObject({ count: 2, bytes: channelMaxBytes });
    expect(await runPeer()).toBe("capacity");
    expect(await readHeld()).toMatchObject({ count: 2, bytes: channelMaxBytes });
    const row = (await observer.db.envelopes({ wrapIds: [targets[1].wrapId] }, lease, { limit: 1 })).rows[0];
    expect(row.projection).toMatchObject({ disposition: "history", judgmentRevision: 1 });
    expect(row.sources).toEqual(targets[1].sources);
    expect(row.relays).toEqual(targets[1].relays);
    const extra = fixture(holdPartition, 5);
    expect(await observer.db.has([extra.wrapId], lease)).toEqual(new Set());
    expect((await observer.db.rumors({ ids: [extra.rumorId] }, lease, { limit: 1 })).rows).toEqual([]);
  } finally {
    child?.kill();
    await Promise.all([first.close(), observer.close()]);
    sqlite.close();
  }
}

async function checkDiskRecovery(process: NativeProcess, fs: NativeFS, cp: NativeChildProcess): Promise<void> {
  const directory = fs.mkdtempSync("/tmp/opencode/concord-envelope-native-");
  const filename = `${directory}/envelopes.sqlite`;
  let old: ReturnType<typeof openFile> | undefined;
  let recovered: ReturnType<typeof openFile> | undefined;
  let final: ReturnType<typeof openFile> | undefined;
  try {
    const seed = openFile(filename);
    let lease: PartitionLease, publicLease: PartitionLease, community: string;
    try {
      expect(seed.sqlite.prepare("PRAGMA journal_mode = DELETE").get()?.journal_mode).toBe("delete");
      community = (await seed.db.communityState()).generation;
      lease = await seed.db.openPartition(privatePartition);
      publicLease = await seed.db.openPartition(publicPartition);
      await seed.db.put(Array.from({ length: seedRows }, (_, i) => fixture(privatePartition, i + 1)), lease);
      await seed.db.put([fixture(publicPartition, 1)], publicLease);
      await seed.db.setCheckpoint("writer", { progress: 9 }, lease);
      await seed.db.transition({
        takeBack: [{
          id: "scan",
          expectedRevision: null,
          record: { id: "scan", type: "scan", revision: 1, earliestMs: 0, channelId: "private" },
        }],
      }, lease);
    } finally {
      await seed.close();
    }

    old = openFile(filename);
    expect(await old.db.openPartition(privatePartition)).toEqual(lease);
    expect((await old.db.communityState()).generation).toBe(community);
    expect(await old.db.checkpoint("writer", lease)).toEqual({ progress: 9 });
    expect(await old.db.count({}, lease)).toBe(seedRows);
    const observed: unknown[] = [];
    const subscription = old.db.changes$.subscribe((change) => observed.push(change));
    let committedDeletes: number;
    try {
      const child = cp.spawnSync(process.execPath, [
        process.argv[1],
        "--interrupt-erase",
        filename,
        lease.generation,
      ], { encoding: "utf8", timeout: 15_000 });
      const marker = new RegExp(`^${crashMarker}:(\\d+)$`).exec(child.stdout?.trim() ?? "");
      if (child.error || child.signal !== "SIGKILL" || !marker) {
        throw new Error(`Erasure worker did not crash at the intended boundary: ${child.stderr}`, {
          cause: child.error,
        });
      }
      committedDeletes = Number(marker[1]);
      expect(committedDeletes).toBeGreaterThan(0);
      expect(committedDeletes).toBeLessThan(seedRows);
      // Current notifications are only shared in one JS runtime. A missed notification does not bypass the SQL fence.
      await new Promise<void>((resolve) => setTimeout(resolve, 0));
      expect(observed).toEqual([]);
    } finally {
      subscription.unsubscribe();
    }

    recovered = openFile(filename);
    expect(recovered.sqlite.prepare("PRAGMA integrity_check").get()?.integrity_check).toBe("ok");
    const privateRows = (table: string) =>
      recovered!.sqlite.prepare(
        `SELECT count(*) AS total FROM concord_envelope_${table} WHERE json_extract(row_json, '$.partition') = ?`,
      ).get(privatePartition)?.total;
    expect(await recovered.db.partitionState(privatePartition)).toMatchObject({ ...lease, state: "closing" });
    expect(await old.db.partitionState(privatePartition)).toMatchObject({ ...lease, state: "closing" });
    await expect(recovered.db.openPartition(privatePartition, true)).rejects.toThrow(StalePartitionLeaseError);
    await expect(old.db.setCheckpoint("late", true, lease)).rejects.toThrow(StalePartitionLeaseError);
    // Earlier committed deletes stand; the next deletion and its index changes must have rolled back.
    expect(privateRows("envelopes")).toBe(seedRows - committedDeletes);
    expect(privateRows("rumors")).toBe(seedRows);
    expect(privateRows("relations")).toBe(seedRows);
    expect(privateRows("checkpoints")).toBe(1);
    expect(privateRows("takeBack")).toBe(1);
    await recovered.db.erasePartition(lease);
    await recovered.db.erasePartition(lease);
    for (const table of ["envelopes", "rumors", "relations", "checkpoints", "takeBack"]) {
      expect(privateRows(table)).toBe(0);
    }
    expect(await recovered.db.count({}, publicLease)).toBe(1);
    await recovered.close();
    recovered = undefined;

    final = openFile(filename);
    expect(await final.db.partitionState(privatePartition)).toMatchObject({ ...lease, state: "erased" });
    expect((await final.db.communityState()).generation).toBe(community);
    const fresh = await final.db.openPartition(privatePartition, true);
    expect(fresh.generation).not.toBe(lease.generation);
    await expect(old.db.put([fixture(privatePartition, 81)], lease)).rejects.toThrow(StalePartitionLeaseError);
    await expect(old.db.setCheckpoint("late", true, lease)).rejects.toThrow(StalePartitionLeaseError);
    expect(await final.db.count({}, fresh)).toBe(0);
    expect(await final.db.checkpoint("writer", fresh)).toBeUndefined();
    expect(await final.db.checkpoint("late", fresh)).toBeUndefined();
    expect(await final.db.count({}, publicLease)).toBe(1);
    await checkLostCommitAcknowledgement(`${directory}/commit-ack.sqlite`);
    await checkNativeHeldRace(`${directory}/held.sqlite`, process, cp);
    console.log("SQLite on-disk reopen, stale-writer fencing, crash rollback, lost COMMIT, and held race passed");
  } finally {
    await Promise.all([old?.close(), recovered?.close(), final?.close()]);
    fs.rmSync(directory, { recursive: true, force: true });
  }
}

if (!("Deno" in globalThis)) {
  // Dynamic specifiers avoid a Node type dependency for the standard Deno test task.
  const processModule: string = "node:process", fsModule: string = "node:fs", cpModule: string = "node:child_process";
  const process = (await import(processModule)).default as NativeProcess;
  const fs = await import(fsModule) as NativeFS;
  if (process.argv[2] === "--interrupt-erase") {
    await killDuringErasure(process.argv[3], { partition: privatePartition, generation: process.argv[4] }, process, fs);
  } else if (process.argv[2] === "--hold-contender") {
    await runHoldContender(process.argv[3], process.argv[4], process);
  } else {
    await checkDiskRecovery(process, fs, await import(cpModule) as NativeChildProcess);
  }
}
