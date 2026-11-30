import { expect } from "@std/expect";
import { it } from "@std/testing/bdd";
import { EventMemory, EventStore, logger } from "applesauce-core";
import type { NostrEvent } from "applesauce-core/helpers/event";
import type { Filter } from "applesauce-core/helpers/filter";
import { getSeenRelays } from "applesauce-core/helpers/relays";
import type { RelayPool } from "applesauce-relay";
import { PrivateKeySigner } from "applesauce-signers";
import { defer, finalize, from, Subject } from "rxjs";
import { settle, waitFor } from "@/client/__tests__/settle.ts";
import { StreamSigners } from "@/client/runtime/auth.ts";
import { DataSync } from "@/client/sync/data-sync.ts";
import type { StreamBatch, StreamSyncContext } from "@/client/sync/sync-stream.ts";
import type { PlaneInfo } from "@/helpers/keys.ts";
import { sealRumor, toRumor, wrapSeal } from "@/operations/gift-wrap.ts";

const HEALTHY = "wss://healthy.test/";
const SILENT = "wss://silent.test/";

async function fixture() {
  const signer = new PrivateKeySigner(new Uint8Array(32).fill(7));
  const stream = new PrivateKeySigner(new Uint8Array(32).fill(8));
  const author = await stream.getPublicKey();
  const channel = "11".repeat(32);
  const convKey = new Uint8Array(32).fill(9);
  const rumor = await toRumor(signer)({
    kind: 9,
    created_at: 100,
    content: "source progress",
    tags: [["channel", channel], ["epoch", "0"]],
  });
  const seal = await sealRumor(convKey, signer)(rumor);
  const wrap = await wrapSeal(new Uint8Array(32).fill(8), convKey)(seal);
  const plane: PlaneInfo = { type: "channel", channelId: channel, epoch: 0, convKey };
  return { author, wrap, plane };
}

it("retains late source evidence without claiming all-relay completion early", async () => {
  const { author, wrap, plane } = await fixture();
  const healthy = new EventMemory();
  healthy.add(wrap);
  const silent = new Subject<NostrEvent>();
  let active = 0;
  const eventStore = new EventStore();
  const seen: string[][] = [];
  const latest: StreamBatch[] = [];
  const completed: StreamBatch[] = [];
  const ctx: StreamSyncContext = {
    eventStore,
    signal: new AbortController().signal,
    relays: [HEALTHY, SILENT],
    signers: new StreamSigners(),
    logger: logger.extend("source-test"),
    decodeLogger: logger.extend("source-test:decode"),
    pool: {
      relay: (url: string) => ({
        url,
        getLimitations: async () => ({ max_limit: 500 }),
        request: (filters: Filter[]) =>
          defer(() => {
            active++;
            const source = url === HEALTHY ? from(healthy.getByFilters(filters)) : silent;
            return source.pipe(finalize(() => active--));
          }),
      }),
    } as unknown as RelayPool,
    route: (_plane, _decoded, report, wire) => {
      // The exact same wrap from a second relay still carries a separate observation.
      seen.push([wire!.id, ...getSeenRelays(wire!) ?? []]);
      report?.("retained");
    },
  };
  const sync = new DataSync(() => ctx, (_author, batch) => {
    if (batch) completed.push(batch);
  });
  const progress = sync.progress$.subscribe(({ batch }) => latest.push(batch));
  try {
    const run = sync.enqueue([author], new Map([[author, plane]]), "current");
    await waitFor(() => latest.some((batch) => batch.relays[HEALTHY]?.state === "complete"));
    expect(seen).toHaveLength(1);
    expect(completed).toHaveLength(0);
    expect(latest.every((batch) => !batch.complete)).toBe(true);
    expect(latest.at(-1)?.relays[SILENT]?.state).not.toBe("complete");
    silent.next(wrap);
    silent.complete();
    await run;
    expect(seen).toHaveLength(2);
    expect(seen.map((entry) => entry.slice(1))).toEqual([[HEALTHY], [SILENT]]);
    expect(completed.at(-1)?.complete).toBe(true);
    expect(completed.at(-1)?.confirmedRetained).toBe(2);
    expect(Object.keys(completed.at(-1)!.relays).sort()).toEqual([HEALTHY, SILENT].sort());
  } finally {
    progress.unsubscribe();
    sync.cancel();
    silent.complete();
    await sync.drain();
    eventStore.dispose();
    expect(active).toBe(0);
  }
});

it("cancels pending source jobs but drains already-admitted writes before disposal completes", async () => {
  const { author, wrap, plane } = await fixture();
  const rows = new EventMemory();
  rows.add(wrap);
  let release!: () => void;
  const held = new Promise<void>((resolve) => release = resolve);
  let entered!: () => void;
  const writing = new Promise<void>((resolve) => entered = resolve);
  const silent = new Subject<NostrEvent>();
  const eventStore = new EventStore();
  let active = 0;
  const final: StreamBatch[] = [];
  const ctx: StreamSyncContext = {
    eventStore,
    signal: new AbortController().signal,
    relays: [HEALTHY, SILENT],
    signers: new StreamSigners(),
    logger: logger.extend("source-drain"),
    decodeLogger: logger.extend("source-drain:decode"),
    pool: {
      relay: (url: string) => ({
        url,
        getLimitations: async () => ({ max_limit: 500 }),
        request: (filters: Filter[]) =>
          defer(() => {
            active++;
            return (url === HEALTHY ? from(rows.getByFilters(filters)) : silent).pipe(finalize(() => active--));
          }),
      }),
    } as unknown as RelayPool,
    route: async (_plane, _decoded, report) => {
      entered();
      await held;
      report?.("retained");
    },
  };
  const sync = new DataSync(() => ctx, (_author, batch) => {
    if (batch) final.push(batch);
  });
  try {
    const run = sync.enqueue([author], new Map([[author, plane]]), "current").catch((error: unknown) => error);
    await writing;
    sync.cancel();
    let drained = false;
    const drain = sync.drain().then(() => drained = true);
    await settle();
    expect(drained).toBe(false);
    release();
    await run;
    await drain;
    expect(final.at(-1)?.complete).toBe(false);
    expect(final.at(-1)?.cancelled).toBe(true);
    expect(active).toBe(0);
  } finally {
    release();
    sync.cancel();
    silent.complete();
    await sync.drain();
    eventStore.dispose();
  }
});

it("bounds descriptors without putting their relay sources behind a shared gate", async () => {
  const eventStore = new EventStore();
  let active = 0;
  const silent = new Subject<NostrEvent>();
  const relays = Array.from({ length: 64 }, (_, n) => `wss://source-${n}.test/`);
  const ctx: StreamSyncContext = {
    eventStore,
    signal: new AbortController().signal,
    relays,
    signers: new StreamSigners(),
    logger: logger.extend("source-bound"),
    decodeLogger: logger.extend("source-bound:decode"),
    pool: {
      relay: (url: string) => ({
        url,
        request: () =>
          defer(() => {
            active++;
            return silent.pipe(finalize(() => active--));
          }),
      }),
    } as unknown as RelayPool,
    route: () => {},
  };
  const author = "11".repeat(32);
  const sync = new DataSync(() => ctx, () => {});
  try {
    const run = sync.enqueue([author], new Map([[author, { type: "channel", convKey: new Uint8Array(32) }]]), "current")
      .catch((error: unknown) => error);
    await settle();
    // Descriptor bounds are not a claim of a global relay or ingress-memory cap.
    expect(active).toBe(relays.length);
    const excess = Array.from({ length: 256 }, (_, n) => n.toString(16).padStart(64, "0"));
    await expect(sync.enqueue(excess, new Map(), "history")).rejects.toThrow("queue full");
    expect(active).toBe(relays.length);
    sync.cancel();
    await run;
    await sync.drain();
    expect(active).toBe(0);
  } finally {
    sync.cancel();
    silent.complete();
    await sync.drain();
    eventStore.dispose();
  }
});

it("reads older source history after unknown-cap short pages with the installed loader", async () => {
  const { author, wrap, plane } = await fixture();
  const signer = new PrivateKeySigner(new Uint8Array(32).fill(8));
  const older = await signer.signEvent({
    kind: wrap.kind,
    content: wrap.content,
    tags: wrap.tags,
    created_at: wrap.created_at - 100,
  });
  const rows = new EventMemory();
  rows.add(wrap);
  rows.add(older);
  const eventStore = new EventStore();
  const retained: string[] = [];
  const reports: StreamBatch[] = [];
  const failures: unknown[] = [];
  const ctx: StreamSyncContext = {
    eventStore,
    signal: new AbortController().signal,
    relays: [HEALTHY],
    signers: new StreamSigners(),
    logger: logger.extend("source-incomplete"),
    decodeLogger: logger.extend("source-incomplete:decode"),
    pool: {
      relay: (url: string) => ({
        url,
        // Distinct-second short pages must not stop the walk before its older rows.
        request: (filters: Filter[]) => from(rows.getByFilters(filters).slice(0, 1)),
      }),
    } as unknown as RelayPool,
    route: (_plane, event, report) => {
      retained.push(event.wrapId);
      report?.("retained");
    },
  };
  const sync = new DataSync(() => ctx, (_author, batch, error) => {
    if (batch) reports.push(batch);
    failures.push(error);
  });
  try {
    await sync.enqueue([author], new Map([[author, plane]]), "current");
    expect(retained).toEqual([wrap.id, older.id]);
    expect(reports.at(-1)?.complete).toBe(true);
    expect(reports.at(-1)?.relays[HEALTHY]?.state).toBe("complete");
    expect(failures).toEqual([undefined]);
    await sync.enqueue([author], new Map([[author, plane]]), "current");
    expect(retained).toEqual([wrap.id, older.id]); // A genuinely completed coordinate remains success-cached.
  } finally {
    sync.cancel();
    await sync.drain();
    eventStore.dispose();
  }
});

it("a healthy sibling retains data before a never-completing first source settles", async () => {
  const { author, wrap, plane } = await fixture();
  const rows = new EventMemory();
  rows.add(wrap);
  const silent = new Subject<NostrEvent>();
  const eventStore = new EventStore();
  const requested: string[] = [];
  const completed: StreamBatch[] = [];
  let retained = 0;
  const ctx: StreamSyncContext = {
    eventStore,
    signal: new AbortController().signal,
    relays: [SILENT, HEALTHY],
    signers: new StreamSigners(),
    logger: logger.extend("source-two-slot"),
    decodeLogger: logger.extend("source-two-slot:decode"),
    pool: {
      relay: (url: string) => ({
        url,
        getLimitations: async () => ({ max_limit: 500 }),
        request: (filters: Filter[]) =>
          defer(() => {
            requested.push(url);
            return url === HEALTHY ? from(rows.getByFilters(filters)) : silent;
          }),
      }),
    } as unknown as RelayPool,
    route: (_plane, _event, report) => {
      retained++;
      report?.("retained");
    },
  };
  const sync = new DataSync(() => ctx, (_author, batch) => {
    if (batch) completed.push(batch);
  });
  try {
    const run = sync.enqueue([author], new Map([[author, plane]]), "current");
    await settle();
    expect(requested).toContain(SILENT);
    expect(requested).toContain(HEALTHY);
    expect(retained).toBe(1);
    expect(completed).toHaveLength(0);
    silent.complete();
    await run;
    expect(retained).toBe(1);
    expect(completed.at(-1)?.complete).toBe(true);
    expect(completed.at(-1)?.relays[HEALTHY]?.state).toBe("complete");
  } finally {
    sync.cancel();
    silent.complete();
    await sync.drain();
    eventStore.dispose();
  }
});
