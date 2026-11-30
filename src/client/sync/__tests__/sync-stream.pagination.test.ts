import { expect } from "@std/expect";
import { it } from "@std/testing/bdd";
import { EventMemory, EventStore, logger } from "applesauce-core";
import type { NostrEvent } from "applesauce-core/helpers/event";
import type { Filter } from "applesauce-core/helpers/filter";
import { getSeenRelays } from "applesauce-core/helpers/relays";
import { RelayPool, type RelayPoolOptions } from "applesauce-relay";
import { PrivateKeySigner } from "applesauce-signers";
import { defer, from, Observable, throwError } from "rxjs";
import { StreamSigners } from "@/client/runtime/auth.ts";
import { settle } from "@/client/__tests__/settle.ts";
import { streamAuthorBatch, streamAuthorIngress, SyncStreamError } from "@/client/sync/sync-stream.ts";
import { createCommunity } from "@/helpers/community.ts";
import { deriveConcordKeys, wrapForTarget } from "@/helpers/keys.ts";
import { bindToChannel } from "@/operations/channel.ts";

const RELAY = "wss://pagination.test/";

async function fixture(seconds: number[], maxLimit: number | null = 64) {
  const signer = new PrivateKeySigner(new Uint8Array(32).fill(51));
  const genesis = await createCommunity({ ownerPubkey: await signer.getPublicKey(), name: "pagination", relays: [] });
  const channelId = genesis.generalChannelId;
  const keys = deriveConcordKeys(genesis.material, [{ channel_id: channelId, name: "general", private: false }]);
  const channel = keys.channels.get(channelId)!;
  const outerSigner = new PrivateKeySigner(channel.sk);
  const database = new EventMemory();
  const wraps: NostrEvent[] = [];
  for (const [index, second] of seconds.entries()) {
    const { wrap } = await wrapForTarget(
      keys,
      { plane: "channel", channelId },
      signer,
      await bindToChannel(channelId, genesis.material.root_epoch)({
        kind: 9,
        created_at: 0,
        tags: [],
        content: `message-${index}`,
      }),
    );
    const signed = await outerSigner.signEvent({ ...wrap, created_at: second });
    database.add(signed);
    wraps.push(signed);
  }
  const store = new EventStore();
  const requests: Filter[] = [];
  const retained = new Set<string>();
  const sightings: string[][] = [];
  let read = (_url: string, filters: Filter[]) => from(database.getByFilters(filters));
  const pool = {
    relay: (url: string) => ({
      url,
      getLimitations: async () => maxLimit === null ? null : { max_limit: maxLimit },
      request: (filters: Filter[]) =>
        defer(() => {
          requests.push(...filters);
          return read(url, filters);
        }),
    }),
  } as unknown as RelayPool;
  const ctx = {
    pool,
    eventStore: store,
    signers: new StreamSigners(),
    signal: new AbortController().signal,
    relays: [RELAY],
    logger: logger.extend("pagination"),
    decodeLogger: logger.extend("pagination:decode"),
    route: (_info: unknown, event: { wrapId: string }, report?: (outcome: "retained") => void, wire?: NostrEvent) => {
      retained.add(event.wrapId);
      sightings.push([...getSeenRelays(wire!) ?? []]);
      report?.("retained");
    },
  };
  return {
    ctx,
    keys,
    channel,
    store,
    requests,
    retained,
    sightings,
    wraps,
    database,
    setRead: (next: typeof read) => read = next,
  };
}

it("completes an ordinary full 64-event page spanning distinct seconds", async () => {
  const f = await fixture(Array.from({ length: 64 }, (_, index) => 1_700_000_000 + index));
  try {
    const batch = await streamAuthorBatch(f.ctx, [f.channel.pk], f.keys.planes, { requireAcknowledgment: true });
    expect(batch.complete).toBe(true);
    expect(f.retained.size).toBe(64);
    expect(f.requests[1]).toMatchObject({ until: 1_700_000_000, limit: 64 });
    expect(f.requests.every((query) => query.since === undefined)).toBe(true);
    expect(f.requests.length).toBeLessThan(5);
  } finally {
    f.store.dispose();
  }
});

for (const mode of ["finite", "incoming", "proof"] as const) {
  it(`honors the published loader's NIP-11 max_limit for ${mode} reads`, async () => {
    const f = await fixture([1_700_000_004, 1_700_000_003, 1_700_000_002, 1_700_000_001], 2);
    const ingress = streamAuthorIngress(f.ctx, [f.channel.pk], f.keys.planes, {
      maxPending: 16,
      requireAcknowledgment: true,
      ...(mode === "proof" ? { proof: { select: () => true, maxScannedPerRelay: 32 } } : {}),
    }, mode === "incoming" ? "incoming" : "finite");
    const signals = ingress.events$.subscribe();
    try {
      const batch = await ingress.settled;
      expect(batch.complete).toBe(true);
      expect(f.retained.size).toBe(4);
      expect(f.requests.length).toBeGreaterThan(2);
      expect(f.requests.every((query) => query.limit === 2 && query.since === undefined)).toBe(true);
    } finally {
      signals.unsubscribe();
      f.store.dispose();
    }
  });
}

it("continues to older data after a native incomplete boundary without throwing SyncStreamError", async () => {
  const f = await fixture([...Array(65).fill(1_700_000_001), 1_700_000_000]);
  try {
    const batch = await streamAuthorBatch(f.ctx, [f.channel.pk], f.keys.planes, { requireAcknowledgment: true });
    expect(batch.complete).toBe(false);
    expect(batch.relays[RELAY].state).toBe("incomplete");
    expect(batch.relays[RELAY].error).toBeUndefined();
    expect(f.retained.size).toBe(65);
    expect(f.retained.has(f.wraps.at(-1)!.id)).toBe(true);
    expect(f.requests.every((query) => query.since === undefined)).toBe(true);
  } finally {
    f.store.dispose();
  }
});

for (const name of ["Error", "AuthRequiredError"] as const) {
  it(`preserves admitted partial results and reports a genuine native ${name}`, async () => {
    const f = await fixture([1_700_000_001, 1_700_000_000]);
    const error = new Error("relay read failed");
    error.name = name;
    f.setRead((_url, filters) =>
      filters[0].until === undefined ? from(f.database.getByFilters(filters)) : throwError(() => error)
    );
    try {
      const failure = await streamAuthorBatch(f.ctx, [f.channel.pk], f.keys.planes).catch((cause) => cause);
      expect(failure).toBeInstanceOf(SyncStreamError);
      expect(failure.batch.relays[RELAY].state).toBe("error");
      expect(failure.batch.relays[RELAY].error).toBe(error);
      expect(failure.batch.complete).toBe(false);
      expect(f.retained.size).toBe(2);
      expect(f.requests).toHaveLength(2);
    } finally {
      f.store.dispose();
    }
  });
}

it("recovers an omitted oldest-second event before the SDK advances past a saturated page", async () => {
  const f = await fixture([...Array(50).fill(1_700_000_001), ...Array(15).fill(1_700_000_000)]);
  try {
    const batch = await streamAuthorBatch(f.ctx, [f.channel.pk], f.keys.planes, { requireAcknowledgment: true });
    expect(batch.complete).toBe(true);
    expect(batch.confirmedRetained).toBe(65);
    expect(f.retained.size).toBe(65);
    expect(f.requests.length).toBeLessThan(5);
  } finally {
    f.store.dispose();
  }
});

it("never certifies 64 of 65 same-second events as complete and does not expand indefinitely", async () => {
  const f = await fixture(Array(65).fill(1_700_000_000));
  try {
    const batch = await streamAuthorBatch(f.ctx, [f.channel.pk], f.keys.planes);
    expect(batch.complete).toBe(false);
    expect(batch.confirmedRetained).toBe(64);
    expect(batch.relays[RELAY].state).toBe("incomplete");
    expect(batch.relays[RELAY].incomplete).toEqual({ reason: "boundary", timestamp: 1_700_000_000 });
    expect(batch.relays[RELAY].error).toBeUndefined();
    expect(f.retained.size).toBe(64);
    expect(f.requests.length).toBeLessThan(5);
  } finally {
    f.store.dispose();
  }
});

it("does not promote a saturated boundary to clean incoming authority coverage", async () => {
  const f = await fixture(Array(3).fill(1_700_000_000));
  const clean: string[] = [];
  const ingress = streamAuthorIngress(f.ctx, [f.channel.pk], f.keys.planes, { maxPending: 2 }, "incoming");
  const subscription = ingress.events$.subscribe((signal) => {
    if (signal.type === "clean-relay") clean.push(signal.relay);
  });
  try {
    const batch = await ingress.settled;
    expect(batch.complete).toBe(false);
    expect(batch.relays[RELAY].state).toBe("incomplete");
    expect(batch.relays[RELAY].error).toBeUndefined();
    expect(f.retained.size).toBe(2);
    expect(clean).toEqual([]);
  } finally {
    subscription.unsubscribe();
    f.store.dispose();
  }
});

it("keeps one relay's unresolved boundary isolated from another relay's complete coverage", async () => {
  const f = await fixture(Array(65).fill(1_700_000_000));
  const empty = "wss://empty-pagination.test/";
  f.ctx.relays = [RELAY, empty];
  f.setRead((url, filters) => from(url === empty ? [] : f.database.getByFilters(filters)));
  try {
    const batch = await streamAuthorBatch(f.ctx, [f.channel.pk], f.keys.planes);
    expect(batch.complete).toBe(false);
    expect(batch.relays[RELAY].state).toBe("incomplete");
    expect(batch.relays[RELAY].error).toBeUndefined();
    expect(batch.relays[empty].state).toBe("complete");
    expect(f.retained.size).toBe(32);
    expect(f.sightings.every((relays) => relays.length === 1 && relays[0] === RELAY)).toBe(true);
  } finally {
    f.store.dispose();
  }
});

it("cancels a silent boundary request without waiting for it or certifying coverage", async () => {
  const f = await fixture([1_700_000_001, 1_700_000_000]);
  const cancel = new AbortController();
  let closed = false;
  f.setRead((_url, filters) =>
    filters[0].until === undefined ? from(f.database.getByFilters(filters)) : new Observable<NostrEvent>(() => {
      cancel.abort();
      return () => closed = true;
    })
  );
  try {
    const batch = await streamAuthorBatch(
      { ...f.ctx, signal: cancel.signal },
      [f.channel.pk],
      f.keys.planes,
      { maxPending: 2 },
    );
    expect(batch.cancelled).toBe(true);
    expect(batch.complete).toBe(false);
    expect(closed).toBe(true);
    expect(f.retained.size).toBe(2);
  } finally {
    f.store.dispose();
  }
});

it("preserves native best-effort coverage when an unadvertised cap hides same-second history", async () => {
  const f = await fixture(Array(5).fill(1_700_000_000), null);
  f.setRead((_url, filters) => from(f.database.getByFilters(filters).slice(0, 2)));
  try {
    const batch = await streamAuthorBatch(f.ctx, [f.channel.pk], f.keys.planes, { maxPending: 4 });
    // Native "complete" is best effort, not evidence that all five events exist locally.
    expect(batch.complete).toBe(true);
    expect(batch.relays[RELAY].state).toBe("complete");
    expect(f.retained.size).toBe(2);
    expect(f.requests).toHaveLength(3);
  } finally {
    f.store.dispose();
  }
});

it("preserves the installed loader's ordinary unsaturated singleton completion without a NIP11 barrier", async () => {
  const f = await fixture([1_700_000_000], null);
  try {
    const batch = await streamAuthorBatch(f.ctx, [f.channel.pk], f.keys.planes);
    expect(f.retained.size).toBe(1);
    expect(batch.complete).toBe(true);
    expect(batch.relays[RELAY].state).toBe("complete");
  } finally {
    f.store.dispose();
  }
});

it("drains persistence of fresh exact-boundary arrivals before issuing the next page", async () => {
  const f = await fixture([1_700_000_002, 1_700_000_002, 1_700_000_002, 1_700_000_001, 1_700_000_001]);
  const firstPage = new Set(f.database.getByFilters({ limit: 4 }).map((wire) => wire.id));
  const omitted = f.wraps.find((wire) => !firstPage.has(wire.id))!;
  let entered!: () => void;
  let release!: () => void;
  const blocked = new Promise<void>((resolve) => entered = resolve);
  const gate = new Promise<void>((resolve) => release = resolve);
  const route = f.ctx.route;
  f.ctx.route = async (...args: Parameters<typeof route>) => {
    if (args[1].wrapId === omitted.id) {
      entered();
      await gate;
    }
    route(...args);
  };
  const load = streamAuthorBatch(f.ctx, [f.channel.pk], f.keys.planes, { maxPending: 4 });
  try {
    await blocked;
    const requests = f.requests.length;
    await settle();
    expect(f.requests.length).toBe(requests);
    expect(f.retained.size).toBe(4);
    release();
    expect((await load).complete).toBe(true);
    expect(f.retained.size).toBe(5);
  } finally {
    release();
    await load;
    f.store.dispose();
  }
});

for (const violation of ["count", "bytes"] as const) {
  it(`bounds raw native page ${violation} before accepting excess input`, async () => {
    const f = await fixture([1_700_000_001, 1_700_000_000]);
    f.setRead((_url, filters) => {
      if (filters[0].until === undefined) return from(f.database.getByFilters(filters));
      const oldest = f.wraps[1];
      return from(
        violation === "count" ? [oldest, oldest, oldest] : [{ ...oldest, content: "x".repeat(10_000) }],
      );
    });
    try {
      const failure = await streamAuthorBatch(f.ctx, [f.channel.pk], f.keys.planes, {
        maxPending: 2,
        maxPendingBytes: 8192,
      }).catch((cause) => cause);
      expect(failure).toBeInstanceOf(SyncStreamError);
      expect(failure.batch.complete).toBe(false);
      expect(f.retained.size).toBe(2);
      expect(f.requests).toHaveLength(2);
      expect(failure.batch.arrivals).toBeLessThanOrEqual(4);
    } finally {
      f.store.dispose();
    }
  });
}

for (const ending of ["EOSE", "CLOSED"] as const) {
  it(`requires actual EOSE on the SDK boundary read, not ${ending === "EOSE" ? "just its first page" : "CLOSED"}`, async () => {
    const f = await fixture([1_700_000_001, 1_700_000_000]);
    let requests = 0;
    class Socket {
      readyState = 0;
      onopen?: () => void;
      onmessage?: (event: { data: string }) => void;
      onclose?: (event: { wasClean: boolean; code: number }) => void;
      constructor(_url: string) {
        queueMicrotask(() => {
          this.readyState = 1;
          this.onopen?.();
        });
      }
      send(data: string): void {
        const [verb, id, query] = JSON.parse(data);
        if (verb !== "REQ") return;
        requests++;
        queueMicrotask(() => {
          for (const event of f.database.getByFilters(query)) {
            this.onmessage?.({ data: JSON.stringify(["EVENT", id, event]) });
          }
          this.onmessage?.({
            data: JSON.stringify(
              query.until !== undefined && ending === "CLOSED" ? ["CLOSED", id, "done"] : ["EOSE", id],
            ),
          });
        });
      }
      close(): void {
        this.readyState = 3;
        this.onclose?.({ wasClean: true, code: 1000 });
      }
    }
    const pool = new RelayPool({ WebSocket: Socket as unknown as RelayPoolOptions["WebSocket"], keepAlive: 0 });
    pool.relay(RELAY).getLimitations = async () => ({ max_limit: 2 });
    try {
      const load = streamAuthorBatch(
        { ...f.ctx, pool },
        [f.channel.pk],
        f.keys.planes,
        { maxPending: 2 },
      );
      if (ending === "EOSE") {
        expect((await load).complete).toBe(true);
        expect(requests).toBeGreaterThan(1);
        expect(requests).toBeLessThan(5);
      } else {
        const failure = await load.catch((cause) => cause);
        expect(failure).toBeInstanceOf(SyncStreamError);
        expect(failure.batch.complete).toBe(false);
        expect(requests).toBe(2);
      }
      expect(f.retained.size).toBe(2);
    } finally {
      pool.close();
      f.store.dispose();
    }
  });
}
