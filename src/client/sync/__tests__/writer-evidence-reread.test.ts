import { expect } from "@std/expect";
import { it } from "@std/testing/bdd";
import { EventStore, logger } from "applesauce-core";
import { RelayPool, type RelayPoolOptions } from "applesauce-relay";
import { BehaviorSubject } from "rxjs";
import { createCommunity } from "@/helpers/community.ts";
import { deriveConcordKeys } from "@/helpers/keys.ts";
import type { ConcordSyncPhase, JoinMaterial } from "@/types.ts";
import { StreamSigners } from "@/client/runtime/auth.ts";
import { asValueStream } from "@/client/runtime/value-stream.ts";
import { SyncScheduler } from "@/client/sync/scheduler.ts";
import { WriterEvidenceReread } from "@/client/sync/writer-evidence-reread.ts";

const channelId = "12".repeat(32);

/** A relay socket that answers every REQ with EOSE. */
class EoseSocket {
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
    const [verb, id] = JSON.parse(data);
    if (verb === "REQ") queueMicrotask(() => this.onmessage?.({ data: JSON.stringify(["EOSE", id]) }));
  }
  close(): void {
    this.readyState = 3;
    this.onclose?.({ wasClean: true, code: 1000 });
  }
}

async function fixture() {
  const { material } = await createCommunity({ ownerPubkey: "01".repeat(32), name: "Test", relays: [] });
  const keys = deriveConcordKeys(material, []);
  const material$ = new BehaviorSubject<JoinMaterial>(material);
  const phase$ = new BehaviorSubject<ConcordSyncPhase>("live");
  const store = new EventStore();
  const scheduler = new SyncScheduler();
  const stopped = new AbortController();
  let scheduled = 0;
  let waitForView = () => Promise.resolve();
  const pool = new RelayPool({ WebSocket: EoseSocket as unknown as RelayPoolOptions["WebSocket"], keepAlive: 0 });
  const reread = new WriterEvidenceReread<string, never>({
    source: {
      scheduler: {
        schedule: (priority, task, signal) => {
          scheduled++;
          return scheduler.schedule(priority, task, signal);
        },
      },
      sync: {
        signal: new AbortController().signal,
        pool,
        signers: new StreamSigners(),
        eventStore: store,
        relays: ["wss://relay.test/"],
        logger: logger.extend("reread-test"),
        decodeLogger: logger.extend("reread-test:decode"),
      },
      wraps: store,
    },
    ingress: { retainAccess: () => Promise.resolve(false), route: () => Promise.resolve() },
    runtime: { material: asValueStream(material$), authorityPhase: asValueStream(phase$) },
    work: {
      get disposed() {
        return stopped.signal.aborted;
      },
      sealed: false,
      signal: stopped.signal,
    },
    evidence: {
      planes: () => new Map(),
      open: () => undefined,
      record: () => {},
      snapshot: (id) => `complete:${id}`,
    },
    keys: () => keys,
    changes$: phase$,
    waitForAuthorityView: () => waitForView(),
  });
  return {
    reread,
    material,
    material$,
    phase$,
    scheduled: () => scheduled,
    holdView: (hold: () => Promise<void>) => waitForView = hold,
    close: () => {
      stopped.abort();
      pool.close();
      scheduler.dispose();
      store.dispose();
    },
  };
}

it("judges the complete-read snapshot only after the accepted view catches up at the same coordinate", async () => {
  const f = await fixture();
  try {
    expect(await f.reread.reread(channelId, new AbortController().signal)).toBe(`complete:${channelId}`);
    expect(f.scheduled()).toBe(1);

    // A Refounding installed while waiting for the authority view abandons the reread.
    f.holdView(() => {
      f.material$.next({ ...f.material, root_epoch: f.material.root_epoch + 1 });
      return Promise.resolve();
    });
    expect(await f.reread.reread(channelId, new AbortController().signal)).toBeUndefined();
  } finally {
    f.close();
  }
});

it("does not schedule a reread outside the live authority phase or after the writers stop", async () => {
  const f = await fixture();
  try {
    f.phase$.next("syncing");
    expect(await f.reread.reread(channelId, new AbortController().signal)).toBeUndefined();
    f.phase$.next("live");
    const aborted = new AbortController();
    aborted.abort();
    expect(await f.reread.reread(channelId, aborted.signal)).toBeUndefined();
    expect(f.scheduled()).toBe(0);
  } finally {
    f.close();
  }
});
