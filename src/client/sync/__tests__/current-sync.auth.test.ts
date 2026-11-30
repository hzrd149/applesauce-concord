import { expect } from "@std/expect";
import { it } from "@std/testing/bdd";
import { EventStore, logger } from "applesauce-core";
import type { NostrEvent } from "applesauce-core/helpers/event";
import type { Filter } from "applesauce-core/helpers/filter";
import type { RelayPool } from "applesauce-relay";
import { PrivateKeySigner } from "applesauce-signers";
import { BehaviorSubject, Observable, Subject } from "rxjs";
import { StreamSigners } from "@/client/runtime/auth.ts";
import { valueStream } from "@/client/runtime/value-stream.ts";
import { CurrentSync } from "@/client/sync/current-sync.ts";
import { createLegacyCommunity } from "@/helpers/__tests__/test-utils.ts";

it("keeps current startup usable after read-only live AUTH refusal without claiming authority or coverage", async () => {
  const signer = new PrivateKeySigner(new Uint8Array(32).fill(95));
  const self = await signer.getPublicKey();
  const genesis = await createLegacyCommunity({ ownerPubkey: self, name: "live isolation", relays: [] });
  const material = new BehaviorSubject(genesis.material);
  const eventStore = new EventStore();
  const live = new Subject<NostrEvent>();
  const status$ = new BehaviorSubject({});
  let activeReads = 0;
  let opened!: () => void;
  const ready = new Promise<void>((resolve) => opened = resolve);
  const refused = new Error("auth-required: read-only Control");
  const pool = {
    status$,
    subscription: (_relays: string[], filters: Filter[]) =>
      new Observable<NostrEvent>((observer) => {
        if (filters[0].authors?.includes("control")) {
          observer.error(refused);
          return;
        }
        return live.subscribe(observer);
      }),
    relay: (url: string) => ({
      url,
      request: () =>
        new Observable<NostrEvent>(() => {
          activeReads++;
          return () => activeReads--;
        }),
    }),
  } as unknown as RelayPool;
  const errors: unknown[] = [];
  const engine = new CurrentSync({
    terminalReady: () => Promise.resolve(),
    transport: {
      pool,
      eventStore,
      signers: new StreamSigners(),
      relays: ["wss://strict.test/"],
      logger,
      decodeLogger: logger,
      signal: new AbortController().signal,
    },
    ingress: { route: (_info, _event, report) => report?.("retained") },
    walkInputs: () => ({ self, signer }),
    material$: valueStream(() => material.value, material),
    routes: () => ({
      live: ["control", "channel", "guestbook"],
      auth: ["channel", "guestbook"],
      data: new Map(),
      relays: ["wss://strict.test/"],
    }),
    startupSigner: () => signer,
    startup: { prepare() {}, opened, keys() {}, adopted() {}, settled() {} },
    resolveControl: async () => [],
    onEpoch: async () => "settled",
    routeIncoming: (_info, _event, report) => report?.("retained"),
    ingestLive: () => {
      engine.markProjection();
      engine.observeProjection(true);
    },
  });
  engine.events$.subscribe((event) => {
    if (event.type === "live-error") errors.push(event.cause);
  });
  const starting = engine.start();
  try {
    await ready;
    expect(errors).toEqual([refused]);
    expect(live.observed).toBe(true);
    live.next({ id: "accepted-current-projection" } as NostrEvent);
    await starting;
    expect(engine.usable$.value).toBe(true);
    expect(engine.phase$.value).toBe("live");
    expect(engine.authorityPhase$.value).toBe("syncing");
    expect(engine.authoritative$.value).toBe(false);
    expect(engine.coverage$.value.size).toBe(0);
    expect(activeReads).toBeGreaterThan(0);
  } finally {
    engine.dispose();
    await starting;
    await engine.drain();
    expect(activeReads).toBe(0);
    expect(live.observed).toBe(false);
    expect(status$.observed).toBe(false);
    material.complete();
    eventStore.dispose();
  }
});
