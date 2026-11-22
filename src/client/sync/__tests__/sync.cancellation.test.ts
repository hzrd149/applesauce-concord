import { expect } from "@std/expect";
import { describe, it } from "@std/testing/bdd";
import { EventStore, logger } from "applesauce-core";
import type { NostrEvent } from "applesauce-core/helpers/event";
import type { RelayPool } from "applesauce-relay";
import { PrivateKeySigner } from "applesauce-signers";
import { EMPTY, Observable, type Subscriber } from "rxjs";

import { createCommunity } from "../../../helpers/community.ts";
import { decoded } from "../../../helpers/__tests__/test-utils.ts";
import { foldControl } from "../../../helpers/control.ts";
import { channelEpochOf, deriveConcordKeys, wrapForTarget } from "../../../helpers/keys.ts";
import { bindToChannel } from "../../../operations/channel.ts";
import { trackedAbort } from "../../__tests__/abort-tracking.ts";
import { StreamSigners } from "../../runtime/auth.ts";
import { syncAuthors, type SyncContext } from "../sync.ts";

async function fixture() {
  let open = 0;
  const subscribers: Subscriber<NostrEvent>[] = [];
  const pool = {
    relay: (url: string) => ({
      url,
      getSupported: () => [],
      request: () =>
        new Observable<NostrEvent>((subscriber) => {
          open++;
          subscribers.push(subscriber);
          return () => open--;
        }),
      sync: () => EMPTY,
    }),
  } as unknown as RelayPool;
  const signer = new PrivateKeySigner(new Uint8Array(32).fill(7));
  const owner = await signer.getPublicKey();
  const { material, controlRumors } = await createCommunity({ ownerPubkey: owner, name: "Test", relays: [] });
  const state = foldControl(controlRumors.map((rumor) => decoded(rumor, owner)), material);
  const keys = deriveConcordKeys(material, state.channels);
  const channelId = state.channels[0].channel_id;
  const bound = await bindToChannel(channelId, channelEpochOf(keys, channelId))({
    kind: 9,
    tags: [],
    content: "late",
    created_at: 0,
  });
  const { wrap } = await wrapForTarget(keys, { plane: "channel", channelId }, signer, bound);
  const eventStore = new EventStore();
  const ctx: SyncContext = {
    pool,
    signers: new StreamSigners(),
    eventStore,
    signer: new PrivateKeySigner(new Uint8Array(32).fill(3)),
    self: "03".repeat(32),
    relays: ["wss://silent.test/"],
    route: () => {},
    logger: logger.extend("cancel-test"),
    decodeLogger: logger.extend("cancel-test:decode"),
  };
  const opened = async () => {
    while (open === 0) await new Promise((resolve) => setTimeout(resolve, 0));
  };
  return { ctx, keys, eventStore, open: () => open, opened, subscribers, wrap };
}

describe("public sync cancellation", () => {
  it("a caller's signal cancels syncAuthors and leaves no listener behind", async () => {
    const f = await fixture();
    const cancellation = trackedAbort();
    try {
      const run = syncAuthors({ ...f.ctx, signal: cancellation.signal }, [f.keys.control.pk], f.keys.planes);
      await f.opened();
      cancellation.controller.abort();
      expect(await run).toEqual([]);
      expect(f.open()).toBe(0);
      expect(cancellation.listeners()).toBe(0);
    } finally {
      f.eventStore.dispose();
    }
  });

  it("still honours a deprecated onCancel registration and releases it", async () => {
    const f = await fixture();
    let cancel!: () => void;
    let released = 0;
    try {
      const run = syncAuthors(
        {
          ...f.ctx,
          onCancel: (listener) => {
            cancel = listener;
            return () => released++;
          },
        },
        [f.keys.control.pk],
        f.keys.planes,
      );
      await f.opened();
      cancel();
      expect(await run).toEqual([]);
      expect(f.open()).toBe(0);
      expect(released).toBe(1);
    } finally {
      f.eventStore.dispose();
    }
  });

  it("polls a deprecated alive() alone so a read against a silent relay stops and drops late arrivals", async () => {
    const f = await fixture();
    let alive = true;
    try {
      const run = syncAuthors({ ...f.ctx, alive: () => alive }, [f.wrap.pubkey], f.keys.planes);
      await f.opened();
      alive = false;
      // An authenticated arrival after alive() turned false is not part of the job's result.
      for (const subscriber of f.subscribers) subscriber.next(f.wrap);
      const started = Date.now();
      expect(await run).toEqual([]);
      expect(Date.now() - started).toBeLessThan(1_000);
      expect(f.open()).toBe(0);
      // The op sanitizer fails this test if the boundary poll's interval outlives the call.
    } finally {
      f.eventStore.dispose();
    }
  });

  it("does not read when a deprecated alive() already reports false", async () => {
    const f = await fixture();
    try {
      expect(await syncAuthors({ ...f.ctx, alive: () => false }, [f.keys.control.pk], f.keys.planes)).toEqual([]);
      expect(f.open()).toBe(0);
    } finally {
      f.eventStore.dispose();
    }
  });
});
