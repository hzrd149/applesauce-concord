import { expect } from "@std/expect";
import { it } from "@std/testing/bdd";
import { EventStore, logger } from "applesauce-core";
import type { NostrEvent } from "applesauce-core/helpers/event";
import type { Filter } from "applesauce-core/helpers/filter";
import type { RelayPool } from "applesauce-relay";
import { PrivateKeySigner } from "applesauce-signers";
import { EMPTY, from, Subject } from "rxjs";

import { createCommunity } from "@/helpers/community.ts";
import { decoded } from "@/helpers/__tests__/test-utils.ts";
import { foldControl } from "@/helpers/control.ts";
import { channelEpochOf, deriveConcordKeys, wrapForTarget } from "@/helpers/keys.ts";
import { bindToChannel } from "@/operations/channel.ts";
import { StreamSigners } from "@/client/runtime/auth.ts";
import { syncEpoch } from "@/client/sync/epoch-walk.ts";
import { syncAuthorBatch } from "@/client/sync/sync-batch.ts";
import type { SyncContext } from "@/client/sync/sync.ts";
import { settle, waitFor } from "@/client/__tests__/settle.ts";

async function fixture() {
  const signer = new PrivateKeySigner(new Uint8Array(32).fill(7));
  const owner = await signer.getPublicKey();
  const { material, controlRumors } = await createCommunity({ ownerPubkey: owner, name: "test", relays: [] });
  const state = foldControl(controlRumors.map((rumor) => decoded(rumor, owner)), material);
  const keys = deriveConcordKeys(material, state.channels);
  const channelId = state.channels[0].channel_id;
  const control = await Promise.all(
    controlRumors.map(async (rumor) => (await wrapForTarget(keys, { plane: "control" }, signer, rumor)).wrap),
  );
  const message = await bindToChannel(channelId, channelEpochOf(keys, channelId))({
    kind: 9,
    tags: [],
    content: "already usable",
    created_at: 0,
  });
  const { wrap } = await wrapForTarget(keys, { plane: "channel", channelId }, signer, message);
  const slow = new Subject<NostrEvent>();
  const eventStore = new EventStore();
  const cancellation = new AbortController();
  const routed: string[] = [];
  const ctx: SyncContext & { signal: AbortSignal } = {
    signal: cancellation.signal,
    pool: {
      relay: (url: string) => ({
        url,
        getSupported: () => [],
        request: (filters: Filter[]) => {
          if (filters.some((filter) => filter.authors?.includes(wrap.pubkey))) {
            return url.includes("slow") ? slow : from([wrap]);
          }
          return from(control.filter((event) => filters.some((filter) => filter.authors?.includes(event.pubkey))));
        },
        sync: () => EMPTY,
      }),
    } as unknown as RelayPool,
    eventStore,
    signers: new StreamSigners(),
    signer,
    self: owner,
    relays: ["wss://healthy.test/", "wss://slow.test/"],
    route: (info, decoded) => {
      if (info.type === "channel") routed.push(decoded.rumor.content);
    },
    logger: logger.extend("epoch-stream-test"),
    decodeLogger: logger.extend("epoch-stream-test:decode"),
  };
  return { ctx, material, keys, wrap, slow, eventStore, cancellation, routed };
}

it("the compatibility epoch walk routes healthy channel history before a slow peer completes", async () => {
  const f = await fixture();
  let settled = false;
  const run = syncEpoch(f.ctx, f.material, undefined, false).then((result) => {
    settled = true;
    return result;
  });
  try {
    await waitFor(() => f.routed.length > 0);
    expect(f.routed).toEqual(["already usable"]);
    expect(settled).toBe(false);
    expect(f.eventStore.hasEvent(f.wrap.id)).toBe(false);
    f.slow.complete();
    expect((await run).transition).toBe("tip");
  } finally {
    f.cancellation.abort();
    await run;
    f.eventStore.dispose();
  }
});

it("cancelling the compatibility channel read drains an admitted route before settling", async () => {
  const f = await fixture();
  let entered = false;
  let release!: () => void;
  const blocked = new Promise<void>((resolve) => release = resolve);
  f.ctx.route = async (info) => {
    if (info.type === "channel") {
      entered = true;
      await blocked;
    }
  };
  let settled = false;
  const run = syncEpoch(f.ctx, f.material, undefined, false).then(() => settled = true);
  try {
    await waitFor(() => entered);
    f.cancellation.abort();
    await settle();
    expect(settled).toBe(false);
    release();
    await run;
    expect(f.slow.observed).toBe(false);
  } finally {
    release();
    f.cancellation.abort();
    await run;
    f.eventStore.dispose();
  }
});

it("snapshot early-stop retains the triggering channel wrap without claiming completed coverage", async () => {
  const f = await fixture();
  try {
    const batch = await syncAuthorBatch(f.ctx, [f.wrap.pubkey], f.keys.planes, undefined, undefined, {
      until: (event, decode) => decode(event, f.keys.planes.get(event.pubkey)!)?.rumor.content === "already usable",
    });
    expect(batch.events.map((event) => event.id)).toEqual([f.wrap.id]);
    expect(batch.complete).toBe(false);
    expect(batch.completedRelays).toBeUndefined();
    expect(f.slow.observed).toBe(false);
    expect(batch.decode(batch.events[0], f.keys.planes.get(f.wrap.pubkey)!)?.rumor.content).toBe("already usable");
  } finally {
    f.cancellation.abort();
    f.eventStore.dispose();
  }
});
