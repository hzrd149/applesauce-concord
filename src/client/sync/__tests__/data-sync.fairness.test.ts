import { expect } from "@std/expect";
import { it } from "@std/testing/bdd";
import { EventStore, logger } from "applesauce-core";
import type { NostrEvent } from "applesauce-core/helpers/event";
import type { Filter } from "applesauce-core/helpers/filter";
import type { RelayPool } from "applesauce-relay";
import { PrivateKeySigner } from "applesauce-signers";
import { from, Observable } from "rxjs";
import { StreamSigners } from "@/client/runtime/auth.ts";
import { DataSync } from "@/client/sync/data-sync.ts";
import type { StreamSyncContext } from "@/client/sync/sync-stream.ts";
import { settle } from "@/client/__tests__/settle.ts";
import { createCommunity } from "@/helpers/community.ts";
import { decoded } from "@/helpers/__tests__/test-utils.ts";
import { foldControl } from "@/helpers/control.ts";
import { finalizeEvent } from "@/helpers/crypto-provider.ts";
import { deriveConcordKeys, wrapForTarget } from "@/helpers/keys.ts";
import { bindToChannel } from "@/operations/channel.ts";

function gate() {
  let resolve!: () => void;
  const promise = new Promise<void>((done) => resolve = done);
  return { promise, resolve };
}

it("healthy current data progresses beside held history and a never-completing peer", async () => {
  const { signer, keys, wraps, channel } = await fixture();
  const channelId = keys.channels.keys().next().value!;
  const rumor = await bindToChannel(channelId, keys.material.root_epoch)({
    kind: 9,
    content: "healthy peer",
    tags: [],
    created_at: 0,
  });
  const { wrap: chat } = await wrapForTarget(keys, { plane: "channel", channelId }, signer, rumor);
  const eventStore = new EventStore();
  const relays = ["wss://slow-current.test/", "wss://healthy-current.test/"];
  const olderPage = gate();
  const releaseBook = gate();
  const active = new Set<symbol>();
  let bookSources = 0;
  let bookCompleted = 0;
  let healthyRequests = 0;
  let healthyRouted = 0;
  const observed = (source: Observable<NostrEvent>) =>
    new Observable<NostrEvent>((observer) => {
      const token = Symbol();
      active.add(token);
      const subscription = source.subscribe(observer);
      return () => {
        subscription.unsubscribe();
        active.delete(token);
      };
    });
  const context: StreamSyncContext = {
    pool: {
      relay: (url: string) => ({
        url,
        getLimitations: async () => ({ max_limit: 500 }),
        request: (filters: Filter[]) => {
          const query = filters[0];
          if (query.authors?.includes(channel)) {
            if (url === relays[0]) return observed(new Observable<NostrEvent>(() => {}));
            healthyRequests++;
            return observed(from([chat]));
          }
          const matches = wraps.filter((event) =>
            query.authors?.includes(event.pubkey) &&
            (query.since === undefined || event.created_at >= query.since) &&
            (query.until === undefined || event.created_at <= query.until)
          ).slice(0, query.limit);
          const older = query.since === undefined && query.until !== undefined && query.until < 9937;
          if (!older) return observed(from(matches));
          return observed(
            new Observable<NostrEvent>((observer) => {
              for (const event of matches) observer.next(event);
              bookSources++;
              olderPage.resolve();
              let current = true;
              void releaseBook.promise.then(() => {
                if (current) {
                  bookCompleted++;
                  observer.complete();
                }
              });
              return () => current = false;
            }),
          );
        },
      }),
    } as unknown as RelayPool,
    eventStore,
    signers: new StreamSigners(),
    relays,
    route: (info, _event, report) => {
      report?.("retained");
      if (info.type === "channel") healthyRouted++;
    },
    logger: logger.extend("shared-fairness"),
    decodeLogger: logger.extend("shared-fairness:decode"),
    signal: new AbortController().signal,
  };
  const book = new DataSync(() => context, () => {});
  const current = new DataSync(() => context, () => {});
  const catchingUp = book.enqueue([keys.guestbook.pk], keys.planes, "history").catch(() => {});
  let reading: Promise<void> | undefined;
  try {
    await olderPage.promise;
    await settle();
    expect(bookSources).toBe(2); // One stalled history peer must not hold back its healthy sibling.
    reading = current.enqueue([channel], keys.planes, "current").catch(() => {});
    await settle(); // Drain runnable request/admission chains, not the held source gates.
    expect(healthyRequests).toBeGreaterThan(0);
    expect(healthyRouted).toBeGreaterThan(0);
    expect(bookSources).toBe(2);
    expect(bookCompleted).toBe(0);
    expect(active.size).toBe(3); // Two background pages plus the never-completing current peer.
  } finally {
    book.cancel();
    current.cancel();
    releaseBook.resolve();
    await Promise.all([catchingUp, reading]);
    await book.drain();
    await current.drain();
    expect(active.size).toBe(0);
    eventStore.dispose();
  }
});

async function fixture() {
  const signer = new PrivateKeySigner(new Uint8Array(32).fill(37));
  const self = await signer.getPublicKey();
  const { material, controlRumors } = await createCommunity({ ownerPubkey: self, name: "fairness", relays: [] });
  const state = foldControl(controlRumors.map((rumor) => decoded(rumor, self)), material);
  const keys = deriveConcordKeys(material, state.channels);
  const { wrap } = await wrapForTarget(keys, { plane: "guestbook" }, signer, {
    kind: 3306,
    content: "join",
    tags: [],
  });
  // One bounded full 64-event page and one older event. Rewrapping one valid
  // rumor keeps the fixture small while exercising real envelope verification.
  const wraps = Array.from({ length: 65 }, (_, index) =>
    finalizeEvent({
      kind: wrap.kind,
      created_at: 10_000 - index,
      content: wrap.content,
      tags: wrap.tags,
    }, keys.guestbook.sk));
  return { signer, self, keys, wraps, channel: keys.channels.values().next().value!.pk };
}

for (const guestbookPriority of ["current", "history"] as const) {
  it(`late channel progresses during bounded ${guestbookPriority} Guestbook catchup`, async () => {
    const { keys, wraps, channel } = await fixture();
    const relays = ["wss://fair-one.test", "wss://fair-two.test"];
    const olderPages = gate();
    const channelRequested = gate();
    const release = gate();
    const requested: string[] = [];
    let olderOpened = 0;
    let olderCompleted = 0;
    const eventStore = new EventStore();
    const context: StreamSyncContext = {
      pool: {
        relay: (url: string) => ({
          url,
          getLimitations: async () => ({ max_limit: 500 }),
          request: (filters: Filter[]) => {
            const query = filters[0];
            if (query.authors?.includes(channel)) {
              requested.push(url);
              channelRequested.resolve();
              return from<NostrEvent[]>([]);
            }
            const matches = wraps.filter((wire) =>
              query.authors?.includes(wire.pubkey) &&
              (query.since === undefined || wire.created_at >= query.since) &&
              (query.until === undefined || wire.created_at <= query.until)
            ).slice(0, query.limit);
            const older = query.since === undefined && query.until !== undefined && query.until < 9937;
            if (!older) return from(matches);
            return new Observable<NostrEvent>((subscriber) => {
              for (const event of matches) subscriber.next(event);
              if (++olderOpened === 2) olderPages.resolve();
              let active = true;
              void release.promise.then(() => {
                if (active) {
                  olderCompleted++;
                  subscriber.complete();
                }
              });
              return () => active = false;
            });
          },
        }),
      } as unknown as RelayPool,
      eventStore,
      signers: new StreamSigners(),
      relays,
      route: (_info, _decoded, report) => report?.("retained"),
      logger: logger.extend("fairness"),
      decodeLogger: logger.extend("fairness:decode"),
      signal: new AbortController().signal,
    };
    const guestbook = new DataSync(() => context, () => {});
    const chat = new DataSync(() => context, () => {});
    let book: Promise<void> | undefined;
    let late: Promise<void> | undefined;
    try {
      book = guestbook.enqueue([keys.guestbook.pk], keys.planes, guestbookPriority);
      await olderPages.promise; // Both healthy sources already served a full page and its boundary.
      late = chat.enqueue([channel], keys.planes, "current");
      await channelRequested.promise;
      expect(olderCompleted).toBe(0);
      expect(requested.length).toBeGreaterThan(0);
      release.resolve();
      await Promise.all([book, late]);
      expect(requested).toHaveLength(2);
    } finally {
      release.resolve();
      guestbook.cancel();
      chat.cancel();
      await Promise.allSettled([book, late].filter((work): work is Promise<void> => !!work));
      await guestbook.drain();
      await chat.drain();
      eventStore.dispose();
    }
  });
}
