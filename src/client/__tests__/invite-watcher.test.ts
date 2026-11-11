import { describe, it } from "@std/testing/bdd";
import { expect } from "@std/expect";
import { BehaviorSubject, firstValueFrom, NEVER, Observable } from "rxjs";
import { RelayPool } from "applesauce-relay";
import { EventStore } from "applesauce-core";
import { generateSecretKey, getPublicKey } from "applesauce-core/helpers/keys";
import { type EventTemplate, finalizeEvent, type NostrEvent } from "applesauce-core/helpers/event";
import { nip44 } from "applesauce-core/helpers/encryption";
import { GiftWrap } from "applesauce-common/operations";
import { blankEventTemplate } from "applesauce-core/factories";
import { setDirectInviteBundle } from "../../operations/direct-invite.ts";
import { PrivateKeySigner } from "applesauce-signers";

import { createCommunity } from "../../helpers/community.ts";
import { buildInviteBundle } from "../../helpers/invite-bundle.ts";
import { DirectInviteFactory } from "../../factories/direct-invite.ts";
import type { InviteBundle } from "../../types.ts";
import { InviteWatcher } from "../invite-watcher.ts";
import { GiftWrapReceiver } from "applesauce-extra/gift-wrap";

async function makeInvite(bundle?: InviteBundle, recipient = new PrivateKeySigner(generateSecretKey())) {
  const inviterSk = generateSecretKey();
  const inviter = new PrivateKeySigner(inviterSk);
  const inviterPub = getPublicKey(inviterSk);
  const recipientPub = await recipient.getPublicKey();
  const material = bundle ??
    buildInviteBundle((await createCommunity({ ownerPubkey: inviterPub, name: "T", relays: ["wss://r"] })).material, {
      creator_npub: inviterPub,
    });
  const wrap = await DirectInviteFactory.create(material, recipientPub, inviter);
  return { wrap, bundle: material, recipient, recipientPub, inviterPub };
}

/** D-41: every watcher gets a test-owned store. Without one, `InviteWatcher` falls back to a
 *  store it creates itself and never disposes, which a test cannot release. */
function watcher(
  signer: PrivateKeySigner,
  eventStore: EventStore,
  opts?: Partial<ConstructorParameters<typeof InviteWatcher>[0]>,
) {
  return new InviteWatcher({ signer, pool: new RelayPool(), relays: ["wss://relay.example"], eventStore, ...opts });
}

describe("InviteWatcher", () => {
  it("tracks indexed wraps as pending until decrypted", async () => {
    const { wrap, recipient } = await makeInvite();
    const store = new EventStore();
    const w = watcher(recipient, store);

    try {
      await w.ingest(wrap);

      expect(w.wraps$.value).toEqual([wrap]);
      expect(w.pending$.value).toEqual([wrap]);
      expect(w.invites$.value).toEqual([]);
    } finally {
      // Engine first, then the store it was given.
      w.dispose();
      store.dispose();
    }
  });

  it("decrypts a pending wrap into a ConcordDirectInvite cast", async () => {
    const { wrap, recipient, inviterPub, bundle } = await makeInvite();
    const store = new EventStore();
    const w = watcher(recipient, store);

    try {
      await w.ingest(wrap);

      const invite = await w.decrypt(wrap);

      expect(invite?.inviter).toBe(inviterPub);
      expect(invite?.communityId).toBe(bundle.community_id);
      expect(w.pending$.value).toEqual([]);
      expect(w.invites$.value).toEqual([invite]);
      expect(w.allInvites$.value).toEqual([invite]);
    } finally {
      w.dispose();
      store.dispose();
    }
  });

  it("auto-decrypts when configured", async () => {
    const { wrap, recipient, bundle } = await makeInvite();
    const store = new EventStore();
    const w = watcher(recipient, store, { autoDecrypt: true });

    try {
      await w.ingest(wrap);

      expect(w.pending$.value).toEqual([]);
      expect(w.invites$.value[0]?.communityId).toBe(bundle.community_id);
    } finally {
      w.dispose();
      store.dispose();
    }
  });

  it("hides dismissed locked invites from pending", async () => {
    const { wrap, recipient } = await makeInvite();
    const store = new EventStore();
    const w = watcher(recipient, store);

    try {
      await w.ingest(wrap);

      await w.dismiss(wrap);

      expect(w.isDismissed(wrap)).toBe(true);
      expect(w.pending$.value).toEqual([]);
      expect(w.wraps$.value).toEqual([wrap]);
    } finally {
      w.dispose();
      store.dispose();
    }
  });

  it("hides dismissed decrypted invites but keeps them in allInvites", async () => {
    const { wrap, recipient } = await makeInvite();
    const store = new EventStore();
    const w = watcher(recipient, store);

    try {
      await w.ingest(wrap);
      const invite = await w.decrypt(wrap);

      await w.dismiss(wrap);

      expect(w.invites$.value).toEqual([]);
      expect(w.allInvites$.value).toEqual([invite]);
    } finally {
      w.dispose();
      store.dispose();
    }
  });

  it("restores a dismissed invite", async () => {
    const { wrap, recipient } = await makeInvite();
    const store = new EventStore();
    const w = watcher(recipient, store);

    try {
      await w.ingest(wrap);
      const invite = await w.decrypt(wrap);
      await w.dismiss(wrap);

      await w.restore(wrap);

      expect(w.isDismissed(wrap)).toBe(false);
      expect(w.invites$.value).toEqual([invite]);
    } finally {
      w.dispose();
      store.dispose();
    }
  });

  it("dismissal is per wrap, not per community", async () => {
    const first = await makeInvite();
    const second = await makeInvite(first.bundle, first.recipient);
    const store = new EventStore();
    const w = watcher(first.recipient, store, { autoDecrypt: true });

    try {
      await w.ingest(first.wrap);

      await w.dismiss(first.wrap);
      await w.ingest(second.wrap);

      expect(w.invites$.value).toHaveLength(1);
      expect(w.invites$.value[0]?.communityId).toBe(first.bundle.community_id);
      expect(w.wraps$.value).toHaveLength(2);
    } finally {
      w.dispose();
      store.dispose();
    }
  });

  it("readPending unlocks every pending invite and pendingCount$ tracks the backlog", async () => {
    const first = await makeInvite();
    const second = await makeInvite(undefined, first.recipient); // a second community, same recipient
    const store = new EventStore();
    const w = watcher(first.recipient, store); // no autoDecrypt → invites stay locked/pending

    try {
      await w.ingest(first.wrap);
      await w.ingest(second.wrap);

      expect(w.pending$.value).toHaveLength(2);
      expect(await firstValueFrom(w.pendingCount$)).toBe(2);
      expect(w.invites$.value).toEqual([]);

      const unlocked = await w.readPending();

      expect(unlocked).toHaveLength(2);
      expect(w.pending$.value).toEqual([]); // nothing left to unlock
      expect(await firstValueFrom(w.pendingCount$)).toBe(0);
      expect(w.invites$.value).toHaveLength(2);
    } finally {
      w.dispose();
      store.dispose();
    }
  });

  it("rejects an invite whose decrypted envelope exceeds the envelope cap", async () => {
    const recipient = new PrivateKeySigner(generateSecretKey());
    const inviter = new PrivateKeySigner(generateSecretKey());
    const recipientPub = await recipient.getPublicKey();
    // A valid bundle padded past ENVELOPE_MAX_BYTES, sealed and wrapped by hand because the factories refuse to
    // build one. Without the cap it would decode into a valid invite.
    const { bundle } = await makeInvite(undefined, recipient);
    const draft = await setDirectInviteBundle(bundle)(blankEventTemplate(3313));
    const content = JSON.stringify({ ...JSON.parse(draft.content), padding: "x".repeat(70_000) });
    const rumor = await GiftWrap.toRumor(inviter)({ ...draft, created_at: 1, content });
    const seal = await GiftWrap.sealRumor(recipientPub, inviter)(rumor);
    const ephemeral = generateSecretKey();
    const wrap = finalizeEvent({
      kind: 1059,
      created_at: 1,
      tags: [["p", recipientPub], ["k", "3313"]],
      content: nip44.encrypt(JSON.stringify(seal), nip44.getConversationKey(ephemeral, recipientPub)),
    }, ephemeral);
    const store = new EventStore();
    const w = watcher(recipient, store);

    try {
      await w.ingest(wrap);

      expect(await w.decrypt(wrap)).toBeUndefined();
      expect(w.pending$.value).toEqual([wrap]);
      expect(w.allInvites$.value).toEqual([]);
    } finally {
      w.dispose();
      store.dispose();
    }
  });

  describe("gift wrap receiver", () => {
    /** Captures each live subscription's filter without opening anything. */
    function filterPool(): { pool: RelayPool; filters: Record<string, unknown>[] } {
      const filters: Record<string, unknown>[] = [];
      const pool = {
        relay: () => ({ authenticatedPubkeys$: new BehaviorSubject<string[]>([]) }),
        subscription: (_relays: string[], filter: Record<string, unknown>) => {
          filters.push(filter);
          return NEVER;
        },
      } as unknown as RelayPool;
      return { pool, filters };
    }

    it("reads only indexed Direct Invites by default, and every gift wrap with scanUntagged", async () => {
      for (const scanUntagged of [false, true]) {
        const signer = new PrivateKeySigner(generateSecretKey());
        const pubkey = await signer.getPublicKey();
        const { pool, filters } = filterPool();
        const store = new EventStore();
        const w = new InviteWatcher({ signer, pool, inboxRelays: ["wss://r.test"], eventStore: store, scanUntagged });

        try {
          await w.start();

          expect(filters).toHaveLength(1);
          expect(filters[0].kinds).toEqual([1059]);
          expect(filters[0]["#p"]).toEqual([pubkey]);
          expect(filters[0]["#k"]).toEqual(scanUntagged ? undefined : ["3313"]);
        } finally {
          w.dispose();
          store.dispose();
        }
      }
    });

    it("reads invites a shared receiver decrypts and leaves the receiver's lifecycle to the app", async () => {
      const { wrap, recipient, recipientPub, bundle } = await makeInvite();
      const store = new EventStore();
      const pool = new RelayPool();
      const receiver = new GiftWrapReceiver({ pubkey: recipientPub, signer: recipient, pool, eventStore: store });
      const w = new InviteWatcher({ signer: recipient, pool, receiver });

      try {
        await w.start();
        expect(w.receiver).toBe(receiver);
        expect(w.eventStoreRef).toBe(store);
        expect(await firstValueFrom(receiver.lifecycle$)).toBe("idle");

        // Another consumer of the shared inbox, such as a messages client, decrypts the wrap.
        await receiver.unlock(wrap);

        expect(w.invites$.value[0]?.communityId).toBe(bundle.community_id);

        w.dispose();
        expect(await firstValueFrom(receiver.lifecycle$)).toBe("idle");
      } finally {
        w.dispose();
        receiver.dispose();
        store.dispose();
      }
    });

    it("refuses a shared receiver that belongs to another account or another store", async () => {
      const signer = new PrivateKeySigner(generateSecretKey());
      const store = new EventStore();
      const pool = new RelayPool();
      const other = getPublicKey(generateSecretKey());
      const receiver = new GiftWrapReceiver({ pubkey: other, pool, eventStore: store });
      const w = new InviteWatcher({ signer, pool, receiver });

      try {
        await expect(w.start()).rejects.toThrow("another account");
        expect(() => new InviteWatcher({ signer, pool, receiver, eventStore: new EventStore() })).toThrow(
          "eventStore",
        );
      } finally {
        w.dispose();
        receiver.dispose();
        store.dispose();
      }
    });
  });

  // D-01: the watcher authenticates the user only when an inbox relay refuses one of its own reads, never ambiently
  // on connect. Its receiver asks every read to wait for the user's own pubkey and answers the refusal itself.
  describe("reactive user auth (D-01/D-09) — the watcher authenticates only when an inbox relay refuses one of its own reads", () => {
    const AUTH_RELAY = "wss://iw-auth-relay.test/";

    /** Records each live subscription's options and every AUTH the relay receives, by the signed event's pubkey. */
    function authAnswerPool() {
      const authenticated: string[] = [];
      const subscriptions: Record<string, unknown>[] = [];
      const authenticatedPubkeys$ = new BehaviorSubject<string[]>([]);
      const relay = {
        url: AUTH_RELAY,
        authenticatedPubkeys$,
        challenge$: new BehaviorSubject<string | null>("challenge"),
        authenticate: async (signer: { signEvent: (template: EventTemplate) => Promise<NostrEvent> }) => {
          const event = await signer.signEvent({ kind: 22242, created_at: 0, tags: [], content: "" });
          authenticated.push(event.pubkey);
          authenticatedPubkeys$.next([...authenticatedPubkeys$.value, event.pubkey]);
          return { ok: true, from: AUTH_RELAY };
        },
      };
      const pool = {
        relay: () => relay,
        subscription: (_relays: string[], _filter: unknown, options: Record<string, unknown> = {}) => {
          subscriptions.push(options);
          return NEVER;
        },
      } as unknown as RelayPool;
      return { pool, relay, authenticated, subscriptions };
    }

    it("authenticates the user only when an inbox relay refuses one of its own reads", async () => {
      const signer = new PrivateKeySigner(generateSecretKey());
      const pubkey = await signer.getPublicKey();
      const { pool, relay, authenticated, subscriptions } = authAnswerPool();

      const store = new EventStore();
      const w = new InviteWatcher({ signer, pool, inboxRelays: [AUTH_RELAY], eventStore: store });

      try {
        await w.start();

        // Zero ambient authentication before any relay refuses anything — checked first.
        expect(authenticated).toEqual([]);

        // The live read waits for the user's own pubkey and carries a callable refusal handler.
        expect(subscriptions).toHaveLength(1);
        expect(subscriptions[0].waitForAuth).toBe(pubkey);
        const onAuthRequired = subscriptions[0].onAuthRequired as (context: unknown) => Promise<void>;
        expect(typeof onAuthRequired).toBe("function");

        // The relay refusing that read for the user's pubkey authenticates exactly once, as the user.
        await onAuthRequired({
          relay,
          url: AUTH_RELAY,
          challenge: "challenge",
          requirement: pubkey,
          missingPubkeys: [pubkey],
          reason: "auth-required",
        });
        expect(authenticated).toEqual([pubkey]);
      } finally {
        w.dispose();
        store.dispose();
      }
    });
  });
});

// Extras are transport-only: the receiver reads them alongside the inbox relays, opening and closing only the relays
// that change, and they never appear on the public discovered-inbox surface (D-01/D-08/D-09/D-14).
describe("InviteWatcher extras (transport-only relay merge) — reactivity, churn, discovery-surface isolation (D-08/D-09/D-14)", () => {
  /** Tracks which relays have an open live subscription and how many times each was opened. */
  function extrasWatcherPool(): { pool: RelayPool; open: Set<string>; opened: string[] } {
    const open = new Set<string>();
    const opened: string[] = [];
    const pool = {
      relay: () => ({ authenticatedPubkeys$: new BehaviorSubject<string[]>([]) }),
      subscription: (relays: string[]) =>
        new Observable<never>(() => {
          for (const relay of relays) {
            open.add(relay);
            opened.push(relay);
          }
          return () => {
            for (const relay of relays) open.delete(relay);
          };
        }),
    } as unknown as RelayPool;
    return { pool, open, opened };
  }

  // Distinct, non-overlapping hostnames so no assertion can pass by coincidence; normalized as the receiver reports them.
  const INBOX_RELAYS = ["wss://iw-extras-inbox-a.test/", "wss://iw-extras-inbox-b.test/"];
  const EXTRA_ONE = "wss://iw-extras-extra-one.test/";
  const EXTRA_TWO = "wss://iw-extras-extra-two.test/";

  it("a second extras emission swaps the extra relay while the inbox subscriptions stay open (D-08/D-09)", async () => {
    const signer = new PrivateKeySigner(generateSecretKey());
    const { pool, open, opened } = extrasWatcherPool();
    const extras$ = new BehaviorSubject<string[]>([EXTRA_ONE]);

    const store = new EventStore();
    const w = new InviteWatcher({ signer, pool, inboxRelays: INBOX_RELAYS, extraRelays: extras$, eventStore: store });

    try {
      await w.start();
      expect([...open].sort()).toEqual([...INBOX_RELAYS, EXTRA_ONE].sort());

      // A first-value-only resolver would leave EXTRA_ONE open forever.
      extras$.next([EXTRA_TWO]);

      expect([...open].sort()).toEqual([...INBOX_RELAYS, EXTRA_TWO].sort());
      // The inbox relays were never reopened for an extras change.
      for (const relay of INBOX_RELAYS) expect(opened.filter((url) => url === relay)).toHaveLength(1);
    } finally {
      w.dispose();
      store.dispose();
    }
  });

  it("an equal-content extras re-emission does not open a new live subscription (D-09 churn guard)", async () => {
    const signer = new PrivateKeySigner(generateSecretKey());
    const { pool, opened } = extrasWatcherPool();
    const extras$ = new BehaviorSubject<string[]>([EXTRA_ONE, EXTRA_TWO]);

    const store = new EventStore();
    const w = new InviteWatcher({ signer, pool, inboxRelays: INBOX_RELAYS, extraRelays: extras$, eventStore: store });

    try {
      await w.start();
      const before = opened.length;
      expect(before).toBeGreaterThan(0);

      // Same members, different array instance AND order.
      extras$.next([EXTRA_TWO, EXTRA_ONE]);

      expect(opened.length).toBe(before);
    } finally {
      w.dispose();
      store.dispose();
    }
  });

  it("relays$ (the public discovered-inbox surface) never reports the extras endpoint, even after extras are configured and pushed (D-01 prohibition)", async () => {
    const signer = new PrivateKeySigner(generateSecretKey());
    const { pool } = extrasWatcherPool();
    const extras$ = new BehaviorSubject<string[]>([EXTRA_ONE]);

    const store = new EventStore();
    const w = new InviteWatcher({ signer, pool, inboxRelays: INBOX_RELAYS, extraRelays: extras$, eventStore: store });

    try {
      await w.start();
      expect(w.relays$.value).toEqual(INBOX_RELAYS);

      extras$.next([EXTRA_TWO]);

      // Equality (not substring-absence) also catches an accidentally DROPPED discovered inbox.
      expect(w.relays$.value).toEqual(INBOX_RELAYS);
    } finally {
      w.dispose();
      store.dispose();
    }
  });

  // stop() is pause-only (restartable, extras reactivity survives a restart) and dispose() alone releases the
  // app-supplied extras source (WR-05/WR-06).
  it("stopped then started again is fully reactive to a later extras emission — not merged against a frozen snapshot (WR-06)", async () => {
    const signer = new PrivateKeySigner(generateSecretKey());
    const { pool, open } = extrasWatcherPool();
    const extras$ = new BehaviorSubject<string[]>([EXTRA_ONE]);

    const store = new EventStore();
    const w = new InviteWatcher({ signer, pool, inboxRelays: INBOX_RELAYS, extraRelays: extras$, eventStore: store });

    try {
      await w.start();
      expect(open.has(EXTRA_ONE)).toBe(true);

      w.stop();
      expect(open.size).toBe(0);
      await w.start();

      extras$.next([EXTRA_TWO]);

      expect(open.has(EXTRA_TWO)).toBe(true);
      expect(open.has(EXTRA_ONE)).toBe(false);
    } finally {
      w.dispose();
      store.dispose();
    }
  });

  it("disposed does not react to later extras emissions and holds no subscription to the source (WR-05)", async () => {
    const signer = new PrivateKeySigner(generateSecretKey());
    const { pool, open, opened } = extrasWatcherPool();
    const extras$ = new BehaviorSubject<string[]>([EXTRA_ONE]);

    const store = new EventStore();
    const w = new InviteWatcher({ signer, pool, inboxRelays: INBOX_RELAYS, extraRelays: extras$, eventStore: store });

    try {
      await w.start();
      expect(extras$.observed).toBe(true);

      w.dispose();

      expect(extras$.observed).toBe(false);
      expect(open.size).toBe(0);

      const countAfterDispose = opened.length;
      extras$.next([EXTRA_TWO]);
      expect(opened.length).toBe(countAfterDispose); // no reopen after dispose
    } finally {
      // A second dispose() is a no-op; it keeps teardown unconditional if an assertion above throws first.
      w.dispose();
      store.dispose();
    }
  });

  it("stop() alone leaves the extras subscription intact (pause-only, not a release)", async () => {
    const signer = new PrivateKeySigner(generateSecretKey());
    const { pool } = extrasWatcherPool();
    const extras$ = new BehaviorSubject<string[]>([EXTRA_ONE]);

    const store = new EventStore();
    const w = new InviteWatcher({ signer, pool, inboxRelays: INBOX_RELAYS, extraRelays: extras$, eventStore: store });

    try {
      await w.start();
      expect(extras$.observed).toBe(true);

      w.stop();

      // stop() must NOT release the holder — only dispose() does.
      expect(extras$.observed).toBe(true);

      w.dispose();
      expect(extras$.observed).toBe(false);
    } finally {
      w.dispose();
      store.dispose();
    }
  });
});
