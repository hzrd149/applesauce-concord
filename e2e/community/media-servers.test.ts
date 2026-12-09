// Community media servers end to end: an admin sets the community's upload servers through Control metadata, the
// community's reactive reads follow, and the app's uploader receives the targets (community list, else the user's
// kind 10063 list) with every message attachment and community image upload.

import { it } from "@std/testing/bdd";
import { expect } from "@std/expect";
import { EventStore } from "applesauce-core";
import type { NostrEvent } from "applesauce-core/helpers/event";
import { generateSecretKey } from "applesauce-core/helpers/keys";
import { PrivateKeySigner } from "applesauce-signers";
import { filter, firstValueFrom, NEVER } from "rxjs";

import { ConcordCommunity } from "@/client/community.ts";
import type { ConcordUploader, ConcordUploadOptions } from "@/client/media/uploader.ts";
import { memoryStorage } from "@/client/storage/key-value/memory.ts";
import { fakeRelayPool } from "@/client/__tests__/test-utils.ts";
import { createLegacyCommunity } from "@/helpers/__tests__/test-utils.ts";
import { COMMUNITY_MEDIA_SERVERS_KEY, type ConcordUploadTargets } from "@/helpers/media-servers.ts";
import { signedPlaneFixture } from "../fixtures/envelopes.ts";
import { defaultNetworkPolicy, type NetworkPolicy } from "@/helpers/network-policy.ts";

/** An owner community over a fake pool whose uploader records every call's options. */
async function setup(store: EventStore, signer: PrivateKeySigner, networkPolicy?: NetworkPolicy) {
  const pubkey = await signer.getPublicKey();
  const net = fakeRelayPool();
  const genesis = await createLegacyCommunity({ ownerPubkey: pubkey, name: "Media", relays: ["wss://fake"] });
  const uploads: (ConcordUploadOptions | undefined)[] = [];
  const uploader: ConcordUploader = {
    upload: async (_file, _communityId, options) => {
      uploads.push(options);
      return {
        url: `${options?.targets?.servers[0]}blob`,
        encryption: { algorithm: "aes-gcm", key: "11".repeat(32), nonce: "22".repeat(16) },
        originalSha256: "33".repeat(32),
      };
    },
  };
  const community = new ConcordCommunity({
    storage: memoryStorage(),
    material: genesis.material,
    signer,
    pubkey,
    pool: net.pool,
    eventStore: store,
    relays: ["wss://fake"],
    uploader,
    networkPolicy,
  });
  const seed: NostrEvent[] = [];
  for (const rumor of genesis.controlRumors) {
    seed.push((await signedPlaneFixture(genesis.material, signer, { plane: "control" }, rumor)).wrap);
  }
  for (const rumor of genesis.guestbookRumors) {
    seed.push((await signedPlaneFixture(genesis.material, signer, { plane: "guestbook" }, rumor)).wrap);
  }
  net.setEvents(seed);
  await community.start();
  await firstValueFrom(community.authoritative$.pipe(filter(Boolean)));
  const general = community.state$.value.channels.find((channel) => channel.name === "general")!;
  return { community, uploads, channelId: general.channel_id };
}

it("routes uploads to the community's media servers, else the user's own list", async () => {
  const signer = new PrivateKeySigner(generateSecretKey());
  const store = new EventStore();
  // The user's BUD-03 list is already in the store; this store has no loader, so nothing waits for relays.
  store.add(
    await signer.signEvent({ kind: 10063, created_at: 1, content: "", tags: [["server", "https://mine.test"]] }),
  );
  const { community, uploads, channelId } = await setup(store, signer);
  try {
    const resolutions: ConcordUploadTargets[] = [];
    const sub = community.uploadTargets$.subscribe((value) => resolutions.push(value));
    expect(await firstValueFrom(community.mediaServers$)).toEqual([]);
    expect(resolutions.at(-1)).toEqual({ servers: ["https://mine.test/"], source: "user", fallback: [] });
    expect(await community.resolveUploadTargets()).toEqual(resolutions.at(-1));

    // Without community servers, attachments go to the user's own list.
    await community.messaging.sendMessage(channelId, "before", undefined, [new Blob(["a"])]);
    expect(uploads.at(-1)?.targets?.source).toBe("user");

    await community.admin.setMediaServers(["https://community.test", "http://media.onion"]);
    expect(
      await firstValueFrom(community.mediaServers$.pipe(filter((servers) => servers.length > 0))),
    ).toEqual(["https://community.test/", "http://media.onion/"]);
    const communityTargets = {
      servers: ["https://community.test/", "http://media.onion/"],
      source: "community",
      fallback: ["https://mine.test/"],
    };
    expect(resolutions.at(-1)).toEqual(communityTargets);
    expect(await community.resolveUploadTargets()).toEqual(communityTargets);
    const metadata = await firstValueFrom(community.metadata$);
    expect(metadata?.custom?.[COMMUNITY_MEDIA_SERVERS_KEY]).toEqual([
      "https://community.test/",
      "http://media.onion/",
    ]);

    await community.messaging.sendMessage(channelId, "after", undefined, [new Blob(["b"])]);
    await community.admin.setCommunityImage("icon", new Blob(["png"]));
    expect(uploads.slice(-2).map((upload) => upload?.targets)).toEqual([communityTargets, communityTargets]);

    await community.admin.setMediaServers(null);
    expect(await firstValueFrom(community.mediaServers$.pipe(filter((servers) => servers.length === 0)))).toEqual([]);
    expect(resolutions.at(-1)?.source).toBe("user");
    sub.unsubscribe();
  } finally {
    community.dispose();
    store.dispose();
  }
});

it("abandons the wait for the user's list when the send is aborted", async () => {
  const signer = new PrivateKeySigner(generateSecretKey());
  const store = new EventStore();
  const { community, uploads, channelId } = await setup(store, signer);
  // Installed after startup: from here the user's list is "loading" forever, so an upload waits for it.
  let asked!: () => void;
  const loading = new Promise<void>((resolve) => asked = resolve);
  store.eventLoader = () => {
    asked();
    return NEVER;
  };
  try {
    const controller = new AbortController();
    const sending = community.messaging.sendMessage(channelId, "x", undefined, [new Blob(["a"])], undefined, {
      signal: controller.signal,
    });
    await loading; // the send is now waiting on the user's list
    controller.abort(new Error("cancelled"));
    await expect(sending).rejects.toThrow("cancelled");
    const direct = new AbortController();
    const resolving = community.resolveUploadTargets({ signal: direct.signal });
    direct.abort(new Error("stopped"));
    await expect(resolving).rejects.toThrow("stopped");
    expect(uploads).toEqual([]);
  } finally {
    community.dispose();
    store.dispose();
  }
});

it("trusts the user's own list but fails uploads when the policy refuses every community server", async () => {
  const local = "http://localhost:24242/";
  const lanUser = "http://192.168.1.20:3000/";
  for (const allow of [false, true]) {
    const signer = new PrivateKeySigner(generateSecretKey());
    const store = new EventStore();
    store.add(
      await signer.signEvent({ kind: 10063, created_at: 1, content: "", tags: [["server", lanUser]] }),
    );
    const policy: NetworkPolicy | undefined = allow
      ? (url, use) => (use === "upload" && url.hostname === "localhost") || defaultNetworkPolicy(url, use)
      : undefined;
    const { community, uploads, channelId } = await setup(store, signer, policy);
    try {
      // The user's own list is their signed choice: a LAN server there is used as is.
      expect(await community.resolveUploadTargets()).toEqual({ servers: [lanUser], source: "user", fallback: [] });

      await community.admin.setMediaServers([local]);
      await firstValueFrom(community.mediaServers$.pipe(filter((servers) => servers.length > 0)));
      if (allow) {
        const expected = { servers: [local], source: "community", fallback: [lanUser] };
        expect(await community.resolveUploadTargets()).toEqual(expected);
        await community.messaging.sendMessage(channelId, "x", undefined, [new Blob(["a"])]);
        expect(uploads.at(-1)?.targets).toEqual(expected);
      } else {
        // Every community server refused: the community still chose, so uploads fail instead of falling back.
        expect(await firstValueFrom(community.uploadTargets$)).toEqual({
          servers: [],
          source: "community",
          fallback: [lanUser],
        });
        const count = uploads.length;
        const refused = { name: "ConcordMediaRefused" };
        await expect(community.resolveUploadTargets()).rejects.toMatchObject(refused);
        await expect(community.messaging.sendMessage(channelId, "x", undefined, [new Blob(["a"])])).rejects
          .toMatchObject(refused);
        await expect(community.admin.setCommunityImage("icon", new Blob(["png"]))).rejects.toMatchObject(refused);
        expect(uploads.length).toBe(count);
      }
    } finally {
      community.dispose();
      store.dispose();
    }
  }
});
