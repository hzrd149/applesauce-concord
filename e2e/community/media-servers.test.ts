// Community media servers end to end: an admin sets the community's upload servers through Control metadata, the
// community's reactive reads follow, and the app's uploader receives the resolution (community list, else the user's
// kind 10063 list) with every message attachment and community image upload.

import { it } from "@std/testing/bdd";
import { expect } from "@std/expect";
import { EventStore } from "applesauce-core";
import type { NostrEvent } from "applesauce-core/helpers/event";
import { generateSecretKey } from "applesauce-core/helpers/keys";
import { PrivateKeySigner } from "applesauce-signers";
import { filter, firstValueFrom } from "rxjs";

import { ConcordCommunity } from "@/client/community.ts";
import type { ConcordUploader, ConcordUploadOptions } from "@/client/media/uploader.ts";
import { memoryStorage } from "@/client/storage/key-value/memory.ts";
import { fakeRelayPool } from "@/client/__tests__/test-utils.ts";
import { createLegacyCommunity } from "@/helpers/__tests__/test-utils.ts";
import { COMMUNITY_MEDIA_SERVERS_FIELD, type ConcordMediaServers } from "@/helpers/media-servers.ts";
import { signedPlaneFixture } from "../fixtures/envelopes.ts";

it("routes uploads to the community's media servers, else the user's own list", async () => {
  const signer = new PrivateKeySigner(generateSecretKey());
  const pubkey = await signer.getPublicKey();
  const net = fakeRelayPool();
  const genesis = await createLegacyCommunity({ ownerPubkey: pubkey, name: "Media", relays: ["wss://fake"] });
  const store = new EventStore();
  // The user's BUD-03 list is already in the store; this store has no loader, so nothing waits for relays.
  store.add(
    await signer.signEvent({
      kind: 10063,
      created_at: 1,
      content: "",
      tags: [["server", "https://mine.test"]],
    }),
  );
  const uploads: ConcordUploadOptions[] = [];
  const uploader: ConcordUploader = {
    upload: async (_file, _communityId, options) => {
      uploads.push(options);
      return {
        url: `${options.servers.servers[0]}blob`,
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
  });
  try {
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

    const resolutions: ConcordMediaServers[] = [];
    const sub = community.uploadServers$.subscribe((value) => resolutions.push(value));
    expect(await firstValueFrom(community.mediaServers$)).toEqual([]);
    expect(resolutions.at(-1)).toEqual({ servers: ["https://mine.test/"], source: "user", fallback: [] });

    // Without community servers, attachments go to the user's own list.
    await community.messaging.sendMessage(general.channel_id, "before", undefined, [new Blob(["a"])]);
    expect(uploads.at(-1)?.servers.source).toBe("user");

    await community.admin.setMediaServers(["https://community.test", "https://mine.test"]);
    expect(
      await firstValueFrom(community.mediaServers$.pipe(filter((servers) => servers.length > 0))),
    ).toEqual(["https://community.test/", "https://mine.test/"]);
    expect(resolutions.at(-1)).toEqual({
      servers: ["https://community.test/", "https://mine.test/"],
      source: "community",
      fallback: [],
    });
    const metadata = await firstValueFrom(community.metadata$);
    expect((metadata as unknown as Record<string, unknown>)[COMMUNITY_MEDIA_SERVERS_FIELD]).toEqual([
      "https://community.test/",
      "https://mine.test/",
    ]);

    await community.messaging.sendMessage(general.channel_id, "after", undefined, [new Blob(["b"])]);
    await community.admin.setCommunityImage("icon", new Blob(["png"]));
    expect(uploads.slice(-2).map((upload) => upload.servers.servers)).toEqual([
      ["https://community.test/", "https://mine.test/"],
      ["https://community.test/", "https://mine.test/"],
    ]);

    await community.admin.setMediaServers(null);
    expect(await firstValueFrom(community.mediaServers$.pipe(filter((servers) => servers.length === 0)))).toEqual([]);
    expect(resolutions.at(-1)?.source).toBe("user");
    sub.unsubscribe();
  } finally {
    community.dispose();
    store.dispose();
  }
});
