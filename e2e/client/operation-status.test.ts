import { describe, it } from "@std/testing/bdd";
import { expect } from "@std/expect";
import { stub } from "@std/testing/mock";
import { EventStore } from "applesauce-core";
import { castUser } from "applesauce-core/casts";
import type { NostrEvent } from "applesauce-core/helpers/event";
import { generateSecretKey, getPublicKey } from "applesauce-core/helpers/keys";
import { PrivateKeySigner } from "applesauce-signers";
import "applesauce-common/casts";
import { bytesToHex, hexToBytes } from "@noble/hashes/utils.js";
import { concat, filter, firstValueFrom, of, timeout } from "rxjs";
import { ConcordClient } from "@/client/client.ts";
import type { ConcordCommunity } from "@/client/community.ts";
import { type ConcordInviteLink, ConcordInviteManager } from "@/client/invites/invite-manager.ts";
import { memoryStorage } from "@/client/storage/key-value/memory.ts";
import { COMMUNITY_LIST_FRAGMENT_KIND } from "@/helpers/community-list-wire.ts";
import { RequiredPublishError } from "@/client/runtime/required-publish.ts";
import { ConcordPublicationError } from "@/client/runtime/publisher.ts";
import { buildInviteLink, INVITE_BUNDLE_KIND, newInviteToken } from "@/helpers/invite-bundle.ts";
import { INVITE_LIST_KIND } from "@/helpers/invite-list.ts";
import { fakeRelayPool, Gate } from "@/client/__tests__/test-utils.ts";
import { settle } from "@/client/__tests__/settle.ts";
import type { RelayPool } from "applesauce-relay";

/** Includes nonenumerable error properties, nested causes, responses and byte secrets. */
function serializeDeep(value: unknown, seen: Set<unknown> = new Set()): string {
  if (value === null || (typeof value !== "object" && typeof value !== "function")) return String(value);
  if (value instanceof Uint8Array) return bytesToHex(value);
  if (seen.has(value)) return "[cycle]";
  seen.add(value);
  const parts = value instanceof Error ? [value.name, value.message, value.stack ?? ""] : [];
  for (const key of Object.getOwnPropertyNames(value)) {
    parts.push(`${key}=${serializeDeep((value as Record<string, unknown>)[key], seen)}`);
  }
  return parts.join("|");
}

async function running(options: { online?: boolean } = {}) {
  const fake = fakeRelayPool({ online: options.online });
  const relay = fake.pool.relay("wss://fake");
  relay.subscription = (filters) => concat(relay.request(filters), of("EOSE" as const));
  const store = new EventStore();
  const client = new ConcordClient({
    signer: new PrivateKeySigner(),
    pool: fake.pool,
    eventStore: store,
    storage: memoryStorage(),
    relays: ["wss://fake"],
    watchDirectInvites: false,
  });
  await client.start();
  return {
    client,
    fake,
    async teardown() {
      await settle();
      client.dispose();
      store.dispose();
      await settle();
    },
  };
}

const controlRumor = { kind: 3308, content: "{}", tags: [] as string[][] };
const refusal = [{ ok: false, from: "wss://fake", message: "blocked" }];
const failWith = (kind: number, outcome: "reject" | "refuse") => (event: NostrEvent) =>
  event.kind !== kind ? undefined : outcome === "reject" ? new Error("socket closed") : refusal;

function authorityReady(community: ConcordCommunity) {
  return firstValueFrom(community.authoritative$.pipe(filter(Boolean), timeout(3000)));
}

async function rejected(action: Promise<unknown>): Promise<unknown> {
  try {
    await action;
  } catch (error) {
    return error;
  }
  throw new Error("expected action to reject");
}

function expectFailure(error: unknown, outcome: "reject" | "refuse", stage?: string): void {
  if (outcome === "reject") expect((error as Error).message).toBe("socket closed");
  else {
    expect(error).toBeInstanceOf(RequiredPublishError);
    if (stage) expect((error as RequiredPublishError).stage).toBe(stage);
    expect((error as RequiredPublishError).responses).toEqual(refusal);
  }
}

describe("operation-owned failures through client and community", () => {
  it("failed Community List publication remains current until the matching save succeeds", async () => {
    const h = await running();
    try {
      h.fake.setPublishOutcome(failWith(COMMUNITY_LIST_FRAGMENT_KIND, "refuse"));
      await h.client.createNewCommunity("Saves", "", ["wss://fake"]);
      await settle();
      expect((await firstValueFrom(h.client.communityListStatus$)).publicationError).toBeInstanceOf(Error);
      h.fake.setPublishOutcome(() => undefined);
      await h.client.saveCommunityList();
      expect((await firstValueFrom(h.client.communityListStatus$)).publicationError).toBeUndefined();
    } finally {
      await h.teardown();
    }
  });

  for (const outcome of ["reject", "refuse"] as const) {
    it(`a plane publication the pool ${outcome}s rejects its originating action`, async () => {
      const h = await running();
      try {
        const community = await h.client.createNewCommunity("Planes", "", ["wss://fake"]);
        await authorityReady(community);
        await community.publishToPlane({ plane: "control" }, controlRumor, { plaintext: true });
        h.fake.setPublishOutcome(failWith(1059, outcome));
        const error = await rejected(community.publishToPlane({ plane: "control" }, controlRumor, { plaintext: true }));
        expect(error).toBeInstanceOf(ConcordPublicationError);
        const publication = error as ConcordPublicationError;
        expect(publication.target).toEqual({ plane: "control" });
        expect(publication.rumorId).toMatch(/^[0-9a-f]{64}$/);
        expect(publication.wrapId).toMatch(/^[0-9a-f]{64}$/);
        expect(publication.dispatched).toBe(true);
        expectFailure(publication.cause, outcome, "plane-publish");
        expectFailure(await rejected(publication.completion!), outcome, "plane-publish");
      } finally {
        await h.teardown();
      }
    });

    it(`a channel rekey the pool ${outcome}s rejects without advancing held keys`, async () => {
      const h = await running();
      try {
        const community = await h.client.createNewCommunity("Rekey", "", ["wss://fake"]);
        await authorityReady(community);
        const id = await community.admin.createChannel("secret", { private: true });
        await settle();
        const before = community.material.channels.find((channel) => channel.id === id);
        h.fake.setPublishOutcome(failWith(1059, outcome));
        expectFailure(
          await rejected(community.admin.rotateChannel(id, { keep: [] })),
          outcome,
          "private channel rotation",
        );
        expect(community.material.channels.find((channel) => channel.id === id)).toEqual(before);
      } finally {
        await h.teardown();
      }
    });

    it(`a direct channel grant the pool ${outcome}s rejects its originating action`, async () => {
      const h = await running();
      try {
        const community = await h.client.createNewCommunity("Grant", "", ["wss://fake"]);
        await authorityReady(community);
        const id = await community.admin.createChannel("granted", { private: true });
        await settle();
        h.fake.setPublishOutcome(failWith(1059, outcome));
        expectFailure(
          await rejected(community.admin.grantChannelAccess(id, getPublicKey(generateSecretKey()))),
          outcome,
          "channel-grant-publish",
        );
      } finally {
        await h.teardown();
      }
    });

    it(`a bundle refresh the pool ${outcome}s replaces its current link failure and recovers`, async () => {
      const h = await running();
      try {
        const community = await h.client.createNewCommunity("Refresh", "", ["wss://fake"]);
        await authorityReady(community);
        const link = await community.admin.createInvite({ base: "https://x.io" });
        h.fake.setPublishOutcome(failWith(INVITE_BUNDLE_KIND, outcome));
        await expect(community.refreshInviteBundles([link])).rejects.toBeInstanceOf(AggregateError);
        const first = community.inviteRefreshStatus$.value.failures[0];
        expect(first.signerPubkey).toBe(link.signerPubkey);
        expectFailure(first.error, outcome, "invite-bundle-refresh-publish");
        await expect(community.refreshInviteBundles([link])).rejects.toBeInstanceOf(AggregateError);
        const failures = community.inviteRefreshStatus$.value.failures;
        expect(failures).toHaveLength(1);
        expect(failures[0].error).not.toBe(first.error);
        expect(serializeDeep(failures)).not.toContain(link.token);
        expect(serializeDeep(failures)).not.toContain(link.signerSk);
        h.fake.setPublishOutcome(() => undefined);
        await community.refreshInviteBundles([link]);
        expect(community.inviteRefreshStatus$.value.failures).toEqual([]);
      } finally {
        await h.teardown();
      }
    });
  }

  it("mint failure rejects before recording an invite and private list failure stays on the manager", async () => {
    const h = await running();
    try {
      const community = await h.client.createNewCommunity("Unacked", "", ["wss://fake"]);
      await authorityReady(community);
      h.fake.setPublishOutcome(failWith(INVITE_BUNDLE_KIND, "refuse"));
      expectFailure(
        await rejected(community.admin.createInvite({ base: "https://x.io" })),
        "refuse",
        "invite-bundle-publish",
      );
      expect(h.client.invites.entries$.value).toHaveLength(0);
      h.fake.setPublishOutcome(failWith(INVITE_LIST_KIND, "refuse"));
      const error = await rejected(community.admin.createInvite({ base: "https://x.io" }));
      expectFailure(error, "refuse", "invite-list-publish");
      expect(h.client.invites.status$.value.publishError).toBe(error);
      const [link] = h.client.invites.entries$.value;
      expect(link).toBeDefined();
      expect(serializeDeep(error)).not.toContain(link.token);
      expect(serializeDeep(error)).not.toContain(link.signerSk);
      expect(h.client.invites.dirty$.value).toBe(true);
    } finally {
      await h.teardown();
    }
  });

  it("the secret walk reaches relay responses, transport errors, nested causes and byte arrays", () => {
    const token = bytesToHex(generateSecretKey());
    const placements = [
      new RequiredPublishError("invite-bundle-publish", [{ ok: false, from: "wss://fake", message: token }]),
      new RequiredPublishError("invite-bundle-publish", [{ ok: false, from: "wss://fake", error: new Error(token) }]),
      new RequiredPublishError("invite-bundle-publish", [], { cause: new Error(token) }),
      new RequiredPublishError("invite-bundle-publish", [], { cause: { event: { content: token } } }),
      new RequiredPublishError("invite-bundle-publish", [], { cause: { token: hexToBytes(token) } }),
    ];
    for (const error of placements) {
      expect(String(error)).not.toContain(token);
      expect(serializeDeep(error)).toContain(token);
    }
    expect(serializeDeep(new RequiredPublishError("invite-bundle-publish", refusal))).not.toContain(token);
  });

  it("incomplete startup read and blocked writes remain current on the Community List", async () => {
    const h = await running({ online: false });
    try {
      expect((await firstValueFrom(h.client.communityListStatus$)).readError).toBeInstanceOf(Error);
      await h.client.createNewCommunity("Offline", "", ["wss://fake"]);
      await expect(h.client.saveCommunityList()).rejects.toThrow();
      await expect(h.client.saveCommunityList()).rejects.toThrow();
      const status = await firstValueFrom(h.client.communityListStatus$);
      expect(status.pending).toBe(true);
      expect(status.readError).toBeInstanceOf(Error);
    } finally {
      await h.teardown();
    }
  });

  it("invalid refresh status never exposes invite tokens or signer secrets", async () => {
    const h = await running();
    try {
      const community = await h.client.createNewCommunity("Tokens", "", ["wss://fake"]);
      await authorityReady(community);
      const token = bytesToHex(generateSecretKey());
      const signerSk = bytesToHex(generateSecretKey());
      const link: ConcordInviteLink = {
        token,
        signerSk,
        signerPubkey: getPublicKey(hexToBytes(signerSk)),
        communityId: community.communityId,
        url: "concord://unused",
        channels: ["ff".repeat(32)],
        createdAt: 1,
        revoked: false,
      };
      await expect(community.refreshInviteBundles([link])).rejects.toBeInstanceOf(AggregateError);
      const failures = community.inviteRefreshStatus$.value.failures;
      expect(failures).toHaveLength(1);
      expect(failures[0].signerPubkey).toBe(link.signerPubkey);
      expect(serializeDeep(failures)).not.toContain(token);
      expect(serializeDeep(failures)).not.toContain(signerSk);
    } finally {
      await h.teardown();
    }
  });

  it("owner statuses are read-only, complete on disposal, and replace public diagnostic streams", async () => {
    const h = await running();
    try {
      const community = await h.client.createNewCommunity("Complete", "", ["wss://fake"]);
      expect("diagnostics$" in h.client).toBe(false);
      expect("diagnostics$" in community).toBe(false);
      expect("diagnostics$" in h.client.invites).toBe(false);
      expect("next" in h.client.invites.status$).toBe(false);
      expect("next" in community.inviteRefreshStatus$).toBe(false);
      let managerCompleted = false;
      let refreshCompleted = false;
      h.client.invites.status$.subscribe({ complete: () => managerCompleted = true });
      community.inviteRefreshStatus$.subscribe({ complete: () => refreshCompleted = true });
      h.client.stop();
      expect(managerCompleted).toBe(false);
      expect(refreshCompleted).toBe(true);
      h.client.dispose();
      expect(managerCompleted).toBe(true);
    } finally {
      await h.teardown();
    }
  });

  for (const action of ["plane", "grant"] as const) {
    it(`a ${action} publication rejected after stop still rejects its original caller`, async () => {
      const h = await running();
      try {
        const community = await h.client.createNewCommunity("Late", "", ["wss://fake"]);
        await authorityReady(community);
        const id = action === "grant" ? await community.admin.createChannel("granted", { private: true }) : "";
        await settle();
        const gate = new Gate<Parameters<RelayPool["publish"]>, Awaited<ReturnType<RelayPool["publish"]>>>();
        const publish = h.fake.pool.publish;
        h.fake.pool.publish = gate.wrap(publish.bind(h.fake.pool), (_relays, event) => event.kind === 1059);
        const pending = rejected(
          action === "plane"
            ? community.publishToPlane({ plane: "control" }, controlRumor, { plaintext: true })
            : community.admin.grantChannelAccess(id, getPublicKey(generateSecretKey())),
        );
        const attempt = await gate.next();
        // Let the send-first local echo settle while the relay acknowledgment remains parked.
        await settle();
        h.client.stop();
        h.fake.pool.publish = publish;
        attempt.fail(new Error("late refusal"));
        const error = await pending;
        if (action === "plane") {
          expect(error).toBeInstanceOf(ConcordPublicationError);
          const publication = error as ConcordPublicationError;
          expect((publication.cause as Error).message).toBe("late refusal");
          expect(publication.target).toEqual({ plane: "control" });
          expect((await rejected(publication.completion!) as Error).message).toBe("late refusal");
        } else expect((error as Error).message).toBe("late refusal");
        expect(h.client.invites.status$.value).toEqual({});
      } finally {
        await h.teardown();
      }
    });
  }

  it("action failures reject without printing warnings to the console", async () => {
    const warn = stub(console, "warn");
    const h = await running();
    try {
      const community = await h.client.createNewCommunity("Quiet", "", ["wss://fake"]);
      h.fake.setPublishOutcome(failWith(1059, "reject"));
      await expect(community.publishToPlane({ plane: "control" }, controlRumor, { plaintext: true })).rejects.toThrow();
      expect(warn.calls.length).toBe(0);
    } finally {
      warn.restore();
      await h.teardown();
    }
  });
});

async function inviteManager() {
  const signer = new PrivateKeySigner();
  const pubkey = await signer.getPublicKey();
  const fake = fakeRelayPool();
  const store = new EventStore();
  const invites = new ConcordInviteManager({
    signer,
    pool: fake.pool,
    eventStore: store,
    relays: ["wss://fake"],
    getCommunity: () => undefined,
  });
  const user = castUser(pubkey, store);
  await invites.start(user);
  let attempts = 0;
  let outcome: "accept" | "refuse" | "reject" = "accept";
  fake.setPublishOutcome((event) => {
    if (event.kind !== INVITE_LIST_KIND) return undefined;
    attempts++;
    return outcome === "refuse" ? refusal : outcome === "reject" ? new Error("socket closed") : undefined;
  });
  const linkSk = generateSecretKey();
  const token = newInviteToken();
  const link: ConcordInviteLink = {
    token: bytesToHex(token),
    signerSk: bytesToHex(linkSk),
    signerPubkey: getPublicKey(linkSk),
    communityId: "ab".repeat(32),
    url: buildInviteLink("https://app.example", getPublicKey(linkSk), token, ["wss://fake"]),
    createdAt: 1,
    revoked: false,
  };
  return {
    invites,
    user,
    link,
    setOutcome(next: typeof outcome) {
      outcome = next;
    },
    attempts: () => attempts,
    accepted: () => fake.published.filter((event) => event.kind === INVITE_LIST_KIND),
    async open(event: NostrEvent): Promise<{ entries: { token: string }[]; tombstones: { token: string }[] }> {
      return JSON.parse(await signer.nip44.decrypt(pubkey, event.content));
    },
    teardown() {
      invites.dispose();
      store.dispose();
    },
  };
}

describe("Invite List saves that no relay accepted (D-23)", () => {
  it("the next save republishes an Invite List that no relay accepted, tombstones included", async () => {
    const h = await inviteManager();
    try {
      h.setOutcome("refuse");
      await expect(h.invites.record(h.link)).rejects.toBeInstanceOf(RequiredPublishError);
      expect(h.invites.status$.value.publishError).toBeInstanceOf(RequiredPublishError);
      expect(h.invites.dirty$.value).toBe(true);
      expect(h.accepted()).toHaveLength(0);
      await settle();
      expect(h.attempts()).toBe(1);
      h.setOutcome("accept");
      await h.invites.save();
      expect(h.attempts()).toBe(2);
      expect((await h.open(h.accepted()[0])).entries.map((entry) => entry.token)).toEqual([h.link.token]);
      expect(h.invites.dirty$.value).toBe(false);
      expect(h.invites.status$.value.publishError).toBeUndefined();
      await h.invites.save();
      expect(h.attempts()).toBe(2);
      h.setOutcome("refuse");
      await expect(h.invites.tombstone(h.link)).rejects.toBeInstanceOf(RequiredPublishError);
      expect(h.attempts()).toBe(3);
      expect(h.invites.status$.value.publishError).toBeInstanceOf(RequiredPublishError);
      expect(h.invites.dirty$.value).toBe(true);
      h.setOutcome("accept");
      await h.invites.save();
      expect(h.attempts()).toBe(4);
      expect(h.accepted()).toHaveLength(2);
      expect((await h.open(h.accepted()[1])).tombstones.map((entry) => entry.token)).toEqual([h.link.token]);
      expect(h.invites.dirty$.value).toBe(false);
      expect(h.invites.status$.value.publishError).toBeUndefined();
    } finally {
      h.teardown();
    }
  });

  it("a save after stop and start republishes an Invite List whose publish the pool rejected", async () => {
    const h = await inviteManager();
    try {
      h.setOutcome("reject");
      await expect(h.invites.record(h.link)).rejects.toThrow("socket closed");
      expect((h.invites.status$.value.publishError as Error).message).toBe("socket closed");
      h.invites.stop();
      await h.invites.start(h.user);
      expect(h.invites.get(h.link.token)?.token).toBe(h.link.token);
      expect(h.invites.dirty$.value).toBe(true);
      h.setOutcome("accept");
      await h.invites.save();
      expect(h.attempts()).toBe(2);
      expect(h.accepted()).toHaveLength(1);
      expect((await h.open(h.accepted()[0])).entries.map((entry) => entry.token)).toEqual([h.link.token]);
    } finally {
      h.teardown();
    }
  });
});
