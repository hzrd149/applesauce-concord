import { expect } from "@std/expect";
import { it } from "@std/testing/bdd";
import { stub } from "@std/testing/mock";
import { FakeTime } from "@std/testing/time";
import { bytesToHex } from "@noble/hashes/utils.js";
import type { NostrEvent } from "applesauce-core/helpers/event";
import { RelayPool, type RelayPoolOptions } from "applesauce-relay";
import { PrivateKeySigner } from "applesauce-signers";
import { EMPTY, NEVER, type Observable, Subject } from "rxjs";
import { InviteBundleFactory } from "@/factories/invite-bundle.ts";
import { communityId } from "@/helpers/crypto.ts";
import { buildInviteLink, INVITE_BUNDLE_KIND, newInviteToken } from "@/helpers/invite-bundle.ts";
import { ConcordClient } from "@/client/client.ts";
import { memoryStorage } from "@/client/storage/key-value/memory.ts";
import { deferred } from "./test-utils.ts";

const RELAY = "wss://relay.damus.io";

// Only the wire is simulated: RelayPool/RelayGroup/Relay own the real AUTH,
// request lifetime, first-response timeout, retries and cohort settlement.
function wirePool(event: NostrEvent, mode: "auth" | "silent" | "partial" | "refuse") {
  const frames: unknown[][] = [];
  let authenticated = false;
  class Socket {
    readyState = 0;
    onopen: (() => void) | null = null;
    onmessage: ((event: { data: string }) => void) | null = null;
    onclose: ((event: { wasClean: boolean; code: number }) => void) | null = null;
    onerror = null;

    constructor(_url: string) {
      setTimeout(() => {
        this.readyState = 1;
        this.onopen?.();
      }, 0);
    }

    send(data: string): void {
      const frame = JSON.parse(data) as unknown[];
      frames.push(frame);
      queueMicrotask(() => {
        if (this.readyState !== 1) return;
        if (frame[0] === "REQ") {
          if (!(frame[2] as { kinds?: number[] }).kinds?.includes(INVITE_BUNDLE_KIND)) {
            this.receive(["EOSE", frame[1]]);
            return;
          }
          if (mode === "silent") return;
          if (mode === "partial") {
            this.receive(["EVENT", frame[1], event]);
          } else if (!authenticated) {
            this.receive(["AUTH", "challenge"]);
            this.receive(["CLOSED", frame[1], "auth-required: approve authentication"]);
          } else {
            this.receive(["EVENT", frame[1], event]);
            this.receive(["EOSE", frame[1]]);
          }
        } else if (frame[0] === "AUTH") {
          authenticated = mode !== "refuse";
          this.receive(["OK", (frame[1] as NostrEvent).id, authenticated, authenticated ? "" : "blocked: denied"]);
        }
      });
    }

    receive(frame: unknown[]): void {
      this.onmessage?.({ data: JSON.stringify(frame) });
    }

    close(): void {
      this.readyState = 3;
      this.onclose?.({ wasClean: true, code: 1000 });
    }
  }
  const pool = new RelayPool({
    WebSocket: Socket as unknown as RelayPoolOptions["WebSocket"],
    keepAlive: 60000,
  });
  return { pool, frames };
}

async function setup(mode: Parameters<typeof wirePool>[1], time: FakeTime) {
  const linkSigner = new PrivateKeySigner();
  const owner = await new PrivateKeySigner().getPublicKey();
  const salt = new Uint8Array(32);
  const token = newInviteToken();
  // A valid but expired bundle gives a distinct downstream error, proving that
  // joinByLink actually received/decrypted the bundle without starting sync.
  const event = await InviteBundleFactory.create({
    owner,
    owner_salt: bytesToHex(salt),
    community_id: bytesToHex(communityId(owner, salt)),
    community_root: "cd".repeat(32),
    root_epoch: 0,
    name: "Expired",
    relays: [RELAY],
    channels: [],
    expires_at: 1,
  }, token).sign(linkSigner);
  const { pool, frames } = wirePool(event, mode);
  let inviteSource: Observable<NostrEvent> | undefined;
  const request = pool.request.bind(pool);
  const requests = stub(pool, "request", (relays, filters, options) => {
    const list = Array.isArray(filters) ? filters : [filters];
    return list.some((filter) =>
        typeof filter === "object" && "kinds" in filter && filter.kinds?.includes(INVITE_BUNDLE_KIND)
      )
      ? inviteSource ?? request(relays, filters, options)
      : EMPTY;
  });
  const subscriptions = stub(pool, "subscription", () => NEVER);
  const signer = new PrivateKeySigner();
  const client = new ConcordClient({
    signer,
    pool,
    storage: memoryStorage(),
    relays: [RELAY],
    watchDirectInvites: false,
  });
  const starting = client.start();
  await time.tickAsync(0);
  await starting;
  frames.length = 0;
  const link = buildInviteLink("https://app.example", await linkSigner.getPublicKey(), token, [RELAY]);
  return {
    client,
    signer,
    frames,
    requests,
    link,
    event,
    linkSigner,
    setInviteSource: (source: Observable<NostrEvent>) => inviteSource = source,
    close() {
      client.dispose();
      requests.restore();
      subscriptions.restore();
      pool.close();
    },
  };
}

it("joinByLink waits for late revocations and resolves timestamp ties by lowest ID in either arrival order", async () => {
  using time = new FakeTime();
  const h = await setup("silent", time);
  try {
    const revoked = await InviteBundleFactory.revoke().sign(h.linkSigner);
    const live = await h.linkSigner.signEvent({ ...h.event, created_at: revoked.created_at });
    const expected = revoked.id < live.id ? "invite bundle not found or revoked" : "invite expired";
    for (const editions of [[live, revoked], [revoked, live]]) {
      const source = new Subject<NostrEvent>();
      h.setInviteSource(source);
      let settled = false;
      const joining = h.client.joinByLink(h.link).catch((error: Error) => {
        settled = true;
        return error.message;
      });
      source.next(editions[0]);
      await time.tickAsync(1);
      expect(settled).toBe(false);
      source.next(editions[1]);
      source.complete();
      expect(await joining).toBe(expected);
    }
    const source = new Subject<NostrEvent>();
    h.setInviteSource(source);
    const joining = h.client.joinByLink(h.link).catch((error: Error) => error.message);
    source.next(live);
    source.next(await h.linkSigner.signEvent({ ...revoked, created_at: live.created_at + 1 }));
    source.next(live);
    source.complete();
    expect(await joining).toBe("invite bundle not found or revoked");
  } finally {
    h.close();
  }
});

it("joinByLink waits beyond ten seconds for remote signer approval using bounded relay request options", async () => {
  using time = new FakeTime();
  const h = await setup("auth", time);
  const approval = deferred<void>();
  const signEvent = h.signer.signEvent.bind(h.signer);
  using signing = stub(h.signer, "signEvent", async (draft) => {
    await approval.promise;
    return signEvent(draft);
  });
  try {
    let settled = false;
    const joining = h.client.joinByLink(h.link).catch((error: Error) => {
      settled = true;
      return error.message;
    });
    await time.tickAsync(0);
    expect(signing.calls).toHaveLength(1);
    expect(signing.calls[0].args[0].kind).toBe(22242);
    await time.tickAsync(15000);
    expect(settled).toBe(false);
    expect(h.frames.filter(([verb]) => verb === "REQ")).toHaveLength(1);
    const options = h.requests.calls.find(({ args }) =>
      Array.isArray(args[1]) && args[1].some((filter) => filter.kinds?.includes(INVITE_BUNDLE_KIND))
    )!.args[2]!;
    expect(options.timeout).toBe(10000);
    expect(options.waitForAuth).toBe(true);
    expect(options.onAuthRequired).toBeInstanceOf(Function);
    // Do not disable the dependency's bounded AUTH policy.
    expect(options.authTimeout).not.toBe(false);
    approval.resolve();
    await time.tickAsync(0);
    expect(await joining).toBe("invite expired");
    expect(h.frames.filter(([verb]) => verb === "REQ")).toHaveLength(2);
    expect(h.frames.filter(([verb]) => verb === "AUTH")).toHaveLength(1);
  } finally {
    h.close();
  }
});

for (const mode of ["silent", "partial"] as const) {
  it(`joinByLink terminates a ${mode} relay after ten seconds of network time`, async () => {
    using time = new FakeTime();
    const h = await setup(mode, time);
    try {
      let result: string | undefined;
      const joining = h.client.joinByLink(h.link).catch((error: Error) => result = error.message);
      await time.tickAsync(9999);
      expect(result).toBeUndefined();
      await time.tickAsync(1);
      await joining;
      expect(result).toBe("invite bundle not found or revoked");
      expect(h.frames.filter(([verb]) => verb === "REQ")).toHaveLength(1);
      expect(h.frames.some(([verb]) => verb === "CLOSE")).toBe(true);
    } finally {
      h.close();
    }
  });
}

for (const outcome of ["unanswered", "cancelled", "refused"] as const) {
  it(`joinByLink bounds ${outcome} authentication without retrying the request`, async () => {
    using time = new FakeTime();
    const h = await setup(outcome === "refused" ? "refuse" : "auth", time);
    const signEvent = h.signer.signEvent.bind(h.signer);
    using signing = stub(h.signer, "signEvent", (draft) => {
      if (outcome === "unanswered") return new Promise<Awaited<ReturnType<typeof signEvent>>>(() => {});
      if (outcome === "cancelled") return Promise.reject(new Error("user cancelled"));
      return signEvent(draft);
    });
    try {
      let result: string | undefined;
      const joining = h.client.joinByLink(h.link).catch((error: Error) => result = error.message);
      await time.tickAsync(29999);
      expect(result).toBeUndefined();
      await time.tickAsync(1);
      await joining;
      expect(result).toBe("invite bundle not found or revoked");
      expect(signing.calls).toHaveLength(1);
      expect(h.frames.filter(([verb]) => verb === "REQ")).toHaveLength(1);
    } finally {
      h.close();
    }
  });
}
