import { expect } from "@std/expect";
import { it } from "@std/testing/bdd";
import { FakeTime } from "@std/testing/time";
import type { NostrEvent } from "applesauce-core/helpers/event";
import type { PublishOptions, PublishResponse } from "applesauce-relay";
import { type ISigner, PrivateKeySigner } from "applesauce-signers";
import { createCommunity } from "@/helpers/community.ts";
import { decodeWrap } from "@/helpers/gift-wrap.ts";
import { deriveConcordKeys, wrapForTarget } from "@/helpers/keys.ts";
import { logger } from "@/logger.ts";
import { deferred } from "@/client/__tests__/test-utils.ts";
import { StreamSigners } from "@/client/runtime/auth.ts";
import { ConcordPublicationError, PublishedLocalEchoError, Publisher } from "@/client/runtime/publisher.ts";

const relays = ["wss://relay.example/"];
const target = { plane: "control" } as const;
type Inputs = ConstructorParameters<typeof Publisher>[0];

async function fixture(build: (signer: PrivateKeySigner) => Partial<Inputs> = () => ({})) {
  const signer = new PrivateKeySigner(Uint8Array.from({ length: 32 }, () => 2));
  const owner = await signer.getPublicKey();
  const genesis = await createCommunity({ ownerPubkey: owner, name: "Publisher fixture", relays });
  const channelId = genesis.generalChannelId;
  const keys = deriveConcordKeys(genesis.material, [{ channel_id: channelId, name: "general", private: false }]);
  const sent: { urls: Parameters<Inputs["pool"]["publish"]>[0]; wire: NostrEvent; options?: PublishOptions }[] = [];
  const echoed: NostrEvent[] = [];
  const reports: unknown[] = [];
  const signers = new StreamSigners();
  const overrides = build(signer);
  const publisher = new Publisher({
    signer,
    signers,
    log: logger,
    keys: () => keys,
    relays: () => relays,
    messageExpiration: () => undefined,
    route: async () => ({ assertCurrent: () => {} }),
    terminalSettled: () => undefined,
    report: (_, error) => reports.push(error),
    ...overrides,
    pool: {
      publish: async (urls, wire, options) => {
        sent.push({ urls, wire, options });
        return overrides.pool?.publish(urls, wire, options) ?? [{ from: relays[0], ok: true }];
      },
    },
    echo: async (wire, acceptedRelays) => {
      echoed.push(wire);
      await overrides.echo?.(wire, acceptedRelays);
    },
  });
  return { publisher, draft: genesis.controlRumors[0], channelId, signer, owner, keys, signers, sent, echoed, reports };
}

async function drainAtDeadline(publisher: Publisher, time: FakeTime) {
  const drain = publisher.drain(Date.now() + 1);
  await time.tickAsync(1);
  return await drain;
}

for (const blockedAt of ["route", "signer"] as const) {
  it(`bounds admission while a ${blockedAt} hangs; timeout does not release ownership or permit a late send`, async () => {
    using time = new FakeTime(1_700_000_000_000);
    const entered = deferred();
    const unblock = deferred();
    let calls = 0;
    const f = await fixture((signer) => {
      const pause = async () => {
        if (++calls !== 1) return;
        entered.resolve();
        await unblock.promise;
      };
      const blockedSigner: ISigner = {
        getPublicKey: () => signer.getPublicKey(),
        signEvent: async (draft) => {
          await pause();
          return signer.signEvent(draft);
        },
      };
      return {
        maxPending: 1,
        signingTimeoutMs: 20,
        ...(blockedAt === "route"
          ? {
            route: async () => {
              await pause();
              return { assertCurrent: () => {} };
            },
          }
          : { signer: blockedSigner }),
      };
    });
    const publish = f.publisher.publish(target, f.draft);
    const timeout = expect(publish).rejects.toThrow("timed out");
    await entered.promise;
    await expect(f.publisher.publish(target, f.draft)).rejects.toThrow("capacity exhausted");
    await time.tickAsync(20);
    await timeout;
    await expect(f.publisher.publish(target, f.draft)).rejects.toThrow("capacity exhausted");
    expect(calls).toBe(1);
    expect(await drainAtDeadline(f.publisher, time)).toEqual({ kind: "incomplete", operations: ["publish:1"] });

    unblock.resolve();
    expect(await f.publisher.drain(Date.now() + 100)).toEqual({ kind: "settled" });
    expect(f.sent).toEqual([]);
    expect(f.echoed).toEqual([]);
    expect(f.signers.pubkeys()).toEqual([]);

    const rumorId = await f.publisher.publish(target, f.draft);
    const [{ urls, wire, options }] = f.sent;
    expect(urls).toEqual(relays);
    expect(options?.waitForAuth).toEqual([wire.pubkey]);
    expect(options?.onAuthRequired).toBe(f.signers.onAuthRequired);
    expect(f.signers.get(wire.pubkey)).toBeDefined();
    expect(f.echoed).toEqual([wire]);
    expect(decodeWrap(wire, f.keys.control.convKey)?.rumor).toMatchObject({
      id: rumorId,
      pubkey: f.owner,
      kind: f.draft.kind,
      content: f.draft.content,
    });
    expect(await f.publisher.drain(Date.now() + 100)).toEqual({ kind: "settled" });
  });
}

it("retires a pending signer on disposal without letting its late signature publish", async () => {
  using time = new FakeTime(1_700_000_000_000);
  const signing = deferred();
  const release = deferred();
  const signed = deferred();
  const f = await fixture((signer) => ({
    maxPending: 1,
    signer: {
      getPublicKey: () => signer.getPublicKey(),
      signEvent: async (draft) => {
        signing.resolve();
        await release.promise;
        const event = await signer.signEvent(draft);
        signed.resolve();
        return event;
      },
    },
  }));
  let failure: unknown;
  const publish = f.publisher.publish(target, f.draft).catch((error: unknown) => failure = error);
  await signing.promise;
  try {
    await expect(f.publisher.publish(target, f.draft)).rejects.toThrow("capacity exhausted");
    f.publisher.dispose();
    const drain = f.publisher.drain(Date.now());
    // Flush current work without advancing time or releasing the signer.
    await time.tickAsync(0);
    expect(failure).toMatchObject({ message: expect.stringContaining("disposed") });
    expect(await drain).toEqual({ kind: "settled" });
    expect(f.sent).toEqual([]);
    expect(f.echoed).toEqual([]);
    expect(f.signers.pubkeys()).toEqual([]);
  } finally {
    release.resolve();
    await signed.promise;
    await time.tickAsync(0);
    await publish;
  }
  expect(f.sent).toEqual([]);
  expect(f.echoed).toEqual([]);
  expect(f.signers.pubkeys()).toEqual([]);
  expect(await f.publisher.drain(Date.now())).toEqual({ kind: "settled" });
});

it("rechecks Guestbook permission after the local durable echo and never sends after demotion", async () => {
  const echoStarted = deferred();
  const commit = deferred();
  let mayWrite = true;
  const f = await fixture(() => ({
    route: async () => ({
      assertCurrent() {
        if (!mayWrite) throw new Error("writer was demoted");
      },
    }),
    echo: async () => {
      echoStarted.resolve();
      await commit.promise;
    },
  }));
  const publish = f.publisher.publish({ plane: "guestbook" }, { kind: 3306, content: "join", tags: [] });
  const rejected = publish.catch((error: unknown) => error);
  await echoStarted.promise;
  expect(f.echoed).toHaveLength(1);
  expect(f.sent).toEqual([]);
  mayWrite = false;
  commit.resolve();
  const error = await rejected;
  expect(error).toBeInstanceOf(ConcordPublicationError);
  expect(error).toMatchObject({
    wrapId: f.echoed[0].id,
    rumorId: expect.any(String),
    target: { plane: "guestbook" },
    dispatched: false,
    completion: undefined,
    cause: { message: "writer was demoted" },
  });
  expect(f.sent).toEqual([]);
  expect(await f.publisher.drain(Date.now() + 100)).toEqual({ kind: "settled" });
});

it("sends non-required-ack Control before its own echo changes the author's authority", async () => {
  const order: string[] = [];
  let mayWrite = true;
  const f = await fixture(() => ({
    route: async () => ({
      assertCurrent() {
        if (!mayWrite) throw new Error("writer was demoted");
      },
    }),
    pool: {
      publish: async () => {
        order.push("send");
        return [{ from: relays[0], ok: true }];
      },
    },
    echo: async () => {
      order.push("self-demotion");
      mayWrite = false;
    },
  }));
  const id = await f.publisher.publish(target, f.draft);
  expect(order).toEqual(["send", "self-demotion"]);
  expect(f.sent).toHaveLength(1);
  expect(f.echoed).toEqual([f.sent[0].wire]);
  expect(id).toBe(decodeWrap(f.sent[0].wire, f.keys.control.convKey)?.rumor.id);
  expect(await f.publisher.drain(Date.now() + 100)).toEqual({ kind: "settled" });
  // The first publication was allowed to change authority, not to bypass it for a later one.
  await expect(f.publisher.publish(target, f.draft)).rejects.toThrow("writer was demoted");
  expect(f.sent).toHaveLength(1);
});

it("neither sends nor echoes Control if externally demoted while its signer is pending", async () => {
  const signing = deferred();
  const release = deferred();
  let mayWrite = true;
  const f = await fixture((signer) => ({
    signer: {
      getPublicKey: () => signer.getPublicKey(),
      signEvent: async (draft) => {
        signing.resolve();
        await release.promise;
        return signer.signEvent(draft);
      },
    },
    route: async () => ({
      assertCurrent() {
        if (!mayWrite) throw new Error("writer was demoted");
      },
    }),
  }));
  const rejected = expect(f.publisher.publish(target, f.draft)).rejects.toThrow("writer was demoted");
  await signing.promise;
  try {
    expect(f.sent).toEqual([]);
    expect(f.echoed).toEqual([]);
    mayWrite = false;
  } finally {
    release.resolve();
  }
  await rejected;
  expect(f.sent).toEqual([]);
  expect(f.echoed).toEqual([]);
  expect(await f.publisher.drain(Date.now() + 100)).toEqual({ kind: "settled" });
});

it("does not send timed chat when the signed expiration passes while the local echo is pending", async () => {
  using time = new FakeTime(1_700_000_000_000);
  const echoStarted = deferred();
  const commit = deferred();
  const f = await fixture(() => ({
    messageExpiration: () => 1,
    echo: async () => {
      echoStarted.resolve();
      await commit.promise;
    },
  }));
  const publish = f.publisher.publish({ plane: "channel", channelId: f.channelId }, {
    kind: 9,
    content: "Timed durable chat",
    tags: [["channel", f.channelId]],
  });
  const rejected = publish.catch((error: unknown) => error);
  await echoStarted.promise;
  await time.tickAsync(1_000);
  commit.resolve();
  const error = await rejected;
  expect(error).toBeInstanceOf(ConcordPublicationError);
  expect(error).toMatchObject({
    wrapId: f.echoed[0].id,
    rumorId: expect.any(String),
    target: { plane: "channel", channelId: f.channelId },
    dispatched: false,
    completion: undefined,
    cause: { message: expect.stringContaining("expired") },
  });
  expect(f.sent).toEqual([]);
  expect(await f.publisher.drain(Date.now() + 100)).toEqual({ kind: "settled" });
});

it("reports remote acceptance when disposed before a required acknowledgment arrives", async () => {
  using time = new FakeTime(1_700_000_000_000);
  const sending = deferred();
  const ack = deferred<PublishResponse[]>();
  const f = await fixture(() => ({
    pool: {
      publish: () => {
        sending.resolve();
        return ack.promise;
      },
    },
  }));
  const publish = f.publisher.publish(target, f.draft, { requiredAckStage: "writer ledger" });
  const failure = publish.catch((error: unknown) => error);
  await sending.promise;
  expect(f.sent).toHaveLength(1);
  expect(f.echoed).toEqual([]);
  f.publisher.dispose();
  await expect(f.publisher.publish(target, f.draft)).rejects.toThrow("disposed");
  expect(await drainAtDeadline(f.publisher, time)).toEqual({ kind: "incomplete", operations: ["publish:1"] });

  ack.resolve([{ from: relays[0], ok: true }]);
  const error = await failure;
  expect(error).toBeInstanceOf(PublishedLocalEchoError);
  expect(error).toMatchObject({ wrapId: f.sent[0].wire.id, cause: expect.any(Error) });
  expect(f.echoed).toEqual([]);
  expect(await f.publisher.drain(Date.now() + 100)).toEqual({ kind: "settled" });
  expect(f.sent).toHaveLength(1);
});

it("owns a required-ack publication through an accepted relay and a failing echo, even after disposal", async () => {
  using time = new FakeTime(1_700_000_000_000);
  const echoStarted = deferred<readonly string[] | undefined>();
  const echo = deferred();
  const f = await fixture(() => ({
    pool: { publish: async () => [{ from: "wss://refused.example/", ok: false }, { from: relays[0], ok: true }] },
    echo: (_, acceptedRelays) => {
      echoStarted.resolve(acceptedRelays);
      return echo.promise;
    },
  }));
  const failure = f.publisher.publish(target, f.draft, { requiredAckStage: "writer ledger" })
    .catch((error: unknown) => error);
  expect(await echoStarted.promise).toEqual(relays);
  expect(f.echoed).toEqual([f.sent[0].wire]);
  f.publisher.dispose();
  expect(await drainAtDeadline(f.publisher, time)).toEqual({ kind: "incomplete", operations: ["publish:1"] });
  const cause = new Error("durable echo failed");
  echo.reject(cause);
  const error = await failure;
  expect(error).toBeInstanceOf(PublishedLocalEchoError);
  expect(error).toMatchObject({ wrapId: f.sent[0].wire.id });
  if (error instanceof PublishedLocalEchoError) expect(error.cause).toBe(cause);
  expect(await f.publisher.drain(Date.now() + 100)).toEqual({ kind: "settled" });
  expect(f.sent).toHaveLength(1);
});

it("keeps the action pending after local echo and rejects its exact rumor on late zero acknowledgment", async () => {
  using time = new FakeTime(1_700_000_000_000);
  const ack = deferred<PublishResponse[]>();
  const echoed = deferred();
  const f = await fixture(() => ({
    maxPending: 1,
    pool: { publish: () => ack.promise },
    echo: async () => echoed.resolve(),
  }));
  let settled = false;
  const publishing = f.publisher.publish(target, f.draft).catch((error) => {
    settled = true;
    return error as ConcordPublicationError;
  });
  await echoed.promise;
  expect(settled).toBe(false);
  await expect(f.publisher.publish(target, f.draft)).rejects.toThrow("capacity exhausted");
  f.publisher.dispose();
  expect(await drainAtDeadline(f.publisher, time)).toEqual({ kind: "incomplete", operations: ["publish:1"] });
  ack.resolve([{ from: relays[0], ok: false }]);
  expect(await f.publisher.drain(Date.now() + 100)).toEqual({ kind: "settled" });
  const error = await publishing;
  expect(error).toBeInstanceOf(ConcordPublicationError);
  expect((error as ConcordPublicationError).rumorId).toEqual(
    decodeWrap(f.sent[0].wire, f.keys.control.convKey)?.rumor.id,
  );
  expect(f.reports).toHaveLength(0);
});

for (const plane of ["control", "dissolved"] as const) {
  it(`owns a send-first ${plane} dispatch after its local echo fails without claiming a relay acknowledgment`, async () => {
    using time = new FakeTime(1_700_000_000_000);
    const sendStarted = deferred();
    const relayAck = deferred<PublishResponse[]>();
    const echoCause = new Error("local echo failed");
    const f = await fixture(() => ({
      maxPending: 1,
      pool: {
        publish: () => {
          sendStarted.resolve();
          return relayAck.promise;
        },
      },
      echo: async () => {
        throw echoCause;
      },
    }));
    const result = f.publisher.publish({ plane }, f.draft).catch((error: unknown) => error);
    await sendStarted.promise;
    const error = await result;
    expect(error).toBeInstanceOf(ConcordPublicationError);
    expect((error as ConcordPublicationError).cause).toBe(echoCause);
    expect(error).not.toBeInstanceOf(PublishedLocalEchoError);
    expect(f.sent).toHaveLength(1);
    expect(f.echoed).toEqual([f.sent[0].wire]);
    expect(f.reports).toEqual([]);
    await expect(f.publisher.publish({ plane }, f.draft)).rejects.toThrow("capacity exhausted");
    f.publisher.dispose();
    expect(await drainAtDeadline(f.publisher, time)).toEqual({ kind: "incomplete", operations: ["publish:1"] });

    // An eventual relay failure is reported separately. The earlier local error
    // neither proved acceptance nor canceled the already-dispatched send.
    relayAck.resolve([{ from: relays[0], ok: false }]);
    expect(await f.publisher.drain(Date.now() + 100)).toEqual({ kind: "settled" });
    await expect((error as ConcordPublicationError).completion).rejects.toThrow();
    expect(f.reports).toHaveLength(0);
    expect(f.sent).toHaveLength(1);
  });
}

it("sends a prepared signed artifact unchanged and shares publication capacity with drafts", async () => {
  using time = new FakeTime(1_700_000_000_000);
  const started = deferred();
  const ack = deferred<PublishResponse[]>();
  const f = await fixture(() => ({
    maxPending: 1,
    pool: {
      publish: () => {
        started.resolve();
        return ack.promise;
      },
    },
  }));
  const { wrap, key } = await wrapForTarget(f.keys, target, f.signer, f.draft);
  f.signers.register([key]);
  let active = true;
  const assertCurrent = () => {
    if (!active) throw new Error("artifact authority changed");
  };
  const denied = f.publisher.sendUnchanged(relays, wrap, assertCurrent);
  active = false;
  await expect(denied).rejects.toThrow("artifact authority changed");
  expect(f.sent).toEqual([]);
  active = true;
  const publishing = f.publisher.sendUnchanged(relays, wrap, assertCurrent);
  await started.promise;
  expect(f.sent[0].wire).toBe(wrap);
  expect(f.echoed).toEqual([]);
  await expect(f.publisher.publish(target, f.draft)).rejects.toThrow("capacity exhausted");
  f.publisher.dispose();
  expect(await drainAtDeadline(f.publisher, time)).toEqual({ kind: "incomplete", operations: ["publish:2"] });
  const responses = [{ from: relays[0], ok: true }];
  ack.resolve(responses);
  expect(await publishing).toEqual(responses);
  expect(await f.publisher.drain(Date.now() + 100)).toEqual({ kind: "settled" });
});
