import { expect } from "@std/expect";
import { it } from "@std/testing/bdd";
import { bytesToHex, hexToBytes } from "@noble/hashes/utils.js";
import type { NostrEvent } from "applesauce-core/helpers/event";
import { generateSecretKey } from "applesauce-core/helpers/keys";
import { PrivateKeySigner } from "applesauce-signers/signers/private-key-signer";
import { BehaviorSubject, EMPTY, Observable, Subject } from "rxjs";
import { createCommunity } from "../../../helpers/community.ts";
import { controlSignerGroupKey } from "../../../helpers/crypto.ts";
import { foldControl } from "../../../helpers/control.ts";
import { unlockDirectInvite } from "../../../helpers/direct-invite.ts";
import { getInviteBundle, isInviteBundleRevoked, parseInviteLink } from "../../../helpers/invite-bundle.ts";
import { convertPrivateChannelMaterial } from "../../../helpers/keys.ts";
import type { JoinMaterial } from "../../../types.ts";
import { StreamSigners } from "../../runtime/auth.ts";
import type { ConcordDiagnostic } from "../../runtime/diagnostics.ts";
import { MaterialLedger } from "../../runtime/material-ledger.ts";
import { InviteService } from "../invite-service.ts";

const archived = { id: "ab".repeat(32), name: "archived", key: "cd".repeat(32), epoch: 3 };
const active = { id: "ef".repeat(32), name: "active", key: "bc".repeat(32), epoch: 4 };
const protocolRelay = "wss://relay.damus.io/";
const extraRelay = "wss://nos.lol/";

function successor(held: JoinMaterial): JoinMaterial {
  const controlRoot = new Uint8Array(32).fill(46);
  const rootEpoch = held.root_epoch + 1;
  return {
    ...held,
    root_epoch: rootEpoch,
    community_root: "45".repeat(32),
    control_root: bytesToHex(controlRoot),
    control_pk: controlSignerGroupKey(controlRoot, hexToBytes(held.community_id), rootEpoch).pk,
  };
}

async function fixture() {
  const signer = new PrivateKeySigner(generateSecretKey());
  const actor = await signer.getPublicKey();
  const { material } = await createCommunity({ ownerPubkey: actor, name: "Example", relays: [protocolRelay] });
  const initial = convertPrivateChannelMaterial({ ...material, channels: [archived, active] }, archived.id, 1234);
  const ledger = new MaterialLedger(initial, { save: () => {} });
  const sent: { wire: NostrEvent; relays: string[] }[] = [];
  const local: NostrEvent[] = [];
  const order: string[] = [];
  const diagnostics: ConcordDiagnostic[] = [];
  let canDo = true;
  let acknowledge = true;
  let beforeSend = () => {};
  let requests: Observable<NostrEvent> = EMPTY;
  const disposed$ = new Subject<void>();
  const refreshReady$ = new BehaviorSubject(true);
  const projected$ = new BehaviorSubject<JoinMaterial | undefined>(undefined);
  let disposed = false;
  const assertActive = () => {
    if (disposed) throw new Error("community disposed");
  };
  const invites = new InviteService({
    actor,
    signer,
    signers: new StreamSigners(),
    ledger,
    authority: {
      ready: () => Promise.resolve(),
      assertActive,
      assertEffect: assertActive,
      current: () => foldControl([], projected$.value ?? ledger.current.material),
    },
    refreshReady$,
    refreshView$: projected$,
    registry: {
      canDo: () => canDo,
      registerInviteLink: () => {
        order.push("register");
        return Promise.resolve();
      },
      unregisterInviteLink: () => {
        order.push("unregister");
        return Promise.resolve();
      },
    },
    publisher: {
      sendUnchanged: async (relays, wire, check) => {
        await Promise.resolve();
        beforeSend();
        check?.();
        order.push("send");
        sent.push({ wire, relays });
        return [{ ok: acknowledge, from: protocolRelay }];
      },
    },
    channels: {
      assertPrivateWrite: () => {},
      rotateChannel: () => Promise.reject(new Error("unexpected rotation")),
      deliverRead: () => Promise.reject(new Error("unexpected read delivery")),
    },
    relay: { request: () => requests },
    transport: () => [protocolRelay, extraRelay],
    protocolRelays: () => [protocolRelay],
    userOnAuthRequired: undefined,
    disposed$,
    diagnostics: { report: (entry) => diagnostics.push(entry) },
    store: { add: (wire) => local.push(wire) },
  });
  const update = (mutate: (material: JoinMaterial) => JoinMaterial) =>
    ledger.propose({
      initial: ledger.current.material,
      validate: () => true,
      reconcile: ({ material }) => ({ material: mutate(material) }),
    });
  return {
    invites,
    initial,
    ledger,
    sent,
    local,
    order,
    diagnostics,
    update,
    setRefreshReady: (ready: boolean) => refreshReady$.next(ready),
    project: (material: JoinMaterial) => projected$.next(material),
    deny: () => canDo = false,
    refuse: () => acknowledge = false,
    setBeforeSend: (hook: () => void) => beforeSend = hook,
    setRequests: (source: Observable<NostrEvent>) => requests = source,
    dispose: () => {
      disposed = true;
      disposed$.next();
      disposed$.complete();
      refreshReady$.complete();
      projected$.complete();
      ledger.dispose();
    },
  };
}

it("mint and refresh publish only active selected keys, never a locally converted private archive", async () => {
  const f = await fixture();
  const link = await f.invites.createInvite({
    base: "https://example.com",
    channels: [active.id],
    expiresAt: 9_999_999_999,
  });
  expect(f.initial.private_history?.length).toBe(1);
  expect(f.sent[0].relays).toEqual([protocolRelay, extraRelay]);
  expect(parseInviteLink(link.url).bootstrapRelays.map((relay) => new URL(relay).href)).toEqual([protocolRelay]);
  await f.update((held) => ({ ...held, channels: [{ ...active, epoch: 5 }] }));
  await f.invites.refreshInviteBundles([link]);
  for (const [index, { wire }] of f.sent.entries()) {
    expect(wire.pubkey).toBe(link.signerPubkey);
    const bundle = getInviteBundle(wire, hexToBytes(link.token));
    expect(bundle.channels).toEqual([{ ...active, epoch: index + 4 }]);
    expect(Object.hasOwn(bundle, "private_history")).toBe(false);
    expect(JSON.stringify(bundle)).not.toContain(f.initial.private_history![0].conv_key);
    expect(bundle.expires_at).toBe(9_999_999_999_000);
  }
});

it("refresh waits for hydrated successor authority and publishes only that coordinate", async () => {
  const f = await fixture();
  try {
    const link = await f.invites.createInvite({ base: "https://example.com" });
    f.setRefreshReady(false);
    f.project(f.initial);
    expect((await f.update(successor)).kind).toBe("installed");
    const refreshing = f.invites.refreshInviteBundles([link]);
    await Promise.resolve();
    expect(f.sent).toHaveLength(1);
    f.setRefreshReady(true);
    await Promise.resolve();
    expect(f.sent).toHaveLength(1);
    f.project(f.ledger.current.material);
    await refreshing;
    expect(f.sent).toHaveLength(2);
    const bundle = getInviteBundle(f.sent[1].wire, hexToBytes(link.token));
    expect(bundle).toMatchObject({ root_epoch: 1, community_root: "45".repeat(32) });
  } finally {
    f.dispose();
  }
});

it("superseding the captured coordinate or disposing cancels an unhydrated refresh", async () => {
  for (const dispose of [false, true]) {
    const f = await fixture();
    try {
      const link = await f.invites.createInvite({ base: "https://example.com" });
      f.setRefreshReady(false);
      const refreshing = f.invites.refreshInviteBundles([link]);
      if (dispose) f.dispose();
      else expect((await f.update(successor)).kind).toBe("installed");
      await refreshing;
      if (!dispose) f.setRefreshReady(true);
      expect(f.sent).toHaveLength(1);
    } finally {
      if (!dispose) f.dispose();
    }
  }
});

it("refresh revalidates permission at the transport boundary without logging link secrets", async () => {
  const f = await fixture();
  const link = await f.invites.createInvite({ base: "https://example.com" });
  f.setBeforeSend(f.deny);
  await f.invites.refreshInviteBundles([link]);
  await Promise.resolve();
  await Promise.resolve();
  expect(f.sent).toHaveLength(1);
  expect(f.diagnostics[0]).toMatchObject({ stage: "invite-bundle-refresh-publish", key: link.signerPubkey });
  expect(String(f.diagnostics[0].error)).not.toContain(link.token);
  expect(String(f.diagnostics[0].error)).not.toContain(link.signerSk);
});

it("a malformed secret is not forwarded from refresh to diagnostics or allowed to block other links", async () => {
  const f = await fixture();
  const link = await f.invites.createInvite({ base: "https://example.com" });
  const bad = { ...link, token: "z!".repeat(16) };
  await f.invites.refreshInviteBundles([bad, link]);
  expect(f.sent).toHaveLength(2);
  expect(f.diagnostics).toHaveLength(1);
  expect(f.diagnostics[0]).toMatchObject({ stage: "invite-bundle-refresh-skipped", key: link.signerPubkey });
  expect(String(f.diagnostics[0].error)).toBe("Error: invalid invite token");
});

it("revocation requires acknowledgment before unregistering the same signed coordinate", async () => {
  const f = await fixture();
  const link = await f.invites.createInvite({ base: "https://example.com" });
  const revoked = await f.invites.revokeInvite(link);
  expect(revoked.revoked).toBe(true);
  expect(f.sent[1].wire.pubkey).toBe(link.signerPubkey);
  expect(isInviteBundleRevoked(f.sent[1].wire)).toBe(true);
  expect(f.order.slice(-2)).toEqual(["send", "unregister"]);
  f.order.length = 0;
  f.refuse();
  await expect(f.invites.revokeInvite(link)).rejects.toThrow("no relay accepted the revocation");
  expect(f.order).toEqual(["send"]);
});

it("direct grant never carries the local archive and aborts if the read key moves during delivery lookup", async () => {
  const f = await fixture();
  const recipient = new PrivateKeySigner(generateSecretKey());
  const member = await recipient.getPublicKey();
  await f.invites.grantChannelAccess(active.id, member);
  const bundle = await unlockDirectInvite(f.sent[0].wire, recipient);
  expect(bundle?.channels).toEqual([active]);
  expect(Object.hasOwn(bundle!, "private_history")).toBe(false);

  f.setRequests(
    new Observable((observer) => {
      void f.update((held) => ({ ...held, channels: [{ ...active, epoch: active.epoch + 1 }] }))
        .then(() => observer.complete(), (error) => observer.error(error));
    }),
  );
  await expect(f.invites.grantChannelAccess(active.id, member)).rejects.toThrow("private channel capability changed");
  expect(f.sent).toHaveLength(1);
  expect(f.local).toHaveLength(1);
});

it("disposal cancels a silent inbox request without publishing a Direct Invite", async () => {
  const f = await fixture();
  const recipient = new PrivateKeySigner(generateSecretKey());
  const member = await recipient.getPublicKey();
  let opened!: () => void;
  const reading = new Promise<void>((resolve) => opened = resolve);
  let closed = false;
  f.setRequests(
    new Observable(() => {
      opened();
      return () => closed = true;
    }),
  );
  const granting = f.invites.grantChannelAccess(active.id, member);
  await reading;
  f.dispose();
  await expect(granting).rejects.toThrow("community disposed");
  expect(closed).toBe(true);
  expect(f.sent).toHaveLength(0);
});
