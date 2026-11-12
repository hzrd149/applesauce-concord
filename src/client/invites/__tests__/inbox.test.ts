import { describe, it } from "@std/testing/bdd";
import { expect } from "@std/expect";
import { EventStore } from "applesauce-core";
import { blankEventTemplate } from "applesauce-core/factories";
import { nip44 } from "applesauce-core/helpers/encryption";
import { finalizeEvent, type NostrEvent } from "applesauce-core/helpers/event";
import { generateSecretKey, getPublicKey } from "applesauce-core/helpers/keys";
import { GiftWrap } from "applesauce-common/operations";
import { unlockGiftWrap } from "applesauce-common/helpers/gift-wrap";
import { PrivateKeySigner } from "applesauce-signers";
import { BehaviorSubject } from "rxjs";

import { createCommunity } from "../../../helpers/community.ts";
import { buildInviteBundle } from "../../../helpers/invite-bundle.ts";
import { setDirectInviteBundle } from "../../../operations/direct-invite.ts";
import type { InviteBundle } from "../../../types.ts";
import { ConcordDirectInvitesModel, type DirectInviteInbox } from "../inbox.ts";

const recipient = new PrivateKeySigner(generateSecretKey());
const recipientPub = await recipient.getPublicKey();

async function bundle(expires_at?: number): Promise<InviteBundle> {
  const owner = getPublicKey(generateSecretKey());
  const { material } = await createCommunity({ ownerPubkey: owner, name: "T", relays: ["wss://r"] });
  return buildInviteBundle(material, { creator_npub: owner, ...(expires_at ? { expires_at } : {}) });
}

/** Seals and wraps a kind 3313 rumor by hand so a test controls its content and the outer `k` index tag. */
async function wrap(content: string, options: { indexed?: boolean; created_at?: number } = {}): Promise<NostrEvent> {
  const inviter = new PrivateKeySigner(generateSecretKey());
  const draft = { ...blankEventTemplate(3313), created_at: 1, content };
  const rumor = await GiftWrap.toRumor(inviter)(draft);
  const seal = await GiftWrap.sealRumor(recipientPub, inviter)(rumor);
  const ephemeral = generateSecretKey();
  const tags = options.indexed === false ? [["p", recipientPub]] : [["p", recipientPub], ["k", "3313"]];
  return finalizeEvent({
    kind: 1059,
    created_at: options.created_at ?? 1,
    tags,
    content: nip44.encrypt(JSON.stringify(seal), nip44.getConversationKey(ephemeral, recipientPub)),
  }, ephemeral);
}

async function inviteContent(invite: InviteBundle): Promise<string> {
  return (await setDirectInviteBundle(invite)(blankEventTemplate(3313))).content;
}

/** Folds `wraps` (unlocking those listed in `unlocked`) and returns the latest inbox. */
async function fold(
  wraps: NostrEvent[],
  unlocked: NostrEvent[] = [],
  dismissed: ReadonlySet<string> = new Set(),
): Promise<DirectInviteInbox> {
  for (const event of unlocked) await unlockGiftWrap(event, recipient);
  const store = new EventStore();
  let inbox: DirectInviteInbox | undefined;
  const sub = ConcordDirectInvitesModel(recipientPub, new BehaviorSubject(dismissed))(store).subscribe((value) => {
    inbox = value;
  });
  try {
    for (const event of wraps) store.add(event);
    return inbox!;
  } finally {
    sub.unsubscribe();
    store.dispose();
  }
}

describe("ConcordDirectInvitesModel (CORD-05 §6)", () => {
  it("lists locked indexed wraps as pending and decrypted valid invites as invites", async () => {
    const locked = await wrap(await inviteContent(await bundle()), { created_at: 2 });
    const open = await wrap(await inviteContent(await bundle()), { created_at: 1 });

    const inbox = await fold([locked, open], [open]);

    expect(inbox.pending).toEqual([locked]);
    expect(inbox.invites).toHaveLength(1);
    expect(inbox.all).toEqual(inbox.invites);
  });

  it("only counts an untagged wrap once it decrypts to an invite", async () => {
    const content = await inviteContent(await bundle());
    const untaggedLocked = await wrap(content, { indexed: false });
    const untaggedOpen = await wrap(content, { indexed: false });

    const inbox = await fold([untaggedLocked, untaggedOpen], [untaggedOpen]);

    expect(inbox.pending).toEqual([]);
    expect(inbox.invites).toHaveLength(1);
  });

  it("rejects an invite whose decrypted envelope exceeds the CORD-02 Appendix B ceiling", async () => {
    // Without the cap this padded but otherwise valid bundle would decode into an invite.
    const padded = JSON.stringify({ ...JSON.parse(await inviteContent(await bundle())), padding: "x".repeat(70_000) });
    const oversized = await wrap(padded);

    const inbox = await fold([oversized], [oversized]);

    expect(inbox.invites).toEqual([]);
    expect(inbox.all).toEqual([]);
  });

  it("hides an invite dismissed by wrap id or invite id, but keeps it in all", async () => {
    const byWrap = await wrap(await inviteContent(await bundle()), { created_at: 2 });
    const byInvite = await wrap(await inviteContent(await bundle()), { created_at: 1 });
    const pendingWrap = await wrap(await inviteContent(await bundle()));
    const first = await fold([byInvite], [byInvite]);
    const inviteId = first.all[0].id;

    const inbox = await fold(
      [byWrap, byInvite, pendingWrap],
      [byWrap, byInvite],
      new Set([byWrap.id, inviteId, pendingWrap.id]),
    );

    expect(inbox.invites).toEqual([]);
    expect(inbox.pending).toEqual([]);
    expect(inbox.all).toHaveLength(2);
  });

  it("lists an invite delivered in two wraps once", async () => {
    // The inviter seals one signed-off rumor twice, as a resend or a second relay delivery would.
    const inviter = new PrivateKeySigner(generateSecretKey());
    const draft = { ...blankEventTemplate(3313), created_at: 1, content: await inviteContent(await bundle()) };
    const rumor = await GiftWrap.toRumor(inviter)(draft);
    const wrapSeal = async (created_at: number) => {
      const seal = await GiftWrap.sealRumor(recipientPub, inviter)(rumor);
      const ephemeral = generateSecretKey();
      return finalizeEvent({
        kind: 1059,
        created_at,
        tags: [["p", recipientPub], ["k", "3313"]],
        content: nip44.encrypt(JSON.stringify(seal), nip44.getConversationKey(ephemeral, recipientPub)),
      }, ephemeral);
    };
    const first = await wrapSeal(1);
    const second = await wrapSeal(2);

    const inbox = await fold([first, second], [first, second]);

    expect(inbox.all.map((invite) => invite.id)).toEqual([rumor.id]);
  });

  it("keeps an expired invite out of invites but in all", async () => {
    const expired = await wrap(await inviteContent(await bundle(1)));

    const inbox = await fold([expired], [expired]);

    expect(inbox.invites).toEqual([]);
    expect(inbox.all).toHaveLength(1);
  });

  it("ignores wraps addressed to someone else", async () => {
    const theirs = finalizeEvent({
      kind: 1059,
      created_at: 1,
      tags: [["p", "ab".repeat(32)], ["k", "3313"]],
      content: "x",
    }, generateSecretKey());

    const inbox = await fold([theirs]);

    expect(inbox.pending).toEqual([]);
  });
});
