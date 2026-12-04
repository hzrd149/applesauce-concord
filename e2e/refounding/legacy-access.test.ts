import { expect } from "@std/expect";
import { it } from "@std/testing/bdd";
import { hexToBytes } from "@noble/hashes/utils.js";
import { generateSecretKey } from "applesauce-core/helpers/keys";
import { PrivateKeySigner } from "applesauce-signers";
import { channelRekeyGroupKey } from "@/helpers/crypto.ts";
import { deriveConcordKeys, readChannelRekey } from "@/helpers/keys.ts";
import { decodeReceivedWrap } from "@/client/sync/receive.ts";
import { memoryStorage } from "@/client/storage/key-value/memory.ts";
import {
  disposeAll,
  joinedHistory,
  memberEngine,
  ownerEngine,
  settle,
} from "@/client/administration/__tests__/banlist-fixtures.ts";

it("legacy severing keeps evidenced holders, excludes banned holders, and reports unknown readers across restart", async () => {
  const readers = Array.from({ length: 4 }, () => new PrivateKeySigner(generateSecretKey()));
  const [roleMember, delivered, unknown, banned] = await Promise.all(readers.map((signer) => signer.getPublicKey()));
  const storage = memoryStorage();
  const owner = await ownerEngine({ storage }, undefined, (material) => joinedHistory(material, readers));
  let cold: Awaited<ReturnType<typeof memberEngine>> | undefined;
  try {
    const id = await owner.community.admin.createChannel("Legacy", { private: true });
    const role = await owner.community.admin.createRole("Channel readers", 5, 0n, { kind: "channel", channel_id: id });
    await owner.community.admin.grantRoles(roleMember, [role]);
    await owner.community.admin.grantChannelAccess(id, delivered);
    await owner.community.admin.grantChannelAccess(id, banned);
    await settle();
    const before = owner.community.material;
    const channel = before.channels.find((channel) => channel.id === id)!;
    const base = deriveConcordKeys(before, owner.community.state$.value.channels).nextBaseRekey.key.pk;
    owner.net.setPublishOutcome((event) => event.pubkey === base ? [] : undefined);
    await expect(owner.community.admin.banMembers([banned], { refound: true })).rejects.toThrow(/majority/);
    const pending = (await owner.pending.load())!;
    owner.net.setPublishOutcome(() => undefined);
    const result = await owner.community.admin.banMembers([banned], { refound: true });
    expect(result.refounding?.rotationId).toBe(pending.rotationId);
    expect(result.refounding?.unrekeyedMembers).toEqual([{ channelId: id, members: [unknown] }]);
    const address = channelRekeyGroupKey(hexToBytes(before.community_root), hexToBytes(id), channel.epoch + 1);
    const events = owner.net.published.filter((wrap) => wrap.pubkey === address.pk).map((wrap) =>
      decodeReceivedWrap(wrap, { type: "rekey", convKey: address.convKey })!
    );
    for (const [index, member] of [roleMember, delivered, unknown, banned].entries()) {
      const outcome = await readChannelRekey(channel, events, () => true, member, readers[index], () => true);
      expect(outcome.kind).toBe(index < 2 ? "adopt" : "removed");
    }
    cold = await memberEngine(owner, { signer: owner.signer, pubkey: owner.pubkey }, { storage });
    const next = await cold.community.admin.refound({ keep: [owner.pubkey, roleMember, delivered, unknown] });
    expect(next.unrekeyedMembers).toEqual([{ channelId: id, members: [unknown] }]);
  } finally {
    await disposeAll(owner, ...cold ? [cold] : []);
  }
});
