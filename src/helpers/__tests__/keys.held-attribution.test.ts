import { describe, it } from "@std/testing/bdd";
import { expect } from "@std/expect";
import { bytesToHex, hexToBytes } from "@noble/hashes/utils.js";
import { generateSecretKey } from "applesauce-core/helpers/keys";
import { PrivateKeySigner } from "applesauce-signers";
import { channelGroupKey, controlSignerGroupKey } from "@/helpers/crypto.ts";
import { deriveConcordKeys, readRekey, rollForward } from "@/helpers/keys.ts";
import type { ChannelMetadata } from "@/types.ts";
import { createLegacyCommunity } from "./test-utils.ts";

describe("held next-epoch attribution", () => {
  for (const capability of ["legacy", "read-only", "staff"] as const) {
    for (const attributed of [false, true]) {
      it(`preserves ${attributed ? "explicit" : "absent"} attribution and ${capability} capabilities`, async () => {
        const signer = new PrivateKeySigner(generateSecretKey());
        const self = await signer.getPublicKey();
        const { material } = await createLegacyCommunity({ ownerPubkey: self, name: "Test", relays: ["wss://x"] });
        const publicId = "22".repeat(32);
        const privateId = "33".repeat(32);
        const privateRoot = generateSecretKey();
        material.channels.push({
          id: privateId,
          key: bytesToHex(privateRoot),
          epoch: 3,
          name: "private",
        });
        const channels: ChannelMetadata[] = [
          { channel_id: publicId, name: "public", private: false },
          { channel_id: privateId, name: "private", private: true },
        ];
        const keys = deriveConcordKeys(material, channels);
        const root = generateSecretKey();
        const controlRoot = generateSecretKey();
        const control = capability === "legacy" ? undefined : {
          control_pk: controlSignerGroupKey(controlRoot, hexToBytes(material.community_id), 1).pk,
          ...(capability === "staff" ? { control_root: bytesToHex(controlRoot) } : {}),
        };
        const rolled = rollForward(keys, root, 1, self, channels, control);
        const { refounder: _actor, ...unattributed } = rolled.material;
        const held = attributed ? { ...unattributed, refounder: "ab".repeat(32) } : unattributed;
        const outcome = await readRekey(keys, [], () => true, self, signer, channels, undefined, undefined, held);
        expect(outcome.kind).toBe("adopt");
        if (outcome.kind !== "adopt") throw new Error("expected adoption");
        expect(outcome.next.material).toEqual(held);
        expect(Object.hasOwn(outcome.next.material, "refounder")).toBe(attributed);
        expect(outcome.next.control).toEqual(rolled.control);
        expect(outcome.next.guestbook).toEqual(rolled.guestbook);
        expect(outcome.next.planes).toEqual(rolled.planes);
        expect(outcome.next.channels).toEqual(rolled.channels);
        const publicKey = channelGroupKey(root, hexToBytes(publicId), 1);
        const oldPublicKey = channelGroupKey(hexToBytes(material.community_root), hexToBytes(publicId), 0);
        const privateKey = channelGroupKey(privateRoot, hexToBytes(privateId), 3);
        expect(outcome.next.channels.size).toBe(2);
        expect(outcome.next.channels.get(publicId)).toEqual(publicKey);
        expect(outcome.next.channels.get(privateId)).toEqual(privateKey);
        expect(outcome.next.channelEpochs.get(publicId)).toBe(1);
        expect(outcome.next.channelEpochs.get(privateId)).toBe(3);
        for (
          const [key, channelId, epoch] of [
            [publicKey, publicId, 1],
            [oldPublicKey, publicId, 0],
            [privateKey, privateId, 3],
          ] as const
        ) {
          expect(outcome.next.planes.get(key.pk)).toMatchObject({
            type: "channel",
            channelId,
            epoch,
            convKey: key.convKey,
          });
        }
        expect(outcome.next.planes.get(keys.control.pk)).toEqual(keys.planes.get(keys.control.pk));
        expect(keys.material).toBe(material);
        expect(keys.material.root_epoch).toBe(0);
      });
    }
  }
});
