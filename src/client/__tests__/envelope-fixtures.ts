import type { EventTemplate } from "applesauce-core/helpers/event";
import type { ISigner } from "applesauce-signers";
import { hexToBytes } from "@noble/hashes/utils.js";
import { channelGroupKey, controlKeyFor } from "../../helpers/crypto.ts";
import { decodeWrap } from "../../helpers/gift-wrap.ts";
import { deriveChannelKeys } from "../../helpers/keys.ts";
import { sealRumor, toRumor, wrapSeal } from "../../operations/gift-wrap.ts";
import type { JoinMaterial } from "../../types.ts";
import { projectSources } from "../channels/channel-visibility.ts";
import type { ConcordEnvelopeDatabase, Envelope, EnvelopeSource } from "../storage/envelopes/database.ts";
import { envelopeFromDecoded, sourceKey } from "../storage/envelopes/evidence.ts";
import { readEnvelopeSource } from "../sync/history-evidence.ts";
import { controlPairScope } from "../sync/historical.ts";

/** Build genuine signed Chat evidence for a storage-boundary fixture. */
export async function signedChatEnvelope(
  material: JoinMaterial,
  channelId: string,
  signer: ISigner,
  draft: EventTemplate,
  visibility: "public" | "private" = "public",
): Promise<Envelope> {
  const privateKey = visibility === "private" ? material.channels.find(({ id }) => id === channelId) : undefined;
  if (visibility === "private" && !privateKey) throw new Error("Missing private fixture key");
  const epoch = privateKey?.epoch ?? material.root_epoch;
  const key = privateKey
    ? deriveChannelKeys(material, privateKey).current
    : channelGroupKey(hexToBytes(material.community_root), hexToBytes(channelId), epoch);
  const partition = privateKey ? `channel:${channelId}` : "channels";
  const template = {
    kind: draft.kind,
    content: draft.content,
    created_at: draft.created_at,
    tags: [["channel", channelId], ["epoch", String(epoch)], ...draft.tags],
  };
  const expiration = template.tags.find(([name]) => name === "expiration")?.[1];
  const rumor = await toRumor(signer)(template);
  const seal = await sealRumor(key.convKey, signer)(rumor);
  const wrap = await wrapSeal(key.sk, key.convKey, {
    expiration: expiration === undefined ? undefined : Number(expiration),
  })(seal);
  const decoded = decodeWrap(wrap, key.convKey);
  if (!decoded) throw new Error("Signed fixture Chat could not be decoded");
  const rootId = controlPairScope(material);
  const source: EnvelopeSource = privateKey
    ? {
      branch: rootId,
      rootId,
      rootEpoch: material.root_epoch,
      controlAddress: controlKeyFor(material).pk,
      readAddress: key.pk,
      readEpoch: epoch,
    }
    : readEnvelopeSource("channel", material.root_epoch, key.pk, epoch);
  return envelopeFromDecoded(
    partition,
    wrap,
    decoded,
    { type: "channel", channelId, epoch, readAddress: key.pk },
    [
      source,
    ],
    [],
    { expiresAt: expiration === undefined ? undefined : Number(expiration) },
  );
}

/** Seed an already-admitted history row without bypassing generation checks or notification. */
export async function seedChatHistory(db: ConcordEnvelopeDatabase, row: Envelope): Promise<void> {
  const lease = await db.openPartition(row.partition);
  await db.transition({
    put: [row],
    mark: [{
      wrapId: row.wrapId,
      projection: projectSources(
        undefined,
        row.sources.map((source) => ({
          sourceKey: sourceKey(source),
          disposition: "history",
          admittedHistory: true,
        })),
      ),
      expectedRevision: 0,
      expectedSourceRevision: 0,
    }],
  }, lease);
}
