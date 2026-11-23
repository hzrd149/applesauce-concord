import { hexToBytes } from "@noble/hashes/utils.js";
import type { NostrEvent } from "applesauce-core/helpers/event";
import { channelRekeyGroupKey, controlKeyFor } from "../../../helpers/crypto.ts";
import { controlPairScope, deriveChannelKeys, type PlaneInfo } from "../../../helpers/keys.ts";
import type { ChannelKey, JoinMaterial } from "../../../types.ts";
import type { EnvelopeSource } from "../../storage/envelopes/database.ts";
import { archiveMaterial } from "../../sync/historical.ts";
import type { PrivateChannelAuthority } from "../private-channel.ts";

/** The accepted root and proven ancestors private Rekey authority keys on (CORD-04). */
export function rekeyMaterial(authority: PrivateChannelAuthority): JoinMaterial {
  return authority.authorityMaterial ?? authority.material;
}

/** The exact accepted authority roots, as one comparable coordinate. */
export function rekeyAuthorityCoordinate(material: JoinMaterial): string {
  const ancestors = (material.held_roots ?? []).flatMap((held) => {
    try {
      return [controlPairScope(archiveMaterial(material, held))];
    } catch {
      return [];
    }
  });
  return JSON.stringify([controlPairScope(material), ...new Set(ancestors.sort())]);
}

/** The forward Rekey addresses of `key` under `material`. */
export function rekeySources(key: ChannelKey, material: JoinMaterial): Set<string> {
  return new Set(deriveChannelKeys(material, key).nextRekey.map(({ key }) => key.pk));
}

/** Whether two Rekey address sets are equal. */
export function sameRekeySources(a: ReadonlySet<string>, b: ReadonlySet<string>): boolean {
  return a.size === b.size && [...a].every((source) => b.has(source));
}

/** Read capability and authority are deliberately separate for an archived root. */
export function channelPlane(
  authority: PrivateChannelAuthority,
  key: ChannelKey,
  author: string,
): PlaneInfo | undefined {
  const readable = deriveChannelKeys(authority.material, key).planes.get(author);
  if (readable?.type === "channel") return readable;
  const rekey = deriveChannelKeys(rekeyMaterial(authority), key).planes.get(author);
  return rekey?.type === "rekey" ? rekey : undefined;
}

/** The accepted roots a wrap on `info` is evidence under; a Rekey binds only the roots whose address it was sent to. */
export function envelopeSources(
  channelId: string,
  authority: PrivateChannelAuthority,
  info: PlaneInfo,
  wrap: NostrEvent,
): EnvelopeSource[] {
  const base = info.type === "rekey" ? rekeyMaterial(authority) : authority.material;
  const roots = info.type === "rekey"
    ? [base, ...(base.held_roots ?? []).map((root) => archiveMaterial(base, root))]
      .filter((root) =>
        channelRekeyGroupKey(hexToBytes(root.community_root), hexToBytes(channelId), info.epoch!).pk ===
          wrap.pubkey
      )
    : [base];
  return roots.map((root): EnvelopeSource => ({
    rootId: controlPairScope(root),
    rootEpoch: root.root_epoch,
    controlAddress: controlKeyFor(root).pk,
    ...(info.type === "channel"
      ? {
        readAddress: info.readAddress ?? wrap.pubkey,
        readEpoch: info.epoch,
        beforeMs: Math.min(
          info.beforeMs ?? Infinity,
          info.retiredAt === undefined ? Infinity : (info.retiredAt + 1) * 1000,
        ),
      }
      : {}),
  })).map((source) => source.beforeMs === Infinity ? { ...source, beforeMs: undefined } : source);
}
