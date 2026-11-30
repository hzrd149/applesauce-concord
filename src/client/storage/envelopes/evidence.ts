import type { NostrEvent } from "applesauce-core/helpers/event";
import type { DecodedEvent } from "../../../types.ts";
import type { Envelope, EnvelopePlane, EnvelopeRelay, EnvelopeSource } from "./database.ts";

/** Return only signed event wire fields; library caches and runtime metadata are not evidence. */
export function wireEvent(event: NostrEvent): NostrEvent {
  return {
    id: event.id,
    pubkey: event.pubkey,
    created_at: event.created_at,
    kind: event.kind,
    tags: event.tags.map((tag) => [...tag]),
    content: event.content,
    sig: event.sig,
  };
}

/** Capture verified ingress without retaining secret plane material. Ephemeral wraps stay outside storage. */
export function envelopeFromDecoded(
  partition: string,
  wrap: NostrEvent,
  decoded: DecodedEvent,
  plane: EnvelopePlane,
  sources: readonly EnvelopeSource[],
  relays: readonly EnvelopeRelay[] = [],
  options: { receivedAt?: number; expiresAt?: number } = {},
): Envelope {
  if (wrap.kind !== 1059 || wrap.id !== decoded.wrapId || !decoded.seal) {
    throw new TypeError("Durable envelope requires its verified wrap and seal");
  }
  const { id, pubkey, created_at, kind, tags, content } = decoded.rumor;
  return {
    partition,
    wrapId: wrap.id,
    wrapKind: 1059,
    wrapAddress: wrap.pubkey,
    wrapCreatedAt: wrap.created_at,
    wrap: wireEvent(wrap),
    seal: wireEvent(decoded.seal),
    sealKind: decoded.sealKind,
    rumor: { id, pubkey, created_at, kind, content, tags: tags.map((tag) => [...tag]) },
    rumorId: id,
    author: decoded.author,
    ms: decoded.ms,
    receivedAt: options.receivedAt ?? Date.now(),
    expiresAt: options.expiresAt,
    size: new TextEncoder().encode(JSON.stringify(wireEvent(wrap))).byteLength,
    plane: {
      type: plane.type,
      channelId: plane.channelId,
      epoch: plane.epoch,
      writerEpoch: plane.writerEpoch,
      readAddress: plane.readAddress,
    },
    readSource: decoded.readSource && { ...decoded.readSource },
    sources: sources.map(publicSource),
    relays: relays.map(({ url, type }) => ({ url, type })),
  };
}

/** Whitelist persisted source fields even when runtime inputs carry additional properties. */
export function publicSource(source: EnvelopeSource): EnvelopeSource {
  const { rootId, rootEpoch, controlAddress, branch, readAddress, readEpoch, beforeMs } = source;
  return { rootId, rootEpoch, controlAddress, branch, readAddress, readEpoch, beforeMs };
}

/** Identity includes the root, Control association, branch and opening read coordinate. */
export function sourceKey(source: EnvelopeSource): string {
  return JSON.stringify([
    source.rootId,
    source.rootEpoch,
    source.controlAddress,
    source.branch,
    source.readAddress,
    source.readEpoch,
  ]);
}

/** Restore a decoded event with the original seal and exact opening source when specified. */
export function decodedFromEnvelope(envelope: Envelope, source?: EnvelopeSource): DecodedEvent {
  const matched = source && envelope.sources.find((candidate) => sourceKey(candidate) === sourceKey(source));
  if (source && !matched) {
    throw new TypeError("The envelope was not verified at the requested source");
  }
  const original = envelope.readSource;
  let defaultRead = original;
  if (original && !matched) {
    for (const candidate of envelope.sources) {
      if (
        candidate.readAddress === original.address && candidate.readEpoch === original.epoch &&
        candidate.beforeMs !== undefined && candidate.beforeMs < (defaultRead?.beforeMs ?? Infinity)
      ) defaultRead = { ...original, beforeMs: candidate.beforeMs };
    }
  }
  return {
    rumor: envelope.rumor,
    author: envelope.author,
    wrapId: envelope.wrapId,
    wrapAuthor: envelope.wrapAddress,
    sealKind: envelope.sealKind,
    ms: envelope.ms,
    seal: envelope.seal,
    readSource: matched
      ? matched.readAddress !== undefined && matched.readEpoch !== undefined
        ? { address: matched.readAddress, epoch: matched.readEpoch, beforeMs: matched.beforeMs }
        : undefined
      : defaultRead,
  };
}

/** Choose one representation for display; callers keep the other envelopes for proof and retention. */
export function preferredEnvelope<T extends Envelope>(
  envelopes: Iterable<T>,
  current?: EnvelopeSource | ((source: EnvelopeSource) => boolean),
): T | undefined {
  let best: T | undefined;
  let bestCurrent = false;
  const matches = typeof current === "function"
    ? current
    : current
    ? (source: EnvelopeSource): boolean => sourceKey(source) === sourceKey(current)
    : (): boolean => false;
  for (const envelope of envelopes) {
    const isCurrent = envelope.sources.some(matches);
    if (
      !best || (isCurrent && !bestCurrent) ||
      (isCurrent === bestCurrent &&
        (envelope.wrapCreatedAt > best.wrapCreatedAt ||
          (envelope.wrapCreatedAt === best.wrapCreatedAt && envelope.wrapId < best.wrapId)))
    ) {
      best = envelope;
      bestCurrent = isCurrent;
    }
  }
  return best;
}
