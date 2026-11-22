// Epoch-atomic sync for ONE private channel (a sub-community, CORD-06).
//
// A private channel is keyed independently of the community_root at its own
// epoch, so its message-plane address is stable across community Refoundings and
// it rotates on its own schedule. Its history lives at the message-plane
// addresses for the current + every held channel epoch (all known up front from
// the ChannelKey); new rotations are discovered FORWARD by reading the
// channel-rekey address at `epoch + 1`. This mirrors the community walk's atomic
// barrier (`syncAuthors` awaits full decrypt) but the "chain" grows forward via
// rekeys rather than from a pre-known held list.

import { hexToBytes } from "@noble/hashes/utils.js";
import type { PlaneInfo } from "../../helpers/keys.ts";
import { deriveChannelKeys, readChannelRekey } from "../../helpers/keys.ts";
import { decodeReceivedWrap } from "./receive.ts";
import { shouldAdoptRotation } from "../administration/rotation.ts";
import type { ChannelKey, DecodedEvent, JoinMaterial } from "../../types.ts";
import type { SyncAuthHandler } from "applesauce-loaders/loaders";
import type { EpochWalkInputs, SyncCancellation } from "./context.ts";
import { openSyncContext, syncAuthors } from "./sync.ts";
import { syncAuthorBatch } from "./sync-batch.ts";
import {
  streamAuthorBatch,
  type StreamBatch,
  type StreamSyncContext,
  SyncIngressOverflow,
  SyncStreamError,
} from "./sync-stream.ts";

/**
 * Incremental, bounded reconciliation with recoverable overflow. Each failed run
 * has drained before retrying; canonical local wraps are replayed on every retry.
 */
async function streamChannelAuthors(
  ctx: ChannelSyncRead,
  authors: string[],
  planes: ReadonlyMap<string, PlaneInfo>,
): Promise<StreamBatch> {
  let previousRetained = -1;
  for (;;) {
    try {
      return await streamAuthorBatch(ctx, authors, planes);
    } catch (error) {
      if (
        !(error instanceof SyncStreamError) || error.batch.persistenceFailed ||
        !error.errors.every((cause) => cause instanceof SyncIngressOverflow)
      ) throw error;
      if (ctx.signal.aborted) return { ...error.batch, cancelled: true };
      // Cached replay also counts as retention. Require actual progress across
      // retries so an oversized wrap after cached successes cannot spin forever.
      if (!error.batch.retained || error.batch.retained <= previousRetained) throw error;
      previousRetained = error.batch.retained;
    }
  }
}

/** Reconcile only this accepted channel capability, without reading older keys or rekeys. */
export async function syncChannelMessages(
  ctx: ChannelSyncRead,
  channel: ChannelKey,
  retiredAt?: number,
): Promise<StreamBatch> {
  const keys = deriveChannelKeys(ctx.material, channel);
  if (retiredAt !== undefined) {
    const current = keys.planes.get(keys.current.pk)!;
    keys.planes.set(keys.current.pk, { ...current, retiredAt });
  }
  ctx.signers.register([keys.current]);
  return await streamChannelAuthors(ctx, [keys.current.pk], keys.planes);
}

/** Reconcile forward evidence only; the owning rotation coordinator decides and commits it. */
export async function syncChannelRekeys(ctx: ChannelSyncRead, channel: ChannelKey): Promise<StreamBatch> {
  const keys = deriveChannelKeys(ctx.material, channel);
  ctx.signers.register(keys.nextRekey.map((entry) => entry.key));
  return await streamChannelAuthors(ctx, keys.nextRekey.map((entry) => entry.key.pk), keys.planes);
}

/**
 * Read held message capabilities newest-first, including sparse histories.
 * No historical removal or old key is installed as the accepted current key.
 */
export async function syncChannelHistory(ctx: ChannelSyncRead, channel: ChannelKey): Promise<void> {
  let failure: unknown;
  for (const held of [...(channel.held ?? [])].sort((a, b) => b.epoch - a.epoch)) {
    if (ctx.signal.aborted) return;
    try {
      await syncChannelMessages(ctx, { id: channel.id, name: channel.name, ...held }, held.retired_at);
    } catch (error) {
      failure ??= error;
    }
  }
  if (failure) throw failure;
}

/** The sync context for a private channel: an incremental read plus the walk inputs, the
 *  community `material` (the root(s) the channel-rekey address keys on) and the
 *  channel-rekey authority predicate (`MANAGE_CHANNELS` + outranks the target). */
export interface ChannelSyncContext extends Omit<StreamSyncContext, "signal">, SyncCancellation, EpochWalkInputs {
  /** @deprecated Relay AUTH is answered by `signers.onAuthRequired`. When set, it still
   *  overrides that handler for {@link syncChannelEpochs}. */
  onAuthRequired?: SyncAuthHandler;
  /** The community material this walk derives channel-rekey addresses from. A snapshot
   *  taken when the context is built, so a Refounding mid-walk cannot retarget it
   *  underneath the walk. */
  material: JoinMaterial;
  /** May `rotator` rotate this channel at all — holds `MANAGE_CHANNELS` (CORD-04).
   *  Gates candidacy, so an unauthorized rekey is never even considered. */
  isAuthorized: (rotator: string) => boolean;
  /** May `rotator` remove US from the channel — `MANAGE_CHANNELS` AND strictly
   *  outranks us (CORD-04/CORD-06 §3 "in both"). Fail-closed when absent —
   *  mirrors {@link ConcordPrivateChannelOptions.canRemoveSelf}'s live-check use. */
  canRemoveSelf?: (rotator: string) => boolean;
  /** vac verification against the folded Roster (CORD-04 D-08/D-12) — mirrors
   *  {@link ConcordPrivateChannelOptions.verifyVac}'s live-check use. */
  verifyVac?: (rotator: string, vac: [string, string, string] | undefined) => boolean;
}

/** A channel sync context adapted to one cancellation `signal`, as the internal channel reads take it. */
export type ChannelSyncRead = Omit<ChannelSyncContext, "alive" | "onCancel" | "signal"> & StreamSyncContext;

/** The outcome of walking a private channel to its tip. */
export interface ChannelWalkResult {
  /** The latest channel key we still hold — open live here. Undefined if removed. */
  tipKey?: ChannelKey;
  /** True when a channel Rekey excluded us from the channel (CORD-06). */
  removed: boolean;
}

/** Full-sync the message planes for the given channel stream keys (current + held),
 *  routing every decoded rumor. Atomic (awaits `syncAuthors`). */
async function syncMessagePlanes(ctx: ChannelSyncRead, channel: ChannelKey): Promise<void> {
  const keys = deriveChannelKeys(ctx.material, channel);
  const streamKeys = [keys.current, ...keys.held.map((h) => h.key)];
  ctx.signers.register(streamKeys);
  const fetched = await syncAuthors(
    ctx,
    streamKeys.map((k) => k.pk),
    keys.planes,
  );
  let decodedCount = 0;
  let dropped = 0;
  // Wraps that never reached the decode boundary (no matching plane). Counted so
  // the aggregate always sums: fetched = decoded + dropped + skipped.
  let skipped = 0;
  for (const ev of fetched) {
    const info = keys.planes.get(ev.pubkey);
    if (!info || info.type !== "channel") {
      skipped++;
      continue;
    }
    const decoded = decodeReceivedWrap(ev, info);
    if (decoded) {
      decodedCount++;
      await ctx.route(info, decoded, undefined, ev);
    } else {
      dropped++;
      ctx.decodeLogger("dropped wrap=%s plane=%s epoch=%d", ev.id.slice(0, 8), info.type, channel.epoch);
    }
  }
  // D-05 litmus: always-on, even when fetched.length === 0.
  ctx.logger(
    "message planes epoch=%d fetched=%d decoded=%d dropped=%d skipped=%d",
    channel.epoch,
    fetched.length,
    decodedCount,
    dropped,
    skipped,
  );
}

/**
 * Full-sync the channel-rekey address(es) for `channel`'s next epoch and decide
 * whether to advance. Reads the rekey blobs sealed under the current root and
 * each held root (CORD-06 §3), then folds them with {@link readChannelRekey}.
 */
async function syncRekeyAndAdvance(
  ctx: ChannelSyncRead,
  channel: ChannelKey,
): Promise<{ next?: ChannelKey; removed: boolean; done: boolean }> {
  const keys = deriveChannelKeys(ctx.material, channel);
  ctx.signers.register(keys.nextRekey.map((r) => r.key));
  const rekeyEvents: DecodedEvent[] = [];
  // The plane map marks these addresses as rekeys, so a wrap refused for its outer tag stays refused (D-22). The batch
  // decodes every arrival at the loader boundary, so it alone counts and logs the wraps no rekey plane opens.
  const batch = await syncAuthorBatch(ctx, keys.nextRekey.map((r) => r.key.pk), keys.planes, channel.epoch);
  let decodedCount = 0;
  for (const ev of batch.events) {
    const info = keys.planes.get(ev.pubkey);
    const decoded = info?.type === "rekey" ? batch.decode(ev, info) : null;
    if (!info || !decoded) continue; // Unreachable: the batch returned only wraps a rekey plane opens.
    decodedCount++;
    rekeyEvents.push(decoded);
    await ctx.route(info, decoded); // let the sub-engine retain it for the live check too
  }
  // D-05 litmus: always-on, even when nothing arrived. As on the core line, fetched = decoded + dropped + skipped.
  ctx.logger(
    // The addresses just synced are `keys.nextRekey` — the rekey plane that
    // ADVANCES channel.epoch → channel.epoch + 1. Name both epochs so a reader
    // tracing `reReadHeldChannelEpochs`'s backward pass can tell which rotation
    // step each line belongs to.
    "rekey plane from_epoch=%d to_epoch=%d fetched=%d decoded=%d dropped=%d skipped=%d",
    channel.epoch,
    channel.epoch + 1,
    batch.events.length + batch.dropped + batch.skipped,
    decodedCount,
    batch.dropped,
    batch.skipped,
  );
  const outcome = await readChannelRekey(
    channel,
    rekeyEvents,
    ctx.isAuthorized,
    ctx.self,
    ctx.signer,
    ctx.canRemoveSelf,
    ctx.verifyVac,
  );
  if (outcome.kind === "adopt") return { next: outcome.next, removed: false, done: false };
  if (outcome.kind === "removed") return { removed: true, done: true };
  return { removed: false, done: true }; // "none" → this is the tip
}

/**
 * Re-read held epochs oldest-first for late, strictly-lower rotation winners.
 * Rebuild the forward continuation from a corrected key; ignore equal or
 * higher candidates so settled epochs never re-fork.
 */
async function reReadHeldChannelEpochs(
  ctx: ChannelSyncRead,
  channel: ChannelKey,
  poll: () => boolean,
): Promise<{ channel: ChannelKey; removed: boolean }> {
  const held = [...(channel.held ?? [])].sort((a, b) => a.epoch - b.epoch); // oldest-first
  for (let i = 0; i < held.length; i++) {
    if (poll()) return { channel, removed: false };
    const h = held[i];
    // Re-derive this held epoch as a standalone ChannelKey, carrying forward
    // its OWN older held history (untouched, since only h.epoch+1-and-later is
    // ever in question here) so a later correction doesn't lose it.
    const olderHeld = held
      .filter((x) => x.epoch < h.epoch)
      .slice()
      .reverse(); // newest-first, mirrors rollForwardChannel's convention
    const heldKey: ChannelKey = { id: channel.id, key: h.key, epoch: h.epoch, name: channel.name, held: olderHeld };
    const step = await syncRekeyAndAdvance(ctx, heldKey);
    if (!step.next) continue; // "none"/"removed" for a past epoch: nothing to re-adopt here

    const nextEpoch = h.epoch + 1;
    const recordedKey = nextEpoch === channel.epoch ? channel.key : held.find((x) => x.epoch === nextEpoch)?.key;
    if (recordedKey === undefined || !shouldAdoptRotation(hexToBytes(recordedKey), hexToBytes(step.next.key))) continue;

    // Strictly lower: chain[h.epoch+1..] was built on the abandoned branch —
    // discard it and re-walk forward from the corrected key exactly like the
    // normal forward loop below, until the (possibly new) tip or a removal.
    let current = step.next;
    for (;;) {
      if (poll()) return { channel: current, removed: false };
      const next = await syncRekeyAndAdvance(ctx, current);
      if (next.removed) return { channel: current, removed: true };
      if (next.done) return { channel: current, removed: false };
      if (next.next) current = next.next;
    }
  }
  return { channel, removed: false };
}

/**
 * Walk a private channel to its tip: re-read every held epoch's rekey plane
 * backward for a down-only correction (D-04), sync every known message plane
 * (current + held) once, then follow forward channel Rekeys — full-syncing each
 * new epoch's message plane before reading the next rekey — until the tip or a
 * removal.
 */
export async function syncChannelEpochs(
  context: ChannelSyncContext,
  channelKey: ChannelKey,
): Promise<ChannelWalkResult> {
  const opened = openSyncContext(context);
  try {
    return await walkChannelEpochs(opened.ctx, channelKey, opened.poll);
  } finally {
    opened.dispose();
  }
}

async function walkChannelEpochs(
  ctx: ChannelSyncRead,
  channelKey: ChannelKey,
  poll: () => boolean,
): Promise<ChannelWalkResult> {
  const reRead = await reReadHeldChannelEpochs(ctx, channelKey, poll);
  if (reRead.removed) return { removed: true };

  let current = reRead.channel;
  await syncMessagePlanes(ctx, current);
  for (;;) {
    if (poll()) return { tipKey: current, removed: false };
    const step = await syncRekeyAndAdvance(ctx, current);
    if (step.removed) return { removed: true };
    if (step.done) return { tipKey: current, removed: false };
    if (step.next) {
      current = step.next;
      await syncMessagePlanes(ctx, current); // the newly-adopted epoch's plane
    }
  }
}

/** The stream pubkeys a channel holder subscribes live: the current message plane
 *  plus the next-epoch rekey address(es). Held planes are past (no new messages). */
export function channelLiveAuthors(
  material: JoinMaterial,
  channel: ChannelKey,
): { authors: string[]; planes: Map<string, PlaneInfo> } {
  const keys = deriveChannelKeys(material, channel);
  const authors = [keys.current.pk, ...keys.nextRekey.map((r) => r.key.pk)];
  return { authors, planes: keys.planes };
}
