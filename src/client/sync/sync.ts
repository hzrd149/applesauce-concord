// Sync contexts and author batches (CORD-06). The compatibility epoch walk lives in `epoch-walk.ts`, the
// accepted-current authority read in `current-authority-read.ts`, and their shared selection in `epoch-selection.ts`.

import type { SyncAuthHandler } from "applesauce-loaders/loaders";
import type { NostrEvent } from "applesauce-core/helpers/event";

import {
  adaptSyncCancellation,
  type EpochWalkInputs,
  type PlaneIngress,
  type SyncCancellation,
  type SyncRead,
  type SyncSigners,
  type SyncTransport,
} from "./context.ts";
import type { PlaneInfo } from "../../helpers/keys.ts";
import { syncAuthorBatch } from "./sync-batch.ts";
import type { SyncScheduler } from "./scheduler.ts";
import { channelPartition, guestbookPartition } from "../storage/envelopes/partitions.ts";

/**
 * Everything a standalone epoch walk needs: a {@link SyncTransport}, cancellation, the
 * {@link PlaneIngress} route and the walk's {@link EpochWalkInputs}.
 */
export interface SyncContext extends SyncTransport, SyncCancellation, PlaneIngress, EpochWalkInputs {
  /** @deprecated Relay AUTH is answered by `signers.onAuthRequired`. When set, it still
   *  overrides that handler for the public sync functions. Typed `SyncAuthHandler`: the
   *  loader's auth context carries no `request`, so a handler here must not read one. */
  onAuthRequired?: SyncAuthHandler;
}
/** A public context adapted for the internal walk: one `signal`, and a poll for the deprecated `alive`. */
export interface OpenedSyncContext<T> {
  /** The context the internal walk reads; its `signal` carries every cancellation input. */
  ctx: Omit<T, "alive" | "onCancel" | "signal"> & { signal: AbortSignal };
  /** Consult the deprecated `alive()` poll. @returns Whether the job is cancelled. */
  poll(): boolean;
  /** Release the deprecated `onCancel` registration. */
  dispose(): void;
}

/**
 * Adapt a public sync context at the API boundary: apply its deprecated `onAuthRequired`, fold `signal`, `alive`
 * and `onCancel` into one signal, and check a deprecated `alive()` before each routed event.
 * @param input A public sync context.
 * @returns The internal context, the `alive` poll, and the registration release.
 */
export function openSyncContext<
  T extends SyncCancellation & { signers: SyncSigners; onAuthRequired?: SyncAuthHandler },
>(input: T): OpenedSyncContext<T> {
  const cancellation = adaptSyncCancellation(input);
  const { alive, onCancel: _onCancel, signal: _signal, ...rest } = syncContextAuth(input);
  const route = (rest as Partial<PlaneIngress>).route;
  const ctx = {
    ...rest,
    signal: cancellation.signal,
    ...(alive && route
      ? {
        route: ((...args: Parameters<PlaneIngress["route"]>) =>
          cancellation.poll() ? undefined : route(...args)) as PlaneIngress["route"],
      }
      : {}),
  };
  return { ctx, poll: cancellation.poll, dispose: cancellation.dispose };
}

/**
 * Apply a public context's deprecated `onAuthRequired` override to its signers; internal
 * sync code answers AUTH only through `signers.onAuthRequired`.
 * @param ctx A public sync context.
 * @returns The same context, or a copy whose signers answer AUTH with the override.
 */
export function syncContextAuth<T extends { signers: SyncSigners; onAuthRequired?: SyncAuthHandler }>(ctx: T): T {
  const handler = ctx.onAuthRequired;
  if (!handler || handler === ctx.signers.onAuthRequired) return ctx;
  const signers = ctx.signers;
  return {
    ...ctx,
    signers: {
      get: (pubkey: string) => signers.get(pubkey),
      register: (keys: Parameters<SyncSigners["register"]>[0]) => signers.register(keys),
      // Only loader requests (SyncAuthHandler contexts) reach a walk's signers.
      onAuthRequired: handler as SyncSigners["onAuthRequired"],
    },
  };
}

/**
 * Fully sync every gift wrap at `authors` across the context relays and RESOLVE
 * only when done (the atomic barrier). Uses `createSyncLoader`, which probes each
 * relay for NIP-77 and reconciles via negentropy when supported, otherwise pages
 * backward through REQ blocks. Authentication waits only for requested authors
 * whose signing keys this scope actually holds; read-only control addresses
 * remain in the filter. When a relay refuses the request it
 * invokes `ctx.signers.onAuthRequired` with the relay-reported still-needed pubkeys
 * narrowed to this operation's own `waitForAuth`, and the shared retry operator
 * resends once the keys land. Verified local history is included even when
 * negentropy transfers no events. Rejects when every relay fails or is skipped.
 * @param ctx The canonical store, relay transport and instance-held signers.
 * @param authors Exact stream addresses to fetch and authenticate on receive.
 * @param planes Optional held read descriptors. When supplied, every requested
 * address must resolve and its signed seal/rumor must satisfy that plane's binding
 * before insertion. Calls without descriptors still verify wrap kind, current
 * signature bytes and exact requested author before retention.
 */
export async function syncAuthors(
  ctx: SyncContext,
  authors: string[],
  planes?: ReadonlyMap<string, PlaneInfo>,
): Promise<NostrEvent[]> {
  const opened = openSyncContext(ctx);
  try {
    const { events } = await syncAuthorBatch(opened.ctx, authors, planes);
    // Arrivals after cancellation are not this job's result.
    return opened.poll() ? [] : events;
  } finally {
    opened.dispose();
  }
}

/** Internal finite authority fetch; selection and routing belong to the caller, outside the budget. */
export async function syncAuthorityAuthors(
  ctx: SyncRead,
  scheduler: SyncScheduler,
  authors: string[],
  planes: ReadonlyMap<string, PlaneInfo>,
): Promise<NostrEvent[]> {
  return (await syncAuthorBatch(ctx, authors, planes, undefined, scheduler)).events;
}

/** The logical plane a decoded wrap belongs to — the RumorStore key. Channels
 *  key by their stable id (shared across epochs); control/dissolved/rekey key by
 *  kind (not epoch-partitioned in this phase). The Guestbook rides the epoch
 *  (CORD-02 §5), so its key includes `info.epoch` — a Refounding's new epoch
 *  starts a fresh store, and `foldMembers` reads only the current epoch's Joins/
 *  Leaves/Kicks/Snapshots + observed authors, so a removed member's prior-epoch
 *  activity can't resurrect them. Old-epoch guestbook stores stay addressable for
 *  reading history until the retention trim (`adoptRefounding`, D-03) disposes
 *  them once their epoch leaves `held_roots`. */
export function planeStoreKey(info: PlaneInfo): string {
  if (info.type === "channel") return channelPartition(info.channelId!);
  if (info.type === "guestbook") return guestbookPartition(info.epoch!);
  return info.type;
}
