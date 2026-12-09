// The account-wide settings every community engine reads: storage, media and envelope persistence, default and extra
// transport relays and the history mode. A client resolves them once and lends them to each community it builds; a
// standalone community resolves its own. Internal: not exported from any barrel.

import type { ExtraRelaysOption } from "../../helpers/relays.ts";
import type { Debugger } from "applesauce-core";
import { mergeRelaySets } from "applesauce-core/helpers/relays";
import { ExtraRelays } from "./extra-relays.ts";
import { STOCK_RELAYS } from "../../helpers/invite-bundle.ts";
import type { JoinMaterial } from "../../types.ts";
import type { ConcordUploader } from "../media/uploader.ts";
import type { ConcordMediaTransport } from "../media/types.ts";
import { allowsURL, defaultNetworkPolicy, type NetworkPolicy } from "../../helpers/network-policy.ts";
import type { ConcordDraftStore } from "../storage/drafts/types.ts";
import type { ConcordEnvelopeDatabaseFactory } from "../storage/envelopes/database.ts";
import { createMemoryEnvelopeDatabaseFactory } from "../storage/envelopes/memory/database.ts";
import { type ConcordStorage, type NormalizedConcordStorage, normalizeStorage } from "../storage/key-value/storage.ts";
import { defaultStorage } from "../storage/key-value/local-storage.ts";
import { createMemoryMediaStoreFactory } from "../storage/media/memory.ts";
import type { ConcordMediaStoreFactory } from "../storage/media/store.ts";
import type { ConcordChannelSyncPolicy } from "../channels/sync-policy.ts";
import { ChannelCatchupScheduler } from "../sync/channel-catchup.ts";

/** Backward synchronization policy for one community. */
export type HistorySyncMode = "background" | "off";

/** The options a client or a standalone community resolves its {@link CommunityEnvironment} from. */
export interface CommunityEnvironmentOptions {
  /** Initial channel message acquisition defaults; each channel can override them independently. */
  channelSync?: Partial<ConcordChannelSyncPolicy>;
  /** Account key-value persistence; defaults to plaintext local storage when available, otherwise memory. */
  storage?: ConcordStorage;
  /** Ciphertext media cache; defaults to bounded memory. */
  mediaFactory?: ConcordMediaStoreFactory;
  /** Envelope persistence; defaults to memory. */
  envelopeDatabaseFactory?: ConcordEnvelopeDatabaseFactory;
  /** Fallback relays when a community defines none; empty or omitted means the stock relays. */
  relays?: string[];
  /** Additive transport targets, resolved into the one shared {@link ExtraRelays} holder. */
  extraRelays?: ExtraRelaysOption;
  /** The history mode, or a per-community selector; defaults to `"background"`. */
  historySync?: HistorySyncMode | ((material: JoinMaterial) => HistorySyncMode);
  /** Media uploader. */
  uploader?: ConcordUploader;
  /** Media download boundary. */
  mediaTransport?: ConcordMediaTransport;
  /** Which hosts untrusted relay and media URLs may reach; defaults to {@link defaultNetworkPolicy}. */
  networkPolicy?: NetworkPolicy;
  /** Channel composer drafts. */
  draftStore?: ConcordDraftStore;
  /** Automatic pin upkeep; only `false` turns it off. */
  pinUpkeep?: boolean;
}

/** The resolved settings a community reads; borrowed from its owner, which alone releases them. */
export interface CommunityEnvironment {
  readonly channelSync: Partial<ConcordChannelSyncPolicy>;
  readonly channelCatchup: ChannelCatchupScheduler;
  /** Normalized account key-value persistence. */
  readonly storage: NormalizedConcordStorage;
  /** Ciphertext media cache factory. */
  readonly mediaFactory: ConcordMediaStoreFactory;
  /** Envelope database factory. */
  readonly envelopeDatabaseFactory: ConcordEnvelopeDatabaseFactory;
  /** Fallback relays when a community defines none, normalized (`wss://relay.example/`). */
  readonly defaultRelays: string[];
  /** The one transport-only extras holder every engine sharing this environment merges from. */
  readonly extras: ExtraRelays;
  /** Media uploader. */
  readonly uploader?: ConcordUploader;
  /** Media download boundary, refusing URLs the network policy refuses. */
  readonly mediaTransport?: ConcordMediaTransport;
  /** Which hosts untrusted relay and media URLs may reach. */
  readonly networkPolicy: NetworkPolicy;
  /** Channel composer drafts. */
  readonly draftStore?: ConcordDraftStore;
  /** Whether automatic pin upkeep runs. */
  readonly pinUpkeep: boolean;
  /** The history mode for the community holding `material`. */
  historySync(material: JoinMaterial): HistorySyncMode;
}

/** A {@link CommunityEnvironment} together with the right to release it. */
export interface OwnedCommunityEnvironment extends CommunityEnvironment {
  /** Release the extras subscription to the app's source; engines still borrowing it stop seeing new extras. */
  dispose(): void;
}

/** Refuse media URLs the policy refuses before the app's transport sees them; reads report them as `"refused"`. */
function guardMediaTransport(transport: ConcordMediaTransport, policy: NetworkPolicy): ConcordMediaTransport {
  return (url, options) => {
    if (allowsURL(policy, url, "media")) return transport(url, options);
    const error = new Error("Media host refused by network policy");
    error.name = "ConcordMediaRefused";
    return Promise.reject(error);
  };
}

/** The relays normalized, or verbatim when none parses (they then fail at the pool, not by targeting nothing). */
function normalizedOr(relays: string[]): string[] {
  const normalized = mergeRelaySets(relays);
  return normalized.length ? normalized : relays;
}

/**
 * Apply the library defaults to `options` once. The extras holder subscribes to the app's source on first read of
 * {@link CommunityEnvironment.extras}, so an owner that fails before reading it holds no subscription.
 *
 * @param options The client's or standalone community's options.
 * @returns The environment, owned by the caller.
 */
export function resolveCommunityEnvironment(
  options: CommunityEnvironmentOptions,
  log?: Debugger,
): OwnedCommunityEnvironment {
  const history = options.historySync ?? "background";
  const networkPolicy = options.networkPolicy ?? defaultNetworkPolicy;
  let extras: ExtraRelays | undefined;
  let disposed = false;
  return {
    channelSync: { ...options.channelSync },
    channelCatchup: new ChannelCatchupScheduler(),
    storage: options.storage ? normalizeStorage(options.storage) : defaultStorage(),
    mediaFactory: options.mediaFactory ?? createMemoryMediaStoreFactory(),
    envelopeDatabaseFactory: options.envelopeDatabaseFactory ?? createMemoryEnvelopeDatabaseFactory(),
    defaultRelays: options.relays?.length ? normalizedOr(options.relays) : mergeRelaySets(STOCK_RELAYS),
    get extras(): ExtraRelays {
      if (!extras) {
        extras = new ExtraRelays(options.extraRelays, log?.extend("extra-relays"));
        if (disposed) extras.dispose();
      }
      return extras;
    },
    uploader: options.uploader,
    mediaTransport: options.mediaTransport && guardMediaTransport(options.mediaTransport, networkPolicy),
    networkPolicy,
    draftStore: options.draftStore,
    pinUpkeep: options.pinUpkeep !== false,
    historySync: (material) => typeof history === "function" ? history(material) : history,
    dispose: () => {
      disposed = true;
      extras?.dispose();
    },
  };
}
