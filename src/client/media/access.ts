import type { Subscription } from "rxjs";
import { hasChannelKey } from "../../helpers/community.ts";
import type { CommunityState } from "../../types.ts";
import type { PrivateChannelHost } from "../channels/private-channel-host.ts";
import type { CommunityLifecycle } from "../runtime/community-lifecycle.ts";
import type { CommunityRuntime } from "../runtime/community-runtime.ts";
import type { AccountCleanupCoordinator } from "../storage/cleanup-coordinator.ts";
import type { ConcordMediaStoreFactory } from "../storage/media/store.ts";
import { ConcordMediaResolver } from "./resolver.ts";
import { channelMedia, communityMedia, type ConcordChannelMedia, type ConcordCommunityMedia } from "./services.ts";
import type { ConcordMediaTransport } from "./types.ts";

/** What {@link CommunityMediaAccess} reads to decide which partition, if any, a channel's media resolves from. */
export interface CommunityMediaAccessOptions {
  /** The community whose media this resolves. */
  communityId: string;
  /** The media cache factory (owned by the caller; never disposed here). */
  factory: ConcordMediaStoreFactory;
  /** Optional explicit ciphertext transport. */
  transport?: ConcordMediaTransport;
  /** Channel ids that held a private key in the restored material, so a startup flip to public retains their era. */
  restoredPrivateChannels: Iterable<string>;
  /** Accepted Control state, committed keys, lifecycle and authority settledness. */
  runtime: Pick<
    CommunityRuntime,
    "authority" | "current" | "material" | "lifecycle" | "authorityPhase" | "authorityPending"
  >;
  /** Whether account cleanup currently blocks the community or one of its private channels. */
  cleanup: Pick<AccountCleanupCoordinator, "blocked">;
  /** Keeps a channel's private-era reads when an accepted edit makes a held private channel public. */
  privateEras: Pick<PrivateChannelHost, "retainPrivateEra">;
  /** Registers the resolver's teardown. */
  lifecycle: Pick<CommunityLifecycle, "own">;
}

/**
 * Owns a community's verified media reads: the icon/banner facade, one access token per channel that is replaced
 * whenever the channel's access or visibility changes (so in-flight loads from the old boundary resolve `retired`), and
 * the resolver those reads go through. Reconciles access on every accepted view.
 */
export class CommunityMediaAccess {
  /** Verified icon and banner reads. */
  readonly community: ConcordCommunityMedia;
  readonly #options: CommunityMediaAccessOptions;
  readonly #resolver: ConcordMediaResolver;
  readonly #tokens = new Map<string, AbortController>();
  /** channelId -> whether its media last resolved from the private-channel partition. */
  readonly #access = new Map<string, boolean>();
  readonly #restoredPrivate: Set<string>;
  readonly #views: Subscription;

  /** @param options The media storage, the accepted state it follows and its teardown registration. */
  constructor(options: CommunityMediaAccessOptions) {
    this.#options = options;
    const { runtime, cleanup, communityId } = options;
    this.#restoredPrivate = new Set(options.restoredPrivateChannels);
    this.#resolver = new ConcordMediaResolver({ communityId, factory: options.factory, transport: options.transport });
    this.community = communityMedia(
      this.#resolver,
      (kind) => runtime.current().metadata?.[kind],
      () => !runtime.lifecycle.disposed && !cleanup.blocked(communityId),
    );
    this.#views = runtime.authority.view$.subscribe(() => this.reconcile());
    options.lifecycle.own("media", {
      dispose: () => {
        this.#views.unsubscribe();
        this.#resolver.dispose();
      },
    });
  }

  /** The stable handle's media facade over current folded access. */
  channel(channelId: string): ConcordChannelMedia {
    const { runtime, cleanup, communityId } = this.#options;
    return channelMedia(this.#resolver, () => {
      const channel = runtime.current().channels.find((c) => c.channel_id === channelId);
      if (
        runtime.lifecycle.disposed || !channel || channel.deleted ||
        cleanup.blocked(communityId, channel.private ? channelId : undefined) ||
        (channel.private && !hasChannelKey(runtime.material.value, channelId))
      ) return undefined;
      let token = this.#tokens.get(channelId);
      if (!token) this.#tokens.set(channelId, token = new AbortController());
      return {
        partition: channel.private ? { kind: "private-channel", channelId } : { kind: "community" },
        token,
        signal: token.signal,
      };
    });
  }

  /** Retire every channel token whose access changed under `state`; skipped while authority is still pending. */
  reconcile(state: CommunityState = this.#options.runtime.current()): void {
    const { runtime, privateEras } = this.#options;
    if (runtime.authorityPending()) return;
    const material = runtime.material.value;
    const current = new Map<string, boolean>();
    for (const channel of state.channels) {
      const id = channel.channel_id;
      const previouslyPrivate = this.#access.get(id) === true || this.#restoredPrivate.has(id);
      if (!channel.private && !channel.deleted && state.everyone && previouslyPrivate && hasChannelKey(material, id)) {
        privateEras.retainPrivateEra(id, state);
      }
      if (channel.private || runtime.authorityPhase.value === "live") this.#restoredPrivate.delete(id);
      if (channel.deleted || (channel.private && !hasChannelKey(material, channel.channel_id))) continue;
      current.set(id, channel.private);
    }
    for (const [id, wasPrivate] of this.#access) {
      if (current.get(id) === wasPrivate) continue;
      this.retireReads(id);
    }
    this.#access.clear();
    for (const [id, privateChannel] of current) this.#access.set(id, privateChannel);
  }

  /** Replace a channel's token, so its in-flight loads resolve `retired`. */
  retireReads(channelId: string): void {
    this.#tokens.get(channelId)?.abort();
    this.#tokens.set(channelId, new AbortController());
  }

  /** A private channel was fenced: retire its reads and its private-channel media generation. */
  fence(channelId: string): void {
    this.retireReads(channelId);
    this.#resolver.retire({ kind: "private-channel", channelId });
  }

  /** A private channel engine was removed: forget its last access. */
  forget(channelId: string): void {
    this.#access.delete(channelId);
  }
}
