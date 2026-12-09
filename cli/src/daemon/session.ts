import { ConcordClient, type ConcordCommunity } from "@applesauce/concord/client";
import { STOCK_RELAYS } from "@applesauce/concord/helpers";
import { filter, firstValueFrom, type Observable, Subject, Subscription, take, timeout } from "rxjs";
import { EventStore } from "applesauce-core";
import type { NostrEvent } from "applesauce-core/helpers/event";
import { createEventLoaderForStore } from "applesauce-loaders/loaders";
import { RelayPool } from "applesauce-relay";
import { NostrConnectSigner, PrivateKeySigner } from "applesauce-signers";
import { type CliConfig, CONFIG_KEYS, loadConfig, saveConfig } from "../config.ts";
import type { Paths } from "../paths.ts";
import { CliError } from "../rpc/errors.ts";
import type { ClientStatusDto, CommunityStatusDto, SignerStatus } from "../rpc/types.ts";
import {
  buildSigner,
  clearStoredSigner,
  generateKey,
  loadStoredSigner,
  NSEC_ENV,
  parseSecretKey,
  pubkeyOf,
  saveStoredSigner,
  type StoredSigner,
  toNpub,
} from "../signer.ts";
import { AccountStorage } from "../storage/sqlite.ts";
import type { DaemonSession, Handlers } from "./main.ts";
import { log } from "./main.ts";
import { MemberDirectory } from "./directory.ts";
import { clientHandlers } from "./methods/index.ts";
import { loadMemberProfile } from "./methods/profile.ts";
import { castUser } from "applesauce-common/casts/user";
import { createBlossomUploader } from "../media/uploader.ts";
import { publicMediaTransport } from "../media/transport.ts";
import { type MediaRetirement, removeTree, retireMedia } from "./media-files.ts";

type Signer = PrivateKeySigner | NostrConnectSigner;

/** How long the member directory waits on relays for one member's profile. */
const PROFILE_LOAD_WAIT = 15_000;

/** How long a client shutdown waits for media deletions already started. */
const MEDIA_CLEANUP_WAIT = 5_000;

/** How long an upload waits on relays for the user's Blossom server list. */
const SERVER_LIST_WAIT = 10_000;

/** What method handlers may use from the session. */
export interface SessionAccess {
  readonly paths: Paths;
  /**
   * The running client, as soon as its joined communities are restored from local storage (`restored$`), or with
   * `started` once `start()` has resolved: the account-level relay reads (Community List, Invite List, inbox) that
   * membership and invite commands depend on. Throws `NO_SIGNER` or `NOT_READY` otherwise.
   */
  client(options?: ClientWait): Promise<ConcordClient>;
  /** The current config. */
  config(): Promise<CliConfig>;
  /** The signed-in user's public-event access; throws `NO_SIGNER` without a signer. Works when the client failed. */
  profiles(): Promise<ProfileAccess>;
  /** The local member/profile index of the running client; throws like `client()`. */
  directory(): Promise<MemberDirectory>;
  /**
   * Emits the client that now runs after each in-process signer/client transition (`config.set` reloads it, signer
   * changes replace it), or `undefined` once none runs. A stream left watching the previous instance would be
   * watching a disposed client, so it must end instead. Absent from sessions that never replace their client.
   */
  readonly replaced$?: Observable<ConcordClient | undefined>;
}

/** Everything profile handlers need to read and publish the user's own public (non-Concord) events. */
export interface ProfileAccess {
  readonly pubkey: string;
  /** The event store the client also uses; its loader fetches profiles and relay lists on demand. */
  readonly store: EventStore;
  readonly signer: Signer;
  /** Publish to `relays` (or the fallback relays) plus extra relays; resolves the relays that accepted it. */
  publish(event: NostrEvent, relays?: string[]): Promise<string[]>;
}

/** What `client()` waits for. */
export interface ClientWait {
  /** Wait for the whole `start()`, not just the restored communities. */
  started?: boolean;
}

/** `client()` for membership and invite commands, which depend on the account's relay reads. */
export const STARTED: ClientWait = { started: true };

/**
 * Resolve when the client is usable for `wait`: restored (its joined communities' engines exist, without the Community
 * List read's relay round of up to 15 s), or with `started` once `start()` resolved. A start that fails never
 * restores, so its rejection ends either wait.
 */
export async function clientWait(
  restored$: Observable<boolean>,
  started: Promise<void>,
  wait: ClientWait = {},
): Promise<void> {
  if (wait.started) return await started;
  await Promise.race([firstValueFrom(restored$.pipe(filter(Boolean))), started]);
}

const NO_SIGNER_HINT =
  "Run `concord signer login` (remote signer app), `signer connect bunker://…` or `signer set-key --generate`.";

/** Owns the signer, relay pool, account storage and `ConcordClient` for one data directory. */
export class Session implements DaemonSession, SessionAccess {
  readonly #pool = new RelayPool();
  #signer?: Signer;
  #signerStatus: SignerStatus = { type: "none", state: "none" };
  #client?: ConcordClient;
  #clientReady?: Promise<void>;
  #clientError?: string;
  #storage?: AccountStorage;
  #profiles?: ProfileAccess;
  #directory?: MemberDirectory;
  #removals?: Subscription;
  #mediaFiles?: MediaRetirement;
  #lane: Promise<unknown> = Promise.resolve();
  /** Emits the running client after every queued signer/client transition; see {@link SessionAccess.replaced$}. */
  readonly #replaced = new Subject<ConcordClient | undefined>();

  constructor(readonly paths: Paths) {}

  /** The running client, emitted after each in-process replacement; `undefined` once none runs. */
  get replaced$(): Observable<ConcordClient | undefined> {
    return this.#replaced;
  }

  /** Run signer/client transitions one at a time. */
  #queue<T>(fn: () => Promise<T>): Promise<T> {
    // Emit once the transition settled, so watchers see the client that now runs, not an in-between state.
    const next = this.#lane.then(fn, fn).finally(() => this.#replaced.next(this.#client));
    this.#lane = next.catch(() => {});
    return next;
  }

  start(): void {
    void this.#queue(() => this.#restore());
  }

  /**
   * Start with a signer held only in memory, ignoring and never writing the data directory's stored signer. For
   * one-off tools that take a key interactively; the daemon itself always uses {@link start}.
   */
  startWith(signer: PrivateKeySigner): void {
    void this.#queue(() => this.#activate(signer, "key"));
  }

  async status(): Promise<{ signer: SignerStatus; client: ClientStatusDto | null; clientError?: string }> {
    return {
      signer: this.#signerStatus,
      client: this.#client ? await clientStatus(this.#client) : null,
      clientError: this.#clientError,
    };
  }

  async client(options: ClientWait = {}): Promise<ConcordClient> {
    // Wait for any in-flight signer transition, then for the client: restored, or fully started.
    await this.#lane;
    const client = this.#client;
    if (!client) {
      if (this.#clientError) throw new CliError("NOT_READY", `Client failed to start: ${this.#clientError}`);
      throw this.#noSigner();
    }
    try {
      await clientWait(client.restored$, this.#clientReady ?? Promise.resolve(), options);
    } catch (error) {
      throw new CliError(
        "NOT_READY",
        `Client failed to start: ${(error as Error).message}`,
        "See `concord daemon logs`.",
      );
    }
    return client;
  }

  async directory(): Promise<MemberDirectory> {
    await this.client();
    if (!this.#directory) throw new CliError("NOT_READY", "The member directory is not running");
    return this.#directory;
  }

  config(): Promise<CliConfig> {
    return loadConfig(this.paths);
  }

  async profiles(): Promise<ProfileAccess> {
    await this.#lane;
    if (!this.#profiles) throw this.#noSigner();
    return this.#profiles;
  }

  #noSigner(): CliError {
    if (this.#signerStatus.state === "error") {
      return new CliError("NO_SIGNER", `Signer failed: ${this.#signerStatus.error}`, NO_SIGNER_HINT);
    }
    return new CliError("NO_SIGNER", "No signer is configured", NO_SIGNER_HINT);
  }

  async #restore(): Promise<void> {
    let stored: StoredSigner | undefined;
    try {
      stored = await loadStoredSigner(this.paths);
    } catch (error) {
      this.#signerStatus = { type: "none", state: "error", error: (error as Error).message };
      return;
    }
    if (!stored) {
      this.#signerStatus = { type: "none", state: "none" };
      return;
    }
    this.#signerStatus = { type: stored.type, state: "connecting" };
    let signer: Signer;
    try {
      signer = await buildSigner(stored, this.#pool);
    } catch (error) {
      this.#signerStatus = { type: stored.type, state: "error", error: (error as Error).message };
      log(`signer restore failed: ${(error as Error).message}`);
      return;
    }
    await this.#activate(signer, stored.type);
  }

  async #activate(signer: Signer, type: "key" | "bunker"): Promise<void> {
    this.#signer = signer;
    if (signer instanceof NostrConnectSigner) {
      signer.onAuth = async (url) => log(`signer requests authorization: ${url}`);
    }
    const pubkey = await signer.getPublicKey();
    this.#signerStatus = {
      type,
      state: "ready",
      pubkey,
      npub: toNpub(pubkey),
      remote: signer instanceof NostrConnectSigner ? signer.remote : undefined,
      relays: signer instanceof NostrConnectSigner ? signer.relays : undefined,
    };
    const config = await this.config();
    this.#storage = await AccountStorage.open(this.paths.accounts, pubkey);
    this.#clientError = undefined;
    // One store for the client and the user's public events, loading what is missing from the fallback relays.
    const fallbackRelays = config.relays?.length ? config.relays : STOCK_RELAYS;
    const extraRelays = config.extraRelays ?? [];
    const eventStore = new EventStore();
    // Same loader the client builds for a store of its own (`src/client/client.ts`).
    createEventLoaderForStore(eventStore, this.#pool, {
      lookupRelays: fallbackRelays,
      extraRelays: [...new Set([...fallbackRelays, ...extraRelays])],
    });
    const pool = this.#pool;
    this.#profiles = {
      pubkey,
      store: eventStore,
      signer,
      async publish(event, relays) {
        const targets = [...new Set([...(relays?.length ? relays : fallbackRelays), ...extraRelays])];
        const responses = await pool.publish(targets, event);
        const accepted = responses.filter((response) => response.ok).map((response) => response.from);
        if (!accepted.length) {
          const reasons = responses.map((response) => `${response.from}: ${response.message ?? "rejected"}`);
          throw new CliError("TIMEOUT", "No relay accepted the event", undefined, reasons);
        }
        return accepted;
      },
    };
    const client = new ConcordClient({
      signer,
      pool: this.#pool,
      eventStore,
      storage: this.#storage.storage,
      envelopeDatabaseFactory: this.#storage.envelopeDatabaseFactory,
      draftStore: this.#storage.draftStore,
      relays: config.relays?.length ? config.relays : undefined,
      extraRelays: config.extraRelays?.length ? config.extraRelays : undefined,
      historySync: config.historySync,
      // Attachments go to the user's Blossom servers (kind 10063). TODO: try the community's own server list first
      // once the library exposes it as a first-class API.
      uploader: createBlossomUploader({
        servers: async () =>
          (await castUser(pubkey, eventStore).blossomServers$.$first(SERVER_LIST_WAIT, undefined)) ?? [],
        sign: (draft) => signer.signEvent(draft),
      }),
      mediaTransport: publicMediaTransport(),
      // Headless: nobody is around to answer an unlock prompt or an "unsaved changes" banner.
      autoUnlock: true,
      autoSaveCommunityList: true,
    });
    this.#client = client;
    // Index members' names in the background so mentions and display names resolve locally.
    this.#directory = new MemberDirectory({
      client,
      store: eventStore,
      cache: this.#storage.profiles,
      load: (member) => loadMemberProfile(eventStore, member, PROFILE_LOAD_WAIT),
    });
    this.#removals = logRemovals(client, log);
    log(`client starting for ${toNpub(pubkey)}`);
    this.#clientReady = client.start().then(
      () => log("client ready"),
      (error) => {
        this.#clientError = (error as Error).message;
        log(`client start failed: ${this.#clientError}`);
        throw error;
      },
    );
    this.#clientReady.catch(() => {});
    // Decrypted attachments live only as long as their community stays joined.
    this.#mediaFiles = retireMedia(client, this.paths.media, pubkey, this.#clientReady, log);
  }

  async #deactivate(): Promise<void> {
    const client = this.#client;
    this.#client = undefined;
    this.#clientReady = undefined;
    this.#directory?.dispose();
    this.#directory = undefined;
    this.#removals?.unsubscribe();
    this.#removals = undefined;
    this.#mediaFiles?.unsubscribe();
    // Let started deletions finish before a wipe or the next identity's cleanup, but never hang the shutdown.
    await this.#mediaFiles?.idle(MEDIA_CLEANUP_WAIT);
    this.#mediaFiles = undefined;
    if (client) {
      const communities = client.communities$.value
        .map((state) => client.getCommunity(state.material.community_id))
        .filter((community) => community !== undefined);
      client.dispose();
      // After dispose, drain awaits admitted writes and closes each envelope database.
      const deadline = Date.now() + 10_000;
      await Promise.all(communities.map((community) => community.drain(deadline).catch(() => {})));
    }
    this.#storage?.close();
    this.#storage = undefined;
    // The client does not own a store it was given: release its models and loader here.
    this.#profiles?.store.dispose();
    this.#profiles = undefined;
    const signer = this.#signer;
    this.#signer = undefined;
    if (signer instanceof NostrConnectSigner) await signer.close().catch(() => {});
    this.#signerStatus = { type: "none", state: "none" };
  }

  /**
   * Refuse to replace a stored identity unless `force`: the old local key would be gone for good, as happened when one
   * agent ran `set-key` in another's data directory. Setting the same key again is allowed.
   */
  async #guardSigner(force: boolean | undefined, pubkey?: string): Promise<void> {
    if (force) return;
    const stored = await loadStoredSigner(this.paths);
    if (!stored) return;
    if (pubkey && stored.type === "key" && pubkeyOf(stored.key) === pubkey) return;
    const who = this.#signerStatus.npub ?? (stored.type === "key" ? toNpub(pubkeyOf(stored.key)) : "a remote signer");
    throw new CliError(
      "SIGNER_EXISTS",
      `This data directory already signs as ${who}`,
      stored.type === "key"
        ? "Use another --data-dir for a new identity, or pass --force to delete this key for good."
        : "Use another --data-dir for a new identity, or pass --force to replace it.",
    );
  }

  /** Replace the persisted signer (or clear it) and rebuild the client. */
  #replaceSigner(stored: StoredSigner | undefined, live?: Signer): Promise<SignerStatus> {
    return this.#queue(async () => {
      if (Deno.env.get(NSEC_ENV)) {
        throw new CliError("BAD_REQUEST", `${NSEC_ENV} is set for the daemon and overrides the stored signer`);
      }
      const before = this.#signerStatus.pubkey;
      await this.#deactivate();
      try {
        if (stored) await saveStoredSigner(this.paths, stored);
        else await clearStoredSigner(this.paths);
        if (live && stored) await this.#activate(live, stored.type);
        else await this.#restore();
      } finally {
        // A logout or a new identity takes every decrypted attachment of the old one with it, even when the new one
        // fails to start. A download still finishing on the old client drops its file (`media.get`).
        if (!stored || before !== this.#signerStatus.pubkey) {
          await removeTree(this.paths.media).catch((error) => log(`media cleanup failed: ${error.message}`));
        }
      }
      return this.#signerStatus;
    });
  }

  /** Rebuild the client with fresh config, keeping the signer. */
  #reload(): Promise<void> {
    return this.#queue(async () => {
      if (!this.#client) return;
      await this.#deactivate();
      await this.#restore();
    });
  }

  handlers(): Handlers {
    return {
      ...clientHandlers(this),
      "signer.status": () => this.#signerStatus,
      "signer.setKey": async ({ key, generate, force }) => {
        if (!key && !generate) throw new CliError("BAD_REQUEST", "Pass a key or ask to generate one");
        const hex = key ? parseSecretKey(key) : generateKey();
        await this.#guardSigner(force, pubkeyOf(hex));
        return this.#replaceSigner({ type: "key", key: hex });
      },
      "signer.connect": async ({ uri, force }, ctx) => {
        await this.#guardSigner(force);
        const options = { pool: this.#pool, onAuth: async (url: string) => ctx.emit({ auth: url }) };
        const trimmed = uri.trim();
        let signer: NostrConnectSigner;
        try {
          if (trimmed.startsWith("nbunksec1")) {
            // An exported session: resume it, then prove the remote still answers for it.
            signer = await NostrConnectSigner.fromNbunksec(trimmed, options);
            await withTimeout(signer.getPublicKey(), 30_000, ctx.signal).catch(async (error) => {
              await signer.close().catch(() => {});
              throw error;
            });
          } else if (trimmed.startsWith("bunker://")) {
            signer = await NostrConnectSigner.fromBunkerURI(trimmed, options);
          } else {
            throw new CliError("BAD_REQUEST", "Expected a bunker:// URI or an nbunksec1… session");
          }
        } catch (error) {
          if (error instanceof CliError) throw error;
          throw new CliError("BAD_REQUEST", `Remote signer connection failed: ${(error as Error).message}`);
        }
        return this.#replaceSigner({ type: "bunker", nbunksec: signer.getNbunksec() }, signer);
      },
      "signer.nostrconnect": async ({ relays, name, timeout, force }, ctx) => {
        if (!relays.length) throw new CliError("BAD_REQUEST", "Pass at least one relay for the remote signer");
        // Before the handshake, so nobody approves a connection that is then refused.
        await this.#guardSigner(force);
        const signer = new NostrConnectSigner({
          relays,
          signer: new PrivateKeySigner(),
          pool: this.#pool,
          onAuth: async (url) => ctx.emit({ auth: url }),
        });
        // Listen before handing out the URI: the signer's reply is ephemeral, so a fast scan would otherwise be lost.
        await signer.open();
        ctx.emit({ uri: signer.getNostrConnectURI({ name: name ?? "concord-cli" }) });
        const abort = AbortSignal.any([ctx.signal, AbortSignal.timeout(timeout ?? 300_000)]);
        try {
          await signer.waitForSigner(abort);
        } catch (error) {
          await signer.close().catch(() => {});
          if (abort.aborted) throw new CliError("TIMEOUT", "No remote signer connected in time");
          throw error;
        }
        return this.#replaceSigner({ type: "bunker", nbunksec: signer.getNbunksec() }, signer);
      },
      "signer.logout": async ({ force }) => {
        if ((await loadStoredSigner(this.paths))?.type === "key") await this.#guardSigner(force);
        return this.#replaceSigner(undefined);
      },
      "config.get": () => this.config(),
      "config.set": async ({ key, values }) => {
        const spec = CONFIG_KEYS[key];
        if (!spec) {
          throw new CliError(
            "BAD_REQUEST",
            `Unknown config key: ${key}`,
            `Keys: ${Object.keys(CONFIG_KEYS).join(", ")}`,
          );
        }
        let value;
        try {
          value = spec.parse(values);
        } catch (error) {
          throw new CliError("BAD_REQUEST", (error as Error).message);
        }
        const config = { ...(await this.config()), [spec.field]: value };
        await saveConfig(this.paths, config);
        await this.#reload();
        return config;
      },
      "config.unset": async ({ key }) => {
        const spec = CONFIG_KEYS[key];
        if (!spec) throw new CliError("BAD_REQUEST", `Unknown config key: ${key}`);
        const config = { ...(await this.config()) };
        delete config[spec.field];
        await saveConfig(this.paths, config);
        await this.#reload();
        return config;
      },
    };
  }

  async dispose(): Promise<void> {
    await this.#queue(() => this.#deactivate());
    this.#pool.close?.();
  }
}

/** The current value of a replaying observable, or `fallback` if it does not emit promptly. */
export function current<T>(source: Observable<T>, fallback: T, wait = 250): Promise<T> {
  return firstValueFrom(source.pipe(timeout({ first: wait })), { defaultValue: fallback }).catch(() => fallback);
}

/** Snapshot one community's status. */
export async function communityStatus(community: ConcordCommunity | undefined): Promise<CommunityStatusDto> {
  if (!community) return { phase: "idle", epoch: 0, connected: false };
  const status = await current(community.status$, {
    phase: community.phase$.value,
    epoch: community.epoch$.value,
    connected: false,
    error: community.error$.value,
  });
  return { phase: status.phase, epoch: status.epoch, connected: status.connected, error: status.error ?? undefined };
}

/** Snapshot the client and its communities for `status`. */
export async function clientStatus(client: ConcordClient): Promise<ClientStatusDto> {
  const states = client.communities$.value;
  const status = await current(client.status$, {
    phase: client.phase$.value,
    communities: states.length,
    syncing: 0,
    live: 0,
    connected: false,
  });
  return {
    phase: status.phase,
    syncing: status.syncing > 0,
    live: status.live > 0,
    connected: status.connected,
    communities: await Promise.all(states.map(async (state) => {
      const id = state.material.community_id;
      return { id, name: state.metadata?.name, ...(await communityStatus(client.getCommunity(id))) };
    })),
  };
}

/** Build the daemon session for a data directory. */
export function createSession(paths: Paths): DaemonSession {
  return new Session(paths);
}

/** Settle with `promise`, or reject with `TIMEOUT` after `ms` or when `signal` aborts. */
function withTimeout<T>(promise: Promise<T>, ms: number, signal: AbortSignal): Promise<T> {
  const abort = AbortSignal.any([signal, AbortSignal.timeout(ms)]);
  return new Promise<T>((resolve, reject) => {
    const onAbort = () => reject(new CliError("TIMEOUT", "The remote signer did not answer in time"));
    if (abort.aborted) return onAbort();
    abort.addEventListener("abort", onAbort, { once: true });
    promise.then(resolve, reject).finally(() => abort.removeEventListener("abort", onAbort));
  });
}

/**
 * Write one daemon-log line for each community a Refounding excludes this account from (banned with --refound). The
 * client then drops it and its local history, so without this the community just vanishes from `community list`.
 */
export function logRemovals(
  client: Pick<ConcordClient, "communities$" | "getCommunity">,
  write: (line: string) => void,
): Subscription {
  const seen = new Set<string>();
  const bag = new Subscription();
  bag.add(client.communities$.subscribe((states) => {
    for (const state of states) {
      const id = state.material.community_id;
      const community = seen.has(id) ? undefined : client.getCommunity(id);
      if (!community) continue;
      seen.add(id);
      bag.add(
        community.status$.pipe(filter((s) => s.phase === "removed"), take(1)).subscribe(() =>
          write(
            `removed from community ${id.slice(0, 12)} (${
              state.metadata?.name ?? "unnamed"
            }): a Refounding excluded this account, so the community and its local history were dropped`,
          )
        ),
      );
    }
  }));
  return bag;
}
