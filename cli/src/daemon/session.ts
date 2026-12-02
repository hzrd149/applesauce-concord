import { ConcordClient, type ConcordCommunity } from "@applesauce/concord/client";
import { STOCK_RELAYS } from "@applesauce/concord/helpers";
import { firstValueFrom, type Observable, timeout } from "rxjs";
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
  saveStoredSigner,
  type StoredSigner,
  toNpub,
} from "../signer.ts";
import { AccountStorage } from "../storage/sqlite.ts";
import type { DaemonSession, Handlers } from "./main.ts";
import { log } from "./main.ts";
import { clientHandlers } from "./methods/index.ts";

type Signer = PrivateKeySigner | NostrConnectSigner;

/** What method handlers may use from the session. */
export interface SessionAccess {
  readonly paths: Paths;
  /** The running client, once `start()` has resolved; throws `NO_SIGNER` or `NOT_READY` otherwise. */
  client(): Promise<ConcordClient>;
  /** The current config. */
  config(): Promise<CliConfig>;
  /** The signed-in user's public-event access; throws `NO_SIGNER` without a signer. Works when the client failed. */
  profiles(): Promise<ProfileAccess>;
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
  #lane: Promise<unknown> = Promise.resolve();

  constructor(readonly paths: Paths) {}

  /** Run signer/client transitions one at a time. */
  #queue<T>(fn: () => Promise<T>): Promise<T> {
    const next = this.#lane.then(fn, fn);
    this.#lane = next.catch(() => {});
    return next;
  }

  start(): void {
    void this.#queue(() => this.#restore());
  }

  async status(): Promise<{ signer: SignerStatus; client: ClientStatusDto | null; clientError?: string }> {
    return {
      signer: this.#signerStatus,
      client: this.#client ? await clientStatus(this.#client) : null,
      clientError: this.#clientError,
    };
  }

  async client(): Promise<ConcordClient> {
    // Wait for any in-flight signer transition, then for the client's startup.
    await this.#lane;
    const client = this.#client;
    if (!client) {
      if (this.#clientError) throw new CliError("NOT_READY", `Client failed to start: ${this.#clientError}`);
      throw this.#noSigner();
    }
    try {
      await this.#clientReady;
    } catch (error) {
      throw new CliError(
        "NOT_READY",
        `Client failed to start: ${(error as Error).message}`,
        "See `concord daemon logs`.",
      );
    }
    return client;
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
      // Headless: nobody is around to answer an unlock prompt or an "unsaved changes" banner.
      autoUnlock: true,
      autoSaveCommunityList: true,
    });
    this.#client = client;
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
  }

  async #deactivate(): Promise<void> {
    const client = this.#client;
    this.#client = undefined;
    this.#clientReady = undefined;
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

  /** Replace the persisted signer (or clear it) and rebuild the client. */
  #replaceSigner(stored: StoredSigner | undefined, live?: Signer): Promise<SignerStatus> {
    return this.#queue(async () => {
      if (Deno.env.get(NSEC_ENV)) {
        throw new CliError("BAD_REQUEST", `${NSEC_ENV} is set for the daemon and overrides the stored signer`);
      }
      await this.#deactivate();
      if (stored) await saveStoredSigner(this.paths, stored);
      else await clearStoredSigner(this.paths);
      if (live && stored) await this.#activate(live, stored.type);
      else await this.#restore();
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
      "signer.setKey": ({ key, generate }) => {
        if (!key && !generate) throw new CliError("BAD_REQUEST", "Pass a key or ask to generate one");
        return this.#replaceSigner({ type: "key", key: key ? parseSecretKey(key) : generateKey() });
      },
      "signer.connect": async ({ uri }, ctx) => {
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
      "signer.nostrconnect": async ({ relays, name, timeout }, ctx) => {
        if (!relays.length) throw new CliError("BAD_REQUEST", "Pass at least one relay for the remote signer");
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
      "signer.logout": () => this.#replaceSigner(undefined),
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
