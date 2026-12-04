// Reactive NIP-42 auth with per-engine stream signers. User auth is separate;
// scopes sharing a relay must never authenticate each other's keys.

import type { ISigner } from "applesauce-signers";
import type { Debugger } from "applesauce-core";
import { distinctUntilChanged, map, type Observable, startWith } from "rxjs";
import { normalizeURL } from "applesauce-core/helpers";
import type { EventTemplate, NostrEvent } from "applesauce-core/helpers/event";
import { finalizeEvent, getPublicKey } from "../../helpers/crypto-provider.ts";
import type { RelayAuthHandler, RelayPool, RelayStatus } from "applesauce-relay";
import type { SyncAuthHandler } from "applesauce-loaders/loaders";
import type { GroupKey } from "../../helpers/crypto.ts";
import { errorMessage, logger } from "../../logger.ts";

/** Module-level NIP-42 auth tracer (D-03). Derived once at module scope —
 *  never `.extend()`d again at an individual log call site (SEED-001/14-D-18). */
const defaultAuthLog = logger.extend("auth");

type StreamSigner = Pick<ISigner, "getPublicKey" | "signEvent">;

function streamSigner(secret: Uint8Array): StreamSigner {
  const key = secret.slice();
  return {
    getPublicKey: async () => getPublicKey(key),
    signEvent: async (event) => finalizeEvent(event, key),
  };
}

/** Narrows an `authenticate()` response down to its `ok` flag. `StreamAuthContext.relay.authenticate`
 *  is declared `Promise<unknown>` (the shape both `RelayAuthContext`'s `Relay.authenticate` —
 *  `Promise<PublishResponse>` — and `SyncAuthContext`'s `SyncAuthRelay.authenticate` actually
 *  satisfy), so reading `.ok` off the resolved value needs a runtime-checked narrowing rather than
 *  an unchecked assertion. Both real return shapes carry a boolean `ok` field at runtime. */
function isOkResponse(response: unknown): response is { ok: boolean } {
  return (
    typeof response === "object" &&
    response !== null &&
    "ok" in response &&
    typeof (response as { ok: unknown }).ok === "boolean"
  );
}

/** Construction options for {@link StreamSigners} and {@link createUserAuthHandler}. */
export interface StreamSignersOptions {
  /** Scoped debugger for authentication traces. */
  logger?: Debugger;
  /** Called with a human-readable message whenever an AUTH this holder attempts is
   *  rejected by the relay or throws. The holder never touches any status observable
   *  itself — the owning engine records/surfaces the message (D-13). */
  onAuthFailure?: (message: string) => void;
}

/**
 * Auth fields shared by relay and sync-loader contexts. Excludes `request`,
 * which the sync loader does not supply, so one handler safely serves both.
 */
export interface StreamAuthContext {
  /** The relay to authenticate against, narrowed to the one method this
   *  handler calls. Both a real `Relay` (`applesauce-relay`) and a
   *  `SyncAuthRelay` (`applesauce-loaders`) satisfy this shape structurally —
   *  neither package's concrete relay type is imported here on purpose, so
   *  this type states the shape both already agree on rather than picking a
   *  side. */
  relay: {
    authenticate(signer: { signEvent: (event: EventTemplate) => NostrEvent | Promise<NostrEvent> }): Promise<unknown>;
  };
  /** The URL of the relay signaling the auth requirement. */
  url: string;
  /** The pubkeys not yet authenticated for this operation's requirement, or
   *  `null` when the requirement is `true` (any authenticated user) — the
   *  stream path never receives a `null` request in practice (every stream
   *  operation's `waitForAuth` is a concrete pubkey list), but the type stays
   *  honest about the wider contract both `RelayAuthContext` and
   *  `SyncAuthContext` declare. */
  missingPubkeys: string[] | null;
}

/**
 * An instance-scoped, pure pubkey→signer map for the stream keys one scope (a
 * community, a private channel, an invite watcher, …) currently holds. Its
 * `onAuthRequired` handler intersects the relay's `missingPubkeys` against this
 * map — never a pubkey it holds no signer for, never a fallback to the whole
 * registry, never a pubkey outside `missingPubkeys` (T-15-01).
 */
export class StreamSigners {
  /** pubkey (x-only hex) → the signer that NIP-42-authenticates it. Accumulates
   *  within its scope and is intentionally never pruned (D-07): a historical
   *  epoch re-walk still needs old keys. Do not add eviction or a shared/static map. */
  private readonly registry = new Map<string, StreamSigner>();

  /** Starts empty; keys arrive through {@link register} and {@link addSecretKey} as each
   *  epoch is derived. */
  constructor(private readonly options: StreamSignersOptions = {}) {}

  /** Register stream keys (idempotent, skips a `pk` already present). Returns the
   *  pubkeys newly added. */
  register(keys: GroupKey[]): string[] {
    const added: string[] = [];
    for (const k of keys) {
      if (this.registry.has(k.pk)) continue;
      this.registry.set(k.pk, streamSigner(k.sk));
      added.push(k.pk);
    }
    return added;
  }

  /** Register a raw secp256k1 secret key that is NOT a `GroupKey` (no `convKey`,
   *  never addresses a plane) — an invite-link signer key, freshly generated or
   *  restored from a stored `signerSk` (D-17). Idempotent; returns the x-only hex
   *  pubkey it was registered under. */
  addSecretKey(secretKey: Uint8Array): string {
    const pubkey = getPublicKey(secretKey);
    if (!this.registry.has(pubkey)) this.registry.set(pubkey, streamSigner(secretKey));
    return pubkey;
  }

  /** A plain map lookup — the only lookup shape the handler needs. */
  get(pubkey: string): StreamSigner | undefined {
    return this.registry.get(pubkey);
  }

  /** The held pubkeys, for tests and diagnostics only. */
  pubkeys(): string[] {
    return [...this.registry.keys()];
  }

  /** Reports one relay refusing or erroring on a correctly-signed AUTH. Truncates the
   *  pubkey for the message; contrast {@link failNoSigner}, which is the scope holding no
   *  signer at all. */
  private fail(url: string, pubkey: string, reason: string): void {
    const message = `auth failed on ${url} for stream key ${pubkey.slice(0, 8)}: ${reason}`;
    this.options.onAuthFailure?.(message);
  }

  /** Reports a TOTAL answering failure — this scope held no signer for ANY of a
   *  non-empty `missingPubkeys` request. Distinct from {@link fail}, which reports
   *  a relay refusing (or erroring on) a correctly-signed AUTH: this is the scope
   *  being unable to sign at all, the registration-gap signature CR-01 exposed
   *  (T-15-24/WR-03). Never fires on a partial answer or a `null` request — see
   *  the two guards at the {@link onAuthRequired} call site. */
  private failNoSigner(url: string, requestedCount: number): void {
    const message =
      `no signer held for any of the ${requestedCount} pubkey(s) the relay asked about on ${url} — this scope's onAuthRequired answered none of them`;
    this.options.onAuthFailure?.(message);
  }

  /**
   * Authenticate requested pubkeys held by this scope; `null` requests use
   * the separate user-auth path. AUTH failures are reported, not thrown.
   * A non-empty request with no matching signer reports a registration gap;
   * partial matches and `null` requests do not. Safe to pass unbound.
   */
  readonly onAuthRequired: RelayAuthHandler & SyncAuthHandler = (ctx: StreamAuthContext) => this.answer(ctx);

  /** Resolve an additional scoped capability at challenge time without retaining its secret. */
  withTransientKey(
    resolve: (pubkey: string) => GroupKey | undefined,
    allows?: (pubkey: string) => boolean,
  ): RelayAuthHandler & SyncAuthHandler {
    return (ctx: StreamAuthContext) => this.answer(ctx, resolve, allows);
  }

  private async answer(
    ctx: StreamAuthContext,
    resolve?: (pubkey: string) => GroupKey | undefined,
    allows?: (pubkey: string) => boolean,
  ): Promise<void> {
    const authLog = this.options.logger ?? defaultAuthLog;
    let answered = 0;
    let requested = 0;
    for (const pk of ctx.missingPubkeys ?? []) {
      if (allows && !allows(pk)) continue;
      requested++;
      const key = resolve?.(pk);
      const signer = key?.pk === pk ? streamSigner(key.sk) : this.registry.get(pk);
      if (!signer) continue;
      answered++;
      authLog("stream-key auth requested pk=%s relay=%s", pk.slice(0, 8), ctx.url);
      try {
        const res = await ctx.relay.authenticate(signer);
        if (isOkResponse(res) && res.ok) {
          authLog("stream-key auth succeeded pk=%s relay=%s", pk.slice(0, 8), ctx.url);
        } else {
          authLog("stream-key auth rejected pk=%s relay=%s", pk.slice(0, 8), ctx.url);
          this.fail(ctx.url, pk, "relay rejected the AUTH");
        }
      } catch (err) {
        const message = errorMessage(err);
        authLog("stream-key AUTH to %s failed pk=%s: %s", ctx.url, pk.slice(0, 8), message);
        this.fail(ctx.url, pk, message);
      }
    }

    if (requested > 0 && answered === 0) {
      authLog(
        "stream-key auth: no signer held for any of %d requested pubkeys relay=%s",
        requested,
        ctx.url,
      );
      this.failNoSigner(ctx.url, requested);
    }
  }
}

/**
 * A separate path (D-08/D-09) for answering NIP-42 challenges with the USER's
 * own signer — which may be a NIP-46 bunker or an extension dialog, so it stays
 * off the stream code path entirely. Authenticates only when `missingPubkeys` is
 * `null` (any authenticated user) or contains the resolved user pubkey; this
 * handler owns exactly one identity (T-15-03). `getPubkey` is a thunk rather than
 * a bare string because `ConcordClient` resolves the user's pubkey asynchronously
 * in `start()`, after the handler is built.
 */
export function createUserAuthHandler(
  signer: ISigner,
  getPubkey: () => string | undefined,
  options: StreamSignersOptions = {},
): RelayAuthHandler {
  const authLog = options.logger ?? defaultAuthLog;
  return async (ctx) => {
    const pubkey = getPubkey();
    if (pubkey === undefined) return;
    if (ctx.missingPubkeys !== null && !ctx.missingPubkeys.includes(pubkey)) return;

    authLog("user auth requested pubkey=%s relay=%s", pubkey.slice(0, 8), ctx.url);
    try {
      const res = await ctx.relay.authenticate(signer);
      if (res.ok) {
        authLog("user auth succeeded pubkey=%s relay=%s", pubkey.slice(0, 8), ctx.url);
      } else {
        authLog("user auth rejected pubkey=%s relay=%s", pubkey.slice(0, 8), ctx.url);
        options.onAuthFailure?.(`auth failed on ${ctx.url} for user ${pubkey.slice(0, 8)}: relay rejected the AUTH`);
      }
    } catch (err) {
      const message = errorMessage(err);
      authLog("user AUTH to %s failed pubkey=%s: %s", ctx.url, pubkey.slice(0, 8), message);
      options.onAuthFailure?.(`auth failed on ${ctx.url} for user ${pubkey.slice(0, 8)}: ${message}`);
    }
  };
}

/** Look up a relay's status in a `pool.status$` snapshot, tolerating un/normalized
 *  URLs. */
export function lookupRelayStatus(statuses: Record<string, RelayStatus>, url: string): RelayStatus | undefined {
  let normalized = url;
  try {
    normalized = normalizeURL(url);
  } catch {
    // An unparsable configured relay has no status of its own.
  }
  return statuses[normalized] ?? statuses[url];
}

/**
 * Whether at least one of `relays` has an open socket, as a derived boolean
 * observable over `pool.status$` (D-12). Reads only the connected flag — never
 * the auth-required-for-read/publish flags or the authenticated-pubkeys/challenge
 * fields, which are relay-wide, not operation-scoped.
 */
export function connectedRelays$(pool: RelayPool, relays: string[]): Observable<boolean> {
  return pool.status$.pipe(
    startWith({} as Record<string, RelayStatus>),
    map((statuses) => relays.some((url) => lookupRelayStatus(statuses, url)?.connected ?? false)),
    distinctUntilChanged(),
  );
}
