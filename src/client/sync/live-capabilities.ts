import type { NostrEvent } from "applesauce-core/helpers/event";
import type { RelayPool } from "applesauce-relay";
import { defer, Subscription } from "rxjs";
import { EPHEMERAL_GIFT_WRAP_KIND, GIFT_WRAP_KIND } from "../../helpers/gift-wrap.ts";
import { lookupRelayStatus, type StreamSigners } from "../runtime/auth.ts";
import { type CommunityClock, wallClock } from "../runtime/clock.ts";

/** How far before opening a live subscription asks relays to look back, absorbing publisher clock skew (seconds). */
export const LIVE_SINCE_SKEW_SECONDS = 300;

/**
 * Two independent live requests: signable authors must never share a strict AUTH filter with read-only authors.
 * Live requests carry only new wraps: history belongs to the finite sync reads, so each request is bounded by a
 * `since` fixed when this handle is built, which a reconnect reuses to recover what an outage missed.
 */
export class LiveCapabilities extends Subscription {
  readonly #groups: { authors: string[]; auth: string[]; fresh?: boolean; subscription?: Subscription }[];
  readonly #since: number;
  #opening = false;

  constructor(
    private readonly options: {
      pool: RelayPool;
      relays: string[];
      authors: string[];
      auth: string[];
      onAuthRequired: StreamSigners["onAuthRequired"];
      next: (event: NostrEvent) => void;
      error: (cause: unknown) => void;
      recovered?: () => void;
      changed?: () => void;
      /** Authors without finite reconciliation must not reuse an old reconnect `since` as implicit catchup. */
      freshAuthors?: string[];
      /** Unix-ms time source for the `since` bound; the wall clock when omitted. */
      clock?: CommunityClock;
    },
  ) {
    super();
    this.#since = Math.floor((options.clock ?? wallClock)() / 1000) - LIVE_SINCE_SKEW_SECONDS;
    const capable = new Set(options.auth);
    const fresh = new Set(options.freshAuthors);
    const authors = [...new Set(options.authors)];
    this.#groups = [
      { authors: authors.filter((author) => capable.has(author)), auth: options.auth },
      { authors: authors.filter((author) => !capable.has(author)), auth: [] },
    ].flatMap((group) => [
      { ...group, authors: group.authors.filter((author) => !fresh.has(author)), fresh: false },
      { ...group, authors: group.authors.filter((author) => fresh.has(author)), fresh: true },
    ]).filter((group) => group.authors.length > 0);
  }

  /** Whether every requested capability group has ended, rather than just an inaccessible sibling. */
  get allTerminated(): boolean {
    return this.#groups.length > 0 && this.#groups.every((group) => group.subscription?.closed === true);
  }

  /** Whether a local subscription containing this author is open, not proof of relay coverage. */
  listening(author: string): boolean {
    return !this.closed &&
      this.#groups.some((group) =>
        group.authors.includes(author) && group.subscription !== undefined && !group.subscription.closed
      );
  }

  /** Start after the owner has installed this handle, so synchronous emissions can safely tear it down. */
  start(): void {
    this.add(() => this.options.changed?.());
    if (this.closed || !this.#groups.length || !this.options.relays.length) return;
    this.retry();
    let connected = new Set<string>();
    let seen = false;
    this.add(this.options.pool.status$.subscribe({
      next: (statuses) => {
        const next = new Set(this.options.relays.filter((url) => lookupRelayStatus(statuses, url)?.ready));
        const recovered = [...next].some((url) => !connected.has(url));
        connected = next;
        if (seen && recovered) queueMicrotask(() => this.retry());
        seen = true;
        // Initial ready status is also a recovery notification, as in CurrentSync.
        if (recovered) this.options.recovered?.();
      },
      error: this.options.error,
    }));
  }

  /** Retry only ended groups; healthy streams keep their subscriptions and ingress ordering. */
  retry(): void {
    if (this.closed || this.#opening || !this.options.relays.length) return;
    this.#opening = true;
    try {
      for (const group of this.#groups) {
        if (this.closed) break;
        if (group.subscription && !group.subscription.closed) continue;
        const holder = group.subscription = new Subscription();
        this.add(holder);
        // Relay.req resolves factory inputs on every cold interaction, including its own reconnect/AUTH retries.
        // A fixed filter here would accidentally replay the whole outage for a live-only channel.
        const filters = () => [{
          kinds: [GIFT_WRAP_KIND, EPHEMERAL_GIFT_WRAP_KIND],
          authors: group.authors,
          since: group.fresh
            ? Math.floor((this.options.clock ?? wallClock)() / 1000) - LIVE_SINCE_SKEW_SECONDS
            : this.#since,
        }];
        holder.add(
          defer(() =>
            this.options.pool.subscription(this.options.relays, group.fresh ? filters : filters(), {
              waitForAuth: group.auth.filter((author) => group.authors.includes(author)),
              onAuthRequired: this.options.onAuthRequired,
            })
          ).subscribe({
            next: this.options.next,
            error: (cause) => {
              holder.unsubscribe();
              this.options.changed?.();
              this.options.error(cause);
            },
            complete: () => {
              holder.unsubscribe();
              this.options.changed?.();
            },
          }),
        );
      }
    } finally {
      this.#opening = false;
      this.options.changed?.();
    }
  }
}
