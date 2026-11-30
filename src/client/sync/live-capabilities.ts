import type { NostrEvent } from "applesauce-core/helpers/event";
import type { RelayPool } from "applesauce-relay";
import { defer, Subscription } from "rxjs";
import { EPHEMERAL_GIFT_WRAP_KIND, GIFT_WRAP_KIND } from "../../helpers/gift-wrap.ts";
import { lookupRelayStatus, type StreamSigners } from "../runtime/auth.ts";

/** Two independent live requests: signable authors must never share a strict AUTH filter with read-only authors. */
export class LiveCapabilities extends Subscription {
  readonly #groups: { authors: string[]; auth: string[]; subscription?: Subscription }[];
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
    },
  ) {
    super();
    const capable = new Set(options.auth);
    const authors = [...new Set(options.authors)];
    this.#groups = [
      { authors: authors.filter((author) => capable.has(author)), auth: options.auth },
      { authors: authors.filter((author) => !capable.has(author)), auth: [] },
    ].filter((group) => group.authors.length > 0);
  }

  /** Whether every requested capability group has ended, rather than just an inaccessible sibling. */
  get allTerminated(): boolean {
    return this.#groups.length > 0 && this.#groups.every((group) => group.subscription?.closed === true);
  }

  /** Start after the owner has installed this handle, so synchronous emissions can safely tear it down. */
  start(): void {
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
        holder.add(
          defer(() =>
            this.options.pool.subscription(this.options.relays, [{
              kinds: [GIFT_WRAP_KIND, EPHEMERAL_GIFT_WRAP_KIND],
              authors: group.authors,
            }], {
              waitForAuth: group.auth.filter((author) => group.authors.includes(author)),
              onAuthRequired: this.options.onAuthRequired,
            })
          ).subscribe({
            next: this.options.next,
            error: (cause) => {
              holder.unsubscribe();
              this.options.error(cause);
            },
            complete: () => holder.unsubscribe(),
          }),
        );
      }
    } finally {
      this.#opening = false;
    }
  }
}
