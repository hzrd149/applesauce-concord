import type { Observable, Subscription } from "rxjs";
import type { ChannelKey, CommunityState, JoinMaterial, VerifiedControlHead } from "../../../types.ts";

/** What a {@link PrivateEraRetention} reads and commits through. */
export interface PrivateEraRetentionOptions {
  /** Channel ids whose keys were held in the restored material. */
  readonly restored: Iterable<string>;
  /** Accepted Control, authority phase or held material moved. */
  readonly changes$: Observable<unknown>;
  /** The accepted Control state. */
  state(): CommunityState;
  /** The committed material. */
  material(): JoinMaterial;
  /** Whether accepted authority is live (settled, not pending). */
  live(): boolean;
  /** Whether the owner still admits capability changes. */
  active(): boolean;
  /** Commit the conversion of `original` under the accepted public `head`; settles whether or not it applied. */
  convert(id: string, head: VerifiedControlHead, original: ChannelKey): Promise<unknown>;
}

/**
 * CORD-03 §2: a Private->Public edition makes a reader that held the Channel private drop its key, while the private
 * history stays readable to whoever held its keys. Watches accepted Control, authority phase and held material, so a
 * conversion folded while authority was pending, or one whose attempt failed or was superseded, is retried once accepted
 * authority is live.
 *
 * A held key counts as a private era only once its channel was seen private, since a Public->Private rotation can
 * deliver a key before its sealed edition folds. A key restored with the material is trusted as private-era for the
 * first live pass only (and any retry of the attempt that pass started), the same window media access used to give it.
 * A conversion from a restored key that fails without new evidence is therefore not retried until the next restart.
 */
export class PrivateEraRetention {
  readonly #options: PrivateEraRetentionOptions;
  readonly #eras = new Set<string>();
  readonly #restored: Set<string>;
  /** channelId -> in-flight attempt; `dirty` once any pass ran while it held the slot. */
  readonly #attempts = new Map<string, { dirty: boolean }>();
  readonly #changes: Subscription;

  /** @param options The accepted evidence this follows and the commit it drives. */
  constructor(options: PrivateEraRetentionOptions) {
    this.#options = options;
    this.#restored = new Set(options.restored);
    this.#changes = options.changes$.subscribe(() => this.#sweep());
  }

  /** Whether a conversion of `id` is in flight. */
  converting(id: string): boolean {
    return this.#attempts.has(id);
  }

  /** Stop following evidence; in-flight attempts settle on their own. */
  dispose(): void {
    this.#changes.unsubscribe();
  }

  /** `carry` keeps an attempt's own eligibility for its retry, even when it came from a consumed restored seed. */
  #sweep(carry?: string): void {
    const { active, live, material, state: current } = this.#options;
    if (!active()) return;
    const state = current();
    const held = new Set(material().channels.map(({ id }) => id));
    for (const id of this.#eras) if (!held.has(id)) this.#eras.delete(id);
    for (const id of this.#restored) if (!held.has(id)) this.#restored.delete(id);
    const isLive = live();
    for (const channel of state.channels) {
      const id = channel.channel_id;
      if (!held.has(id) || channel.deleted) continue;
      if (channel.private) {
        this.#eras.add(id);
        this.#restored.delete(id);
        continue;
      }
      if (!state.everyone) continue;
      if (!this.#eras.has(id) && !this.#restored.has(id) && id !== carry) continue;
      if (isLive) this.#restored.delete(id);
      else if (id === carry) this.#restored.add(id);
      this.#attempt(id, state, isLive);
    }
  }

  #attempt(id: string, state: CommunityState, live: boolean): void {
    const running = this.#attempts.get(id);
    if (running) {
      running.dirty = true;
      return;
    }
    const head = state.controlVerification?.heads.get(id);
    const original = this.#options.material().channels.find((key) => key.id === id);
    if (!live || !head || !original) return;
    const attempt = { dirty: false };
    this.#attempts.set(id, attempt);
    void this.#options.convert(id, head, original).catch(() => {}).finally(() => {
      this.#attempts.delete(id);
      // Phase, Control or material moved while this attempt held the slot: re-evaluate on the latest evidence.
      if (attempt.dirty) this.#sweep(id);
    });
  }
}
