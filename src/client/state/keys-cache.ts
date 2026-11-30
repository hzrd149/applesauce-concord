import { type ConcordKeys, deriveConcordKeys } from "../../helpers/keys.ts";
import type { CommunityState, JoinMaterial } from "../../types.ts";

/**
 * The single writer of a community's composed transitional key view.
 *
 * This is not the authority projection's `baseKeys + planes`: it omits held private-channel history routes and carries
 * prior Control addresses forward so the facade can still recover original Control seals after a rollover. Its update
 * points are deliberately lagging — startup sync's walked keys, a read-ready live reconcile, an installed material
 * proposal and a private-channel key installation — because sync and the publisher may only see keys once those
 * owners have committed them. Every update goes through {@link advance}.
 */
export class KeysCache {
  #keys: ConcordKeys;

  /** @param material The community's initial material; no channel routes are known yet. */
  constructor(material: JoinMaterial) {
    this.#keys = deriveConcordKeys(material, []);
  }

  /** The keys last committed by {@link advance}. */
  get current(): ConcordKeys {
    return this.#keys;
  }

  /**
   * Roll the key view forward to `material` and `channels`.
   *
   * @param material The committed material to derive from.
   * @param channels The folded channel list whose routes to include.
   * @param options `prior` replaces the current keys as the derivation's reuse hint; `derived` is keys the caller
   *   already derived from exactly this material and channel list, installed as-is.
   * @returns The installed keys.
   */
  advance(
    material: JoinMaterial,
    channels: CommunityState["channels"],
    options: { prior?: ConcordKeys; derived?: ConcordKeys } = {},
  ): ConcordKeys {
    this.#keys = options.derived?.material === material
      ? options.derived
      : deriveConcordKeys(material, channels, options.prior ?? this.#keys);
    return this.#keys;
  }
}
