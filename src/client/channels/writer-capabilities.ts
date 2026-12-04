import { type Observable, Subject } from "rxjs";
import type { ChannelChatReadKey, WriterPostingMaterial } from "../../helpers/channel-chat.ts";

/**
 * The plaintext writer capabilities this member accepted from Access deliveries, per channel and writer epoch: posting
 * material, certifier secrets, decryption-only history read keys, and since when this member has been eligible to
 * post. The community writers fill it; private channels read it. Shared Access evidence is not held here.
 */
export class WriterCapabilityStore {
  readonly #posting = new Map<string, Map<number, WriterPostingMaterial>>();
  readonly #certifiers = new Map<string, Map<number, Uint8Array>>();
  readonly #readHistory = new Map<string, Map<number, ChannelChatReadKey>>();
  readonly #eligibleSince = new Map<string, number>();
  readonly #removed = new Subject<string>();
  readonly #changes = new Subject<string>();
  /** Posting key/certificate arrivals and removal invalidate advisory publication readiness. */
  readonly changes$: Observable<string> = this.#changes.asObservable();
  /** Channels whose capabilities were forgotten; emitted synchronously so derived per-channel caches clear with them. */
  readonly removed$: Observable<string> = this.#removed.asObservable();

  /**
   * @param channelId The channel id.
   * @param epoch The writer epoch.
   * @returns The held posting material for that writer epoch.
   */
  postingMaterial(channelId: string, epoch: number): WriterPostingMaterial | undefined {
    return this.#posting.get(channelId)?.get(epoch);
  }

  /**
   * @param channelId The channel id.
   * @param epoch The writer epoch.
   * @returns Whether posting material for that writer epoch is held.
   */
  holdsPosting(channelId: string, epoch: number): boolean {
    return this.#posting.get(channelId)?.has(epoch) === true;
  }

  /**
   * @param channelId The channel id.
   * @param epoch The writer epoch.
   * @returns The held certifier secret for that writer epoch.
   */
  certifier(channelId: string, epoch: number): Uint8Array | undefined {
    return this.#certifiers.get(channelId)?.get(epoch);
  }

  /**
   * @param channelId The channel id.
   * @param epoch The writer epoch.
   * @returns Whether a certifier secret for that writer epoch is held.
   */
  holdsCertifier(channelId: string, epoch: number): boolean {
    return this.#certifiers.get(channelId)?.has(epoch) === true;
  }

  /**
   * @param channelId The channel id.
   * @returns Previously delivered decryption-only history keys, not candidates for current-key adoption.
   */
  readHistory(channelId: string): ChannelChatReadKey[] {
    return [...(this.#readHistory.get(channelId)?.values() ?? [])];
  }

  /**
   * Hold delivered posting material for a writer epoch.
   *
   * @param channelId The channel id.
   * @param epoch The writer epoch.
   * @param material The posting secret and certificate.
   */
  adoptPosting(channelId: string, epoch: number, material: WriterPostingMaterial): void {
    const held = this.#posting.get(channelId) ?? new Map();
    held.set(epoch, material);
    this.#posting.set(channelId, held);
    this.#changes.next(channelId);
  }

  /**
   * Hold a delivered certifier secret for a writer epoch.
   *
   * @param channelId The channel id.
   * @param epoch The writer epoch.
   * @param secret The certifier secret.
   */
  adoptCertifier(channelId: string, epoch: number, secret: Uint8Array): void {
    const held = this.#certifiers.get(channelId) ?? new Map();
    held.set(epoch, secret);
    this.#certifiers.set(channelId, held);
  }

  /**
   * Hold a delivered decryption-only history key, keyed by its epoch.
   *
   * @param channelId The channel id.
   * @param key The history read key.
   */
  adoptReadHistory(channelId: string, key: ChannelChatReadKey): void {
    const held = this.#readHistory.get(channelId) ?? new Map();
    held.set(key.epoch, key);
    this.#readHistory.set(channelId, held);
  }

  /**
   * @param channelId The channel id.
   * @returns When this member was first seen eligible to post in the channel, if it still is.
   */
  eligibleSince(channelId: string): number | undefined {
    return this.#eligibleSince.get(channelId);
  }

  /**
   * Record whether this member may currently post; the first eligible sighting is kept until eligibility ends.
   *
   * @param channelId The channel id.
   * @param eligible Whether this member is present and may post.
   */
  noteEligibility(channelId: string, eligible: boolean): void {
    if (eligible) {
      if (!this.#eligibleSince.has(channelId)) this.#eligibleSince.set(channelId, Date.now());
    } else this.#eligibleSince.delete(channelId);
  }

  /**
   * Forget plaintext delivery capability on a committed removal, without deleting shared Access evidence.
   *
   * @param channelId The removed channel id.
   */
  removePrivateCapabilities(channelId: string): void {
    this.#posting.delete(channelId);
    this.#certifiers.delete(channelId);
    this.#readHistory.delete(channelId);
    this.#eligibleSince.delete(channelId);
    this.#removed.next(channelId);
    this.#changes.next(channelId);
  }
}
