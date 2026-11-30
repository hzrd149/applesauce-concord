import type { AdoptedChannelDelivery, ChannelDeliveryAuthority } from "../../helpers/channel-access.ts";
import { scheduleEnvelopeTimer } from "../storage/envelopes/scheduler.ts";
import { type ChannelAccessSigner, collectChannelDelivery, type ReceivedChannelDelivery } from "./access-delivery.ts";

const MAX_SIGNER_CALLS = 4;
const MAX_DELIVERY_EFFECTS = 8;
const RECEIVE_DEADLINE_MS = 10_000;

/** An accepted delivery must remain on the verified channel/root coordinate across every signer await. */
export type CurrentDeliveryAuthority = (opened: ReceivedChannelDelivery) => ChannelDeliveryAuthority | undefined;

/**
 * Bounded CORD-03 §5 / CORD-06 §1 delivery collection.
 * A timeout or cancellation stops adoption, not an extension/bunker prompt already in flight.
 */
export class WriterDeliveryCollector {
  private readonly lifetime = new AbortController();
  private readonly effects = new Set<Promise<AdoptedChannelDelivery | undefined>>();
  private readonly calls = new Set<Promise<unknown>>();

  constructor(
    private readonly report?: (error: unknown) => void,
    private readonly deadlineMs: number = RECEIVE_DEADLINE_MS,
  ) {}

  /** Resolve only a still-authorized capability. Keep the envelope evidence so the owner can replay later. */
  collect(
    received: ReceivedChannelDelivery,
    signer: ChannelAccessSigner,
    authority: CurrentDeliveryAuthority,
    stillCurrent: () => boolean,
    external?: AbortSignal,
  ): Promise<AdoptedChannelDelivery | undefined> {
    if (this.lifetime.signal.aborted || external?.aborted || !stillCurrent()) return Promise.resolve(undefined);
    if (this.effects.size >= MAX_DELIVERY_EFFECTS || this.calls.size >= MAX_SIGNER_CALLS) {
      this.report?.(new Error("Channel Access signer work is full; delivery remains eligible for replay"));
      return Promise.resolve(undefined);
    }
    const work = this.run(received, signer, authority, stillCurrent, external);
    this.effects.add(work);
    void work.then(() => this.effects.delete(work), () => this.effects.delete(work));
    return work;
  }

  private async run(
    received: ReceivedChannelDelivery,
    signer: ChannelAccessSigner,
    authority: CurrentDeliveryAuthority,
    stillCurrent: () => boolean,
    external?: AbortSignal,
  ): Promise<AdoptedChannelDelivery | undefined> {
    const timeout = new AbortController();
    const cancelExpiry = scheduleEnvelopeTimer(
      () => timeout.abort(new Error("Channel Access signer deadline elapsed")),
      this.deadlineMs,
    );
    const signal = AbortSignal.any([this.lifetime.signal, timeout.signal, ...(external ? [external] : [])]);
    const current = () => !signal.aborted && stillCurrent();
    let exhausted = false;
    const safely = async <T>(operation: () => T | PromiseLike<T>): Promise<T> => {
      if (!current()) throw new Error("Channel Access coordinate no longer current");
      if (this.calls.size >= MAX_SIGNER_CALLS) {
        exhausted = true;
        throw new Error("Channel Access signer limit reached");
      }
      const request = Promise.resolve().then(() => {
        if (!current()) throw new Error("Channel Access coordinate no longer current");
        return operation();
      });
      this.calls.add(request);
      void request.then(() => this.calls.delete(request), () => this.calls.delete(request));
      let abort!: () => void;
      const canceled = new Promise<never>((_, reject) => {
        abort = () => reject(signal.reason);
        if (signal.aborted) abort();
        else signal.addEventListener("abort", abort, { once: true });
      });
      try {
        return await Promise.race([request, canceled]);
      } finally {
        signal.removeEventListener("abort", abort);
      }
    };
    try {
      const adopted = await collectChannelDelivery(received, {
        getPublicKey: () => safely(() => signer.getPublicKey()),
        signEvent: (event) => safely(() => signer.signEvent(event)),
        nip44: {
          encrypt: (key, content) => safely(() => signer.nip44.encrypt(key, content)),
          decrypt: (key, content) => safely(() => signer.nip44.decrypt(key, content)),
        },
      }, (source) => current() && !exhausted ? authority(source) : undefined);
      return current() && !exhausted ? adopted : undefined;
    } catch (error) {
      if (!signal.aborted && !exhausted) this.report?.(error);
      return;
    } finally {
      cancelExpiry();
      if (timeout.signal.aborted || exhausted) {
        this.report?.(timeout.signal.reason ?? new Error("Channel Access signer limit reached"));
      }
    }
  }

  /** Cancel logical adoption immediately, without inventing cancellation support in the external signer. */
  dispose(): void {
    this.lifetime.abort(new Error("Channel Access disposed"));
  }

  /** Wait for cancellable grant decisions. Signer prompts can outlive decisions but are still counted. */
  async drain(): Promise<void> {
    while (this.effects.size) await Promise.allSettled(this.effects);
  }

  /** Physical signer operations not yet reported by their owner. */
  get pendingSignerCalls(): number {
    return this.calls.size;
  }
}
