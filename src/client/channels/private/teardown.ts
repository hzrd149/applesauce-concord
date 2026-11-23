/**
 * The order a private channel's dispose() releases its parts in. `"disposed"` marks where the channel stops admitting
 * work; abort steps come first so no in-flight job can schedule more work against a part that is already released.
 */
export const PRIVATE_CHANNEL_DISPOSE_ORDER = [
  "disposed",
  "lifetime",
  "cancellation",
  "writer-transport",
  "retention-timer",
  "writer-evidence",
  "live-receive",
  "sync-workers",
  "timeline",
  "ephemeral",
  "admissions",
  "access-state",
  "live",
  "extras-sub",
  "authority-sub",
  "lease-sub",
  "retention-bans",
  "extras",
  "rotation",
] as const;

/**
 * One drain pass of a private channel. Passes repeat while tracked jobs remain: a durable read may queue another fold,
 * and a fold may in turn schedule a read.
 */
export const PRIVATE_CHANNEL_DRAIN_ORDER = ["live-receive", "rotation", "jobs", "rotation"] as const;

/** A named slot in {@link PRIVATE_CHANNEL_DISPOSE_ORDER}. */
export type PrivateChannelDisposeStep = typeof PRIVATE_CHANNEL_DISPOSE_ORDER[number];

/** A named slot in {@link PRIVATE_CHANNEL_DRAIN_ORDER}. */
export type PrivateChannelDrainStep = typeof PRIVATE_CHANNEL_DRAIN_ORDER[number];

/**
 * Runs a private channel's disposal and drain in their fixed orders, independent of the order its parts were built
 * in. Each part registers its steps once.
 */
export class PrivateChannelTeardown {
  /** Observes each step as it runs; tests record the order with it. */
  trace?: (phase: "dispose" | "drain", step: PrivateChannelDisposeStep | PrivateChannelDrainStep) => void;
  private readonly disposers = new Map<PrivateChannelDisposeStep, () => void>();
  private readonly drainers = new Map<PrivateChannelDrainStep, () => Promise<unknown>>();

  /**
   * Register what one disposal step does.
   *
   * @param step The step's slot in {@link PRIVATE_CHANNEL_DISPOSE_ORDER}.
   * @param dispose The synchronous release.
   */
  own(step: PrivateChannelDisposeStep, dispose: () => void): void {
    if (this.disposers.has(step)) throw new Error(`private channel teardown ${step} is already registered`);
    this.disposers.set(step, dispose);
  }

  /**
   * Register what one drain step awaits.
   *
   * @param step The step's slot in {@link PRIVATE_CHANNEL_DRAIN_ORDER}.
   * @param drain The awaited settlement.
   */
  drains(step: PrivateChannelDrainStep, drain: () => Promise<unknown>): void {
    if (this.drainers.has(step)) throw new Error(`private channel drain ${step} is already registered`);
    this.drainers.set(step, drain);
  }

  /** Steps in either order that no part has registered. */
  unregistered(): string[] {
    return [
      ...PRIVATE_CHANNEL_DISPOSE_ORDER.filter((step) => !this.disposers.has(step)),
      ...PRIVATE_CHANNEL_DRAIN_ORDER.filter((step) => !this.drainers.has(step)),
    ];
  }

  /** Release every registered part in {@link PRIVATE_CHANNEL_DISPOSE_ORDER}. */
  dispose(): void {
    for (const step of PRIVATE_CHANNEL_DISPOSE_ORDER) {
      const dispose = this.disposers.get(step);
      if (!dispose) continue;
      this.trace?.("dispose", step);
      dispose();
    }
  }

  /**
   * Await drain passes in {@link PRIVATE_CHANNEL_DRAIN_ORDER} until no tracked job remains.
   *
   * @param pending Whether tracked jobs remain after a pass.
   */
  async drain(pending: () => boolean): Promise<void> {
    do {
      for (const step of PRIVATE_CHANNEL_DRAIN_ORDER) {
        const drain = this.drainers.get(step);
        if (!drain) continue;
        this.trace?.("drain", step);
        await drain();
      }
    } while (pending());
  }
}
