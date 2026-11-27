import type { NostrEvent } from "applesauce-core/helpers/event";
import type { ISigner } from "applesauce-signers";
import type { JoinMaterial } from "../../types.ts";
import type { StreamSigners } from "../runtime/auth.ts";
import type { CommunityRuntime } from "../runtime/community-runtime.ts";
import type { Publisher } from "../runtime/publisher.ts";
import type { ValueStream } from "../runtime/value-stream.ts";
import type { EnvelopeRelay } from "../storage/envelopes/database.ts";
import type { ConcordCommunityView } from "../state/authority.ts";
import { coordinateSignal } from "../sync/coordinate-signal.ts";

/**
 * The community facts writer parts read: who acts, the lifecycle, committed material, the accepted authority view and
 * its local durability, the authority phase, terminal proof, and the effect gates. Each part takes the `Pick` it needs.
 */
export type WriterRuntime =
  & Pick<
    CommunityRuntime,
    | "self"
    | "lifecycle"
    | "material"
    | "authorityPhase"
    | "terminalProved"
    | "ready"
    | "assertActive"
    | "assertEffect"
  >
  & {
    /** The accepted authority, read only through its value stream, plus whether it is locally durable. */
    readonly authority: {
      readonly view$: ValueStream<Pick<ConcordCommunityView, "state">>;
      readonly hydrated: boolean;
    };
  };

/** Signs Access deliveries and sends them unchanged over the community transport. */
export interface WriterOutbox {
  /** Builds and signs deliveries; without NIP-44 nothing is delivered. */
  readonly signer: ISigner;
  readonly publisher: Pick<Publisher, "sendUnchanged">;
  /** Registers Access plane signers so relays' AUTH for those planes can be answered. */
  readonly signers: Pick<StreamSigners, "register">;
  /** The community transport relays. */
  relays(): string[];
}

/** Signs and sends writer deliveries, then echoes each acknowledged wrap into local retention. */
export interface WriterLedgerOutbox extends WriterOutbox {
  /** Retain a published delivery as if received from the relays that acknowledged it. */
  echo(wrap: NostrEvent, relays: EnvelopeRelay[]): Promise<void>;
}

/** A writer part's teardown, run by {@link WriterWork.dispose} and awaited by {@link WriterWork.drain}. */
export interface WriterWorkResource {
  dispose(): void;
  drain?(): Promise<void>;
}

/**
 * The tracked background work every community writer part shares: one cancellation, one in-flight budget, and one
 * drain, so the community disposes and drains the writers as a single service.
 */
export class WriterWork {
  readonly #pending = new Set<Promise<unknown>>();
  readonly #cancelled = new AbortController();
  readonly #owned: WriterWorkResource[] = [];

  /**
   * @param runtime The community lifecycle (sealing closes new writer work, disposal also cancels it) and the installed
   *   material (work planned at one root coordinate stops when it changes).
   */
  constructor(private readonly runtime: Pick<CommunityRuntime, "lifecycle" | "material">) {}

  /**
   * Dispose `resource` with this work, after cancelling, in the order resources were owned.
   *
   * @param resource The part's teardown.
   */
  own(resource: WriterWorkResource): void {
    this.#owned.push(resource);
  }

  /** Aborted when the writers are disposed. */
  get signal(): AbortSignal {
    return this.#cancelled.signal;
  }

  /** Whether the writers or the community were disposed. */
  get disposed(): boolean {
    return this.#cancelled.signal.aborted || this.runtime.lifecycle.disposed;
  }

  /** Whether the community was sealed by a verified dissolution. */
  get sealed(): boolean {
    return this.runtime.lifecycle.sealed;
  }

  /** How many tracked jobs are still in flight. */
  get size(): number {
    return this.#pending.size;
  }

  /**
   * Track `work` until it settles, so {@link drain} awaits it.
   *
   * @param work The background work.
   * @returns `work` itself.
   */
  track<T>(work: Promise<T>): Promise<T> {
    this.#pending.add(work);
    const finish = () => this.#pending.delete(work);
    void work.then(finish, finish);
    return work;
  }

  /**
   * Aborted when `material`'s root coordinate is lost, on dispose (the community disposes writers when it seals), or
   * with `scope`, which ends the watch.
   *
   * @param material The material the work was planned at.
   * @param scope Ends the watch.
   * @returns The coordinate-scoped signal.
   */
  coordinateSignal(material: JoinMaterial, scope: AbortSignal): AbortSignal {
    return coordinateSignal(this.runtime.material, material, AbortSignal.any([scope, this.#cancelled.signal]));
  }

  /** Cancel coordinate-scoped work, then dispose every owned part in order. */
  dispose(): void {
    this.#cancelled.abort();
    for (const resource of this.#owned) resource.dispose();
  }

  /** Resolves once every owned part has drained and every tracked job, including jobs tracked meanwhile, settled. */
  async drain(): Promise<void> {
    await Promise.all(this.#owned.map((resource) => resource.drain?.()));
    while (this.#pending.size) await Promise.allSettled(this.#pending);
  }
}
