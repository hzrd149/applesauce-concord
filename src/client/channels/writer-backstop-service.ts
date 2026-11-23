import { type Observable, Subscription } from "rxjs";
import { refoundAuthority } from "../../helpers/permissions.ts";
import { PERM } from "../../types.ts";
import { controlPairScope } from "../sync/historical.ts";
import { sameMaterialCoordinate } from "../sync/root-coordinate.ts";
import {
  type WriterBackstopAction,
  WriterBackstopCoordinator,
  type WriterBackstopHost,
  type WriterBackstopSnapshot,
} from "./writer-backstop.ts";
import type { WriterDeliveryService } from "./writer-delivery-service.ts";
import type { WriterLedger } from "./writer-ledger.ts";
import type { WriterPolicy } from "./writer-policy.ts";
import type { WriterSnapshots } from "./writer-snapshot.ts";
import type { WriterRuntime, WriterWorkResource } from "./writer-work.ts";

/** Per-channel notifications that move a channel's backstop evidence. */
export interface WriterBackstopEvents {
  /** A capability was adopted: re-judge the channel. */
  readonly adopted$: Observable<string>;
  /** The channel's capabilities were forgotten: drop its last notice. */
  readonly removed$: Observable<string>;
}

/**
 * Inputs and ports a {@link WriterBackstopService} reads live. The backstop judges from the snapshot, confirms by
 * rereading, and repairs through delivery or a ledger edit.
 */
export interface WriterBackstopServiceOptions {
  /** Who acts, committed material, the accepted view and its durability, the authority phase, terminal proof and the
   *  effect gate. */
  readonly runtime: Pick<
    WriterRuntime,
    "self" | "material" | "authority" | "authorityPhase" | "terminalProved" | "assertEffect"
  >;
  readonly policy: Pick<WriterPolicy, "writerPolicy">;
  readonly snapshots: Pick<WriterSnapshots, "writerBackstopSnapshot">;
  /** Rereads a channel's writer evidence before an action runs. */
  readonly reread: { reread(channelId: string, signal: AbortSignal): Promise<WriterBackstopSnapshot | undefined> };
  readonly delivery: Pick<WriterDeliveryService, "redeliverChannelWriters">;
  readonly ledger: Pick<WriterLedger, "mint" | "stop" | "reopen">;
  readonly events: WriterBackstopEvents;
  /** The coordinator's durable attempt storage and error sink. */
  readonly backstop: Pick<WriterBackstopHost, "attempts" | "onError">;
}

/**
 * Repairs a channel's Roles v2 writers when complete current evidence shows them missing or stale (CORD-03 §1): serves
 * writer material, stops a departed writer, mints or reopens, each confirmed by a reread under current authority.
 */
export class WriterBackstopService implements WriterWorkResource {
  private readonly notices = new Map<string, string>();
  private readonly coordinator: WriterBackstopCoordinator;
  private readonly subscriptions = new Subscription();

  /** @param options The live inputs and ports. */
  constructor(private readonly options: WriterBackstopServiceOptions) {
    // A committed removal forgets the channel's capabilities; the notice judged from them goes with them.
    this.subscriptions.add(options.events.removed$.subscribe((id) => this.notices.delete(id)));
    this.subscriptions.add(options.events.adopted$.subscribe((id) => this.notifyWriterBackstop(id)));
    this.coordinator = new WriterBackstopCoordinator({
      snapshot: (id) => this.judgeable() ? options.snapshots.writerBackstopSnapshot(id) : undefined,
      reread: (id, _action, signal) => options.reread.reread(id, signal),
      execute: (id, action, checked, signal) => this.executeWriterBackstop(id, action, checked, signal),
      attempts: options.backstop.attempts,
      onError: options.backstop.onError,
    });
  }

  private judgeable(): boolean {
    const { runtime } = this.options;
    return runtime.authorityPhase.value === "live" && runtime.authority.hydrated && runtime.terminalProved.value;
  }

  /** Stop judging and cancel queued repairs. */
  dispose(): void {
    this.subscriptions.unsubscribe();
    this.coordinator.dispose();
  }

  /** @returns Resolves once in-flight repairs settled. */
  drain(): Promise<void> {
    return this.coordinator.drain();
  }

  /**
   * Re-judge a channel's backstop when its complete evidence changed since the last notice.
   *
   * @param channelId The channel id.
   */
  notifyWriterBackstop(channelId: string): void {
    if (!this.judgeable()) {
      this.notices.delete(channelId);
      return;
    }
    const snapshot = this.options.snapshots.writerBackstopSnapshot(channelId);
    if (!snapshot || !Object.values(snapshot.complete).every(Boolean)) {
      this.notices.delete(channelId);
      return;
    }
    const key = JSON.stringify([
      snapshot.rootAddress,
      snapshot.ledger?.head.hash,
      snapshot.restricted,
      snapshot.complete,
      [...snapshot.members],
      snapshot.deliveries.map((delivery) => delivery.source.rumor.id),
      snapshot.hasWriter,
      snapshot.hasCertifier,
      [...snapshot.closeStops ?? []],
    ]);
    if (key === this.notices.get(channelId)) return;
    this.notices.set(channelId, key);
    this.coordinator.notify(channelId);
  }

  private async executeWriterBackstop(
    channelId: string,
    action: WriterBackstopAction,
    checked: WriterBackstopSnapshot,
    signal: AbortSignal,
  ): Promise<void> {
    const { runtime, ledger } = this.options;
    const material = () => runtime.material.value;
    const pubkey = runtime.self;
    const initial = material();
    const assertCurrent = () => {
      signal.throwIfAborted();
      runtime.assertEffect();
      if (
        runtime.authorityPhase.value !== "live" ||
        !sameMaterialCoordinate(initial, material()) ||
        controlPairScope(material()) !== checked.rootAddress ||
        !this.options.policy.writerPolicy(channelId)?.judgment.isMember(pubkey) ||
        !refoundAuthority(runtime.authority.view$.value.state, PERM.MANAGE_CHANNELS)(pubkey)
      ) {
        throw new Error("writer backstop authority changed");
      }
    };
    assertCurrent();
    if (action.kind === "serve") {
      await this.options.delivery.redeliverChannelWriters(channelId, action.writers, action.managers, assertCurrent);
      return;
    }
    if (action.kind === "stop") {
      await ledger.stop(channelId, action.member, action.from);
      return;
    }
    for (const stop of action.closingStops) {
      assertCurrent();
      await ledger.stop(channelId, stop.member, stop.from);
    }
    assertCurrent();
    if (action.kind === "mint") await ledger.mint(channelId);
    else await ledger.reopen(channelId);
  }
}
