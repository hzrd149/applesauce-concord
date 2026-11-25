import type { NostrEvent } from "applesauce-core/helpers/event";
import { hexToBytes } from "@noble/hashes/utils.js";
import { filter, firstValueFrom, fromEvent, map, merge, type Observable, takeUntil, timeout } from "rxjs";
import { hasChannelKey } from "../../helpers/community.ts";
import { writersLocator } from "../../helpers/crypto.ts";
import type { ConcordKeys } from "../../helpers/keys.ts";
import { refoundAuthority } from "../../helpers/permissions.ts";
import { type CommunityState, type JoinMaterial, PERM, VSK } from "../../types.ts";
import type { ControlEditionWriter } from "../administration/edition-writer.ts";
import { requirePublishAck } from "../runtime/required-publish.ts";
import type { MembershipProjections } from "../state/membership-projections.ts";
import type { EnvelopeRelay } from "../storage/envelopes/database.ts";
import type { ConcordEnvelopePartition } from "../storage/envelopes/store.ts";
import { sameMaterialCoordinate } from "../sync/root-coordinate.ts";
import type { WriterBackstopSnapshot } from "./writer-backstop.ts";
import { WriterLedgerEffects, type WriterLedgerEffectSnapshot } from "./writer-ledger-effects.ts";
import { channelAccessPlane, type WriterSnapshots } from "./writer-snapshot.ts";
import type { WriterOutbox, WriterRuntime, WriterWork, WriterWorkResource } from "./writer-work.ts";
import { channelPartition, CHANNELS_PARTITION } from "../storage/envelopes/partitions.ts";

/** Signs and sends writer deliveries, then echoes each acknowledged wrap into local retention. */
export interface WriterLedgerOutbox extends WriterOutbox {
  /** Retain a published delivery as if received from the relays that acknowledged it. */
  echo(wrap: NostrEvent, relays: EnvelopeRelay[]): Promise<void>;
}

/**
 * Inputs and ports a {@link WriterLedger} reads live. A ledger edit is judged from the backstop snapshot, confirmed by
 * an authority reread, checkpointed in the channel's partition, published as a Control edition, and delivered.
 */
export interface WriterLedgerOptions {
  /** Who acts, committed material, the accepted view and its durability, the authority phase, terminal proof, and
   *  startup readiness. */
  readonly runtime: Pick<
    WriterRuntime,
    "self" | "material" | "authority" | "authorityPhase" | "terminalProved" | "ready"
  >;
  /** The current composed keys. */
  keys(): ConcordKeys;
  /** Whether the successor's memberlist settled, re-checked on each membership change. */
  readonly membership: Pick<MembershipProjections, "view$">;
  /** Re-checks rollover readiness whenever sync phase, authority readiness or coverage moves. */
  readonly changes$: Observable<unknown>;
  /** The writers' shared lifecycle, budget and cancellation. */
  readonly work: Pick<WriterWork, "disposed" | "sealed" | "size" | "track" | "coordinateSignal">;
  readonly snapshots: Pick<WriterSnapshots, "writerBackstopSnapshot">;
  /** Rereads a channel's writer evidence before an edit is confirmed. */
  readonly reread: { reread(channelId: string, signal: AbortSignal): Promise<WriterBackstopSnapshot | undefined> };
  readonly editions: Pick<ControlEditionWriter, "publishEdition">;
  readonly outbox: WriterLedgerOutbox;
  /** Opens a storage partition: the channel's own for a private channel, `channels` otherwise. */
  partition(name: string): Promise<ConcordEnvelopePartition>;
}

/** Edits channels' Roles v2 writer ledgers (CORD-03 §1): mint, stop, reopen, and the root writer rollover. */
export class WriterLedger implements WriterWorkResource {
  private readonly effects: WriterLedgerEffects;

  /** @param options The live inputs and ports. */
  constructor(private readonly options: WriterLedgerOptions) {
    const { outbox } = options;
    this.effects = new WriterLedgerEffects({
      communityId: this.communityId,
      actor: this.pubkey,
      signer: () =>
        outbox.signer.nip44
          ? {
            getPublicKey: () => outbox.signer.getPublicKey(),
            signEvent: (draft) => outbox.signer.signEvent(draft),
            nip44: outbox.signer.nip44,
          }
          : undefined,
      ready: () => options.runtime.ready(),
      snapshot: (id) => this.writerLedgerSnapshot(id),
      heldPostTimes: (id, now, signal) => this.heldPostTimes(id, now, signal),
      confirm: async (id, expected, signal) => {
        const checked = await options.reread.reread(id, signal);
        return !!checked && checked.rootAddress === expected.coordinate &&
          checked.ledger?.head.hash === expected.ledger?.head.hash &&
          Object.values(checked.complete).every(Boolean);
      },
      loadCheckpoint: async (id) => (await this.writerCheckpoint(id)).checkpoint<string>(`writer-mint:${id}`),
      saveCheckpoint: async (id, sealed, check, expected) => {
        const handle = await this.writerCheckpoint(id);
        check();
        await handle.setCheckpoint(`writer-mint:${id}`, sealed, {
          compare: {
            expected,
            stillCurrent: () => {
              check();
              return true;
            },
          },
        });
        check();
      },
      publishEdition: (id, content, stage, expectedHead, check) =>
        options.editions.publishEdition(VSK.WRITERS, writersLocator(hexToBytes(this.communityId), id), content, stage, {
          expectedHead,
          check,
        }),
      registerAccess: (access) => outbox.signers.register([access]),
      publishDelivery: async (wrap, check) => {
        const result = await outbox.publisher.sendUnchanged(outbox.relays(), wrap, check);
        requirePublishAck("channel writer delivery", result);
        await outbox.echo(
          wrap,
          result.filter(({ ok }) => ok).map(({ from }) => ({ url: from, type: "published" })),
        );
      },
    });
  }

  private get material(): JoinMaterial {
    return this.options.runtime.material.value;
  }

  private get state(): CommunityState {
    return this.options.runtime.authority.view$.value.state;
  }

  private get communityId(): string {
    return this.material.community_id;
  }

  private get pubkey(): string {
    return this.options.runtime.self;
  }

  private get disposed(): boolean {
    return this.options.work.disposed;
  }

  private get sealed(): boolean {
    return this.options.work.sealed;
  }

  /** Cancel ledger edits. */
  dispose(): void {
    this.effects.dispose();
  }

  /** @returns Resolves once in-flight ledger edits settled. */
  drain(): Promise<void> {
    return this.effects.drain();
  }

  /**
   * @param channelId The channel id.
   * @returns Resolves once a fresh writer epoch was minted.
   */
  mint(channelId: string): Promise<void> {
    return this.effects.mint(channelId);
  }

  /**
   * @param channelId The channel id.
   * @param member The writer to stop.
   * @param from When the stop takes effect.
   * @returns Resolves once the stop was published.
   */
  stop(channelId: string, member: string, from?: number): Promise<void> {
    return this.effects.stop(channelId, member, from);
  }

  /**
   * @param channelId The channel id.
   * @returns Resolves once the channel's writer ledger was reopened.
   */
  reopen(channelId: string): Promise<void> {
    return this.effects.reopen(channelId);
  }

  /**
   * Finish a required writer rotation when adoption of the new root has completed.
   *
   * @param channelId The channel id.
   * @param assertCurrent Throws once the rollover's Refounding is no longer current.
   * @returns Resolves once the rollover settled.
   */
  finishRootWriter(channelId: string, assertCurrent: () => void): Promise<void> {
    if (this.disposed || this.sealed || this.options.work.size >= 256) {
      return Promise.reject(new Error("Writer rollover is closed or busy"));
    }
    return this.options.work.track(this.finishRootWriterWhenReady(channelId, assertCurrent));
  }

  private async finishRootWriterWhenReady(channelId: string, assertCurrent: () => void): Promise<void> {
    const { runtime } = this.options;
    const initial = this.material;
    const read = () => this.state.controlVerification?.writerLedgers?.get(channelId)?.activeWriter;
    let stored = await (await this.writerCheckpoint(channelId)).checkpoint<string>(`writer-mint:${channelId}`);
    if (sameMaterialCoordinate(initial, this.material) && read()?.root === initial.root_epoch && !stored) {
      assertCurrent();
      return;
    }
    // Installing the successor is separate from settling its local Control and Guestbook projections.
    // A pending mint can be retried, but neither a partial successor projection nor predecessor coverage
    // can supply its recipient inventory.
    const ready = () => {
      if (
        this.disposed || this.sealed || runtime.authorityPhase.value !== "live" || !runtime.authority.hydrated ||
        !runtime.terminalProved.value || !sameMaterialCoordinate(initial, this.material)
      ) return false;
      assertCurrent();
      const snapshot = this.writerLedgerSnapshot(channelId);
      return snapshot?.manages && snapshot.membershipComplete;
    };
    if (!ready()) {
      const scope = new AbortController();
      const signal = this.options.work.coordinateSignal(initial, scope.signal);
      try {
        signal.throwIfAborted();
        const settled = await firstValueFrom(
          merge(
            runtime.authority.view$,
            this.options.membership.view$,
            this.options.changes$,
          ).pipe(
            map(() => ready()),
            filter(Boolean),
            takeUntil(fromEvent(signal, "abort")),
            timeout({
              first: 5_000,
              with: () => {
                throw new Error(
                  "Current Channel management and a complete memberlist are required for writer rollover",
                );
              },
            }),
          ),
          { defaultValue: false },
        );
        if (!settled) throw new Error("Writer rollover authority was cancelled");
      } finally {
        scope.abort();
      }
    }
    stored = await (await this.writerCheckpoint(channelId)).checkpoint<string>(`writer-mint:${channelId}`);
    assertCurrent();
    if (read()?.root !== this.material.root_epoch || stored) await this.mint(channelId);
  }

  private writerCheckpoint(channelId: string): Promise<ConcordEnvelopePartition> {
    const privateChannel = this.state.channels.find(({ channel_id }) => channel_id === channelId)?.private;
    return this.options.partition(privateChannel ? channelPartition(channelId) : CHANNELS_PARTITION);
  }

  private writerLedgerSnapshot(channelId: string): WriterLedgerEffectSnapshot | undefined {
    const state = this.state;
    const snapshot = this.options.snapshots.writerBackstopSnapshot(channelId);
    if (!snapshot || !sameMaterialCoordinate(state.material, this.material)) return;
    return {
      coordinate: snapshot.rootAddress,
      controlAddress: this.options.keys().control.pk,
      plane: channelAccessPlane(this.material, channelId),
      ledger: snapshot.ledger,
      membershipComplete: snapshot.complete.memberlist,
      members: [...snapshot.members].flatMap(([pubkey, member]) =>
        member.present && !member.banned ? [{ pubkey, posts: member.poster, manages: member.manager }] : []
      ),
      manages: refoundAuthority(state, PERM.MANAGE_CHANNELS)(this.pubkey),
      canStop: (target) => refoundAuthority(state, PERM.MANAGE_CHANNELS, target)(this.pubkey),
      closingStops: snapshot.closeStops,
    };
  }

  private async heldPostTimes(channelId: string, nowMs: number, signal: AbortSignal): Promise<number[]> {
    const times: number[] = [];
    for (const name of [CHANNELS_PARTITION, channelPartition(channelId)]) {
      signal.throwIfAborted();
      if (name !== CHANNELS_PARTITION && !hasChannelKey(this.material, channelId)) continue;
      const handle = await this.options.partition(name);
      let cursor: string | undefined;
      for (let page = 0; page < 20; page++) {
        const result = await handle.envelopes({ minMs: nowMs }, { cursor, limit: 64 }, { channelId }, { signal });
        for (const row of result.rows) {
          if ([9, 11, 1111, 3302].includes(row.rumor.kind)) times.push(row.ms);
        }
        cursor = result.cursor;
        if (!cursor) break;
      }
      if (cursor) throw new Error("held post-time evidence exceeds its bound");
    }
    return times;
  }
}
