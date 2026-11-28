// The client's CORD-05 §6 Direct Invite inbox: the gift wrap receiver, dismissals, the folded `directInvites$` value and
// the automatic application of channel grants to joined communities. Internal: not exported from any barrel.

import { BehaviorSubject, type Observable, type Subscription } from "rxjs";
import type { EventStore } from "applesauce-core";
import { castEvent } from "applesauce-core/casts";
import type { NostrEvent } from "applesauce-core/helpers/event";
import type { RelayPool } from "applesauce-relay";
import type { GiftWrapReceiver, GiftWrapReceiverError } from "applesauce-extra/gift-wrap";
import type { ISigner } from "applesauce-signers";

import { ConcordDirectInvite } from "../../casts/direct-invite.ts";
import { type DirectInviteRumor, readDirectInviteRumor } from "../../helpers/direct-invite.ts";
import type { ChannelKey, JoinMaterial } from "../../types.ts";
import { asValueStream, type ValueStream } from "../runtime/value-stream.ts";
import type { NormalizedConcordStorage } from "../storage/key-value/storage.ts";
import {
  type ConcordDirectInvites,
  type ConcordGiftWrapReceiverOptions,
  createDirectInviteReceiver,
  EMPTY_DIRECT_INVITES,
  loadDismissedInvites,
  saveDismissedInvites,
} from "./direct-invites.ts";
import { ConcordDirectInvitesModel } from "./inbox.ts";
import { bundleMatchesHeld } from "./root-authentication.ts";

/** A joined community, as a Direct Invite's channel grant reaches it. */
export interface DirectInviteCommunity {
  /** The held membership material a grant's bundle must match. */
  readonly material: JoinMaterial;
  /** Commit granted channel keys; resolves `false` when they were not accepted. */
  receiveChannelKeys(keys: ChannelKey[]): Promise<boolean> | boolean;
}

/** What {@link DirectInviteInbox} needs from the client. */
export interface DirectInviteInboxOptions {
  /** The user's signer. */
  signer: ISigner;
  /** The client's pool. */
  pool: RelayPool;
  /** The client's wrap-level store; a shared receiver must use it. */
  eventStore: EventStore;
  /** The client's account storage, holding the dismissed invite ids. */
  storage: NormalizedConcordStorage;
  /** The client's fallback relays. */
  relays: string[];
  /** The client's transport-only extra relays. */
  extraRelays$: Observable<string[]>;
  /** Decrypt arriving invites with the signer. */
  autoUnlock: boolean;
  /** Start the client's own receiver when the inbox starts. */
  watch: boolean;
  /** An app-owned receiver; otherwise the inbox creates and owns one. */
  receiver?: GiftWrapReceiver;
  /** Settings for a receiver the inbox creates. */
  receiverOptions?: ConcordGiftWrapReceiverOptions;
  /** The joined community with this id, if any. */
  community(communityId: string): DirectInviteCommunity | undefined;
}

/** Current failures of the account's Direct Invite inbox. */
export interface DirectInviteInboxStatus {
  /** Dismissals could not be restored. */
  readonly restoreError?: unknown;
  /** The latest dismissal change was not persisted. */
  readonly dismissalError?: unknown;
  /** The current dismissal snapshot has not finished persisting. */
  readonly dismissalPending?: boolean;
  /** Unresolved receiver failures, keyed by envelope and operation for this inbox lifecycle. */
  readonly receiveErrors?: readonly GiftWrapReceiverError[];
  /** More receiver failures occurred than the 128 retained details; remains true until this lifecycle stops. */
  readonly receiveIncomplete?: boolean;
  /** Unresolved grants among the active invites, keyed by invite identity. */
  readonly grantErrors?: readonly {
    readonly inviteId: string;
    readonly communityId: string;
    readonly error: unknown;
  }[];
}

/**
 * Folds the user's gift-wrap inbox into {@link directInvites$} and applies decrypted channel grants to joined
 * communities. Started by each client lifecycle, stopped by `stop()` and disposed with the client.
 */
export class DirectInviteInbox {
  private readonly status = new BehaviorSubject<DirectInviteInboxStatus>({});
  /** Current inbox failures, independently recovered by the matching operation. */
  readonly status$: ValueStream<DirectInviteInboxStatus> = asValueStream(this.status);
  private generation = 0;
  private active = false;
  private dismissalTail: Promise<void> = Promise.resolve();
  private receiver?: GiftWrapReceiver;
  /** Whether {@link receiver} was created by this inbox, which then owns its lifecycle. */
  private readonly ownsReceiver: boolean;
  private receiverErrorsSub?: Subscription;
  /** Dismissed Direct Invite wrap and invite ids, restored on {@link start} and persisted on change. */
  private readonly dismissed = new BehaviorSubject<ReadonlySet<string>>(new Set());
  private readonly state = new BehaviorSubject<ConcordDirectInvites>(EMPTY_DIRECT_INVITES);
  /** The user's Direct Invites, empty until {@link start} and after {@link stop}. */
  readonly directInvites$: ValueStream<ConcordDirectInvites> = asValueStream(this.state);
  private inboxSub?: Subscription;
  /** Direct-invite rumor ids already folded into a community, so a re-emit (the
   *  inbox republishes its full list on every change) doesn't re-merge. */
  private readonly handled = new Set<string>();

  /** Adopts a shared receiver when one is given; creates nothing until the pubkey is known. */
  constructor(private readonly options: DirectInviteInboxOptions) {
    this.receiver = options.receiver;
    this.ownsReceiver = !options.receiver;
  }

  /** The gift wrap receiver Direct Invites are read through, once known. */
  get giftWrapReceiver(): GiftWrapReceiver | undefined {
    return this.receiver;
  }

  /** Refuse a shared receiver that reads another account's inbox. */
  assertAccount(pubkey: string): void {
    if (this.receiver && this.receiver.pubkey !== pubkey) {
      throw new Error("giftWrapReceiver belongs to another account");
    }
  }

  /**
   * Restore dismissals, fold the user's inbox into {@link directInvites$} and, when watching, start the inbox's own
   * receiver. A shared receiver is the app's to start.
   *
   * @param pubkey The signed-in user.
   */
  async start(pubkey: string): Promise<void> {
    this.stop();
    const generation = this.generation;
    this.active = true;
    try {
      await this.dismissalTail;
      if (generation !== this.generation) return;
      const dismissed = await loadDismissedInvites(this.options.storage, pubkey);
      if (generation !== this.generation) return;
      this.dismissed.next(dismissed);
      this.status.next({ ...this.status.value, restoreError: undefined });
    } catch (error) {
      if (generation === this.generation) this.status.next({ ...this.status.value, restoreError: error });
      throw error;
    }
    const receiver = this.ensureReceiver(pubkey);
    this.receiverErrorsSub = receiver.errors$.subscribe((receiveError) => {
      if (generation === this.generation) this.receiveFailed(receiveError);
    });
    this.receiverErrorsSub.add(receiver.receive$.subscribe((result) => {
      if (generation !== this.generation) return;
      if (result.status === "success") {
        this.status.next({
          ...this.status.value,
          receiveErrors: this.status.value.receiveErrors?.filter((failure) => failure.eventId !== result.event.id),
        });
      }
    }));
    const eventStore = this.options.eventStore;
    this.inboxSub = eventStore.model(ConcordDirectInvitesModel, pubkey, this.dismissed).subscribe((inbox) => {
      const cast = (rumor: DirectInviteRumor) => castEvent(rumor, ConcordDirectInvite, eventStore);
      const directInvites: ConcordDirectInvites = {
        pending: inbox.pending,
        invites: inbox.invites.map(cast),
        all: inbox.all.map(cast),
        dismissed: inbox.dismissed,
      };
      this.state.next(directInvites);
      const active = new Set(directInvites.invites.map((invite) => invite.id));
      this.status.next({
        ...this.status.value,
        grantErrors: this.status.value.grantErrors?.filter((failure) => active.has(failure.inviteId)),
        receiveErrors: this.status.value.receiveErrors?.filter((failure) =>
          !failure.eventId || !directInvites.dismissed.has(failure.eventId)
        ),
      });
      for (const invite of directInvites.invites) this.apply(invite);
    });
    if (this.ownsReceiver && this.options.watch) {
      void receiver.start().catch((error) => {
        if (generation === this.generation) {
          this.receiveFailed({ operation: "read", error });
        }
      });
    }
  }

  /** Stop folding, forget handled grants, stop the inbox's own receiver and empty {@link directInvites$}. */
  stop(): void {
    this.active = false;
    this.generation++;
    this.receiverErrorsSub?.unsubscribe();
    this.receiverErrorsSub = undefined;
    this.inboxSub?.unsubscribe();
    this.inboxSub = undefined;
    this.handled.clear();
    if (this.ownsReceiver) this.receiver?.stop();
    this.state.next(EMPTY_DIRECT_INVITES);
    this.status.next({});
  }

  /** Release the inbox's own receiver. */
  dispose(): void {
    this.stop();
    if (this.ownsReceiver) this.receiver?.dispose();
    this.receiverErrorsSub?.unsubscribe();
    this.status.complete();
  }

  /**
   * Decrypt one wrap and return its valid invite, if any.
   *
   * @param pubkey The signed-in user.
   * @param wrap The wrap or its id.
   * @returns The invite, or `undefined` when the wrap is not a valid Direct Invite.
   */
  async unlock(pubkey: string, wrap: NostrEvent | string): Promise<ConcordDirectInvite | undefined> {
    const event = typeof wrap === "string" ? this.options.eventStore.getEvent(wrap) : wrap;
    if (!event) return undefined;
    try {
      await this.ensureReceiver(pubkey).unlock(event);
    } catch (error) {
      // Armada's id-less rumors fail the receiver's rumor check after both layers are open; read those directly.
      const rumor = readDirectInviteRumor(event);
      if (!rumor) throw error;
      return this.cast(rumor);
    }
    return this.cast(readDirectInviteRumor(event));
  }

  /**
   * Decrypt every pending invite, one signer request at a time; wraps that fail stay pending.
   *
   * @param pubkey The signed-in user.
   * @param live Whether the calling lifecycle is still started; a failure after it ended rejects.
   * @returns The newly unlocked invites.
   */
  async readPending(pubkey: string, live: () => boolean): Promise<ConcordDirectInvite[]> {
    const invites: ConcordDirectInvite[] = [];
    const failures: unknown[] = [];
    for (const wrap of this.state.value.pending) {
      try {
        const invite = await this.unlock(pubkey, wrap);
        if (invite) invites.push(invite);
      } catch (error) {
        if (!live()) throw error;
        failures.push(error);
      }
    }
    if (failures.length) throw new AggregateError(failures, "Direct Invites could not be unlocked");
    return invites;
  }

  /**
   * Hide (`dismiss`) or show again (`restore`) an invite, or restore every dismissal without a target.
   *
   * @param pubkey The signed-in user.
   * @param change Whether to dismiss or restore.
   * @param target The wrap, wrap id, invite or invite id.
   */
  async setDismissed(pubkey: string, change: "dismiss" | "restore", target?: string | { id: string }): Promise<void> {
    const generation = this.generation;
    const dismissed = new Set(this.dismissed.value);
    const id = target === undefined ? undefined : typeof target === "string" ? target : target.id;
    if (change === "dismiss") dismissed.add(id!);
    else if (id === undefined) dismissed.clear();
    else dismissed.delete(id);
    this.dismissed.next(dismissed);
    this.status.next({ ...this.status.value, dismissalPending: true });
    const writing = this.dismissalTail.then(async () => {
      if (generation !== this.generation) throw new Error("inbox stopped before dismissal persistence");
      await saveDismissedInvites(this.options.storage, pubkey, dismissed);
    });
    this.dismissalTail = writing.catch(() => {});
    try {
      await writing;
      if (generation === this.generation && this.dismissed.value === dismissed) {
        this.status.next({ ...this.status.value, dismissalError: undefined, dismissalPending: false });
      }
    } catch (error) {
      if (generation === this.generation && this.dismissed.value === dismissed) {
        this.status.next({ ...this.status.value, dismissalError: error, dismissalPending: false });
      }
      throw error;
    }
  }

  /** Apply invites that arrived before their community was joined, once its engine exists. */
  applyPending(): void {
    for (const invite of this.state.value.invites) this.apply(invite);
  }

  private receiveFailed(failure: GiftWrapReceiverError): void {
    if (failure.eventId && this.dismissed.value.has(failure.eventId)) return;
    const held = this.status.value.receiveErrors ?? [];
    const matching = held.some((entry) => entry.eventId === failure.eventId && entry.operation === failure.operation);
    if (!matching && held.length >= 128) {
      this.status.next({ ...this.status.value, receiveIncomplete: true });
      return;
    }
    this.status.next({
      ...this.status.value,
      receiveErrors: [
        ...(this.status.value.receiveErrors ?? []).filter((held) =>
          held.eventId !== failure.eventId || held.operation !== failure.operation
        ),
        failure,
      ],
    });
  }

  /** The Direct Invite receiver, creating the inbox's own on first use. */
  private ensureReceiver(pubkey: string): GiftWrapReceiver {
    if (!this.receiver) {
      const receiver = createDirectInviteReceiver({
        pubkey,
        signer: this.options.signer,
        pool: this.options.pool,
        eventStore: this.options.eventStore,
        relays: this.options.relays,
        extraRelays: this.options.extraRelays$,
        // Off by default so the app decrypts on demand (readPendingDirectInvites). Relay auth is
        // answered with the user's key only when one of the receiver's own reads is refused.
        autoUnlock: this.options.autoUnlock,
        options: this.options.receiverOptions,
      });
      this.receiver = receiver;
    }
    return this.receiver;
  }

  /** Casts a validated Direct Invite rumor with the client's store. */
  private cast(rumor: DirectInviteRumor | undefined): ConcordDirectInvite | undefined {
    if (!rumor) return undefined;
    const invite = castEvent(rumor, ConcordDirectInvite, this.options.eventStore);
    return invite.valid ? invite : undefined;
  }

  /** Fold a decoded Direct Invite's channel keys into the granting community. Only
   *  communities we're already in are touched — a direct invite to a NEW community
   *  is a full-join flow left to the app, not an auto-join here. An invite for a
   *  community we have not joined yet stays unhandled, so {@link applyPending}
   *  applies it once that community's engine exists. */
  private apply(invite: ConcordDirectInvite): void {
    if (!this.active) return;
    const generation = this.generation;
    if (this.handled.has(invite.id) || invite.expired()) return;
    const bundle = invite.bundle;
    if (!bundle) return;
    const community = this.options.community(bundle.community_id);
    if (!community || !bundle.channels?.length) return;
    // CORD-05 §1: a bundle whose base differs from the held one is refused for that Community.
    if (!bundleMatchesHeld(community.material, bundle)) {
      this.handled.add(invite.id);
      return;
    }
    // Do not acknowledge a grant until the material commit stands; failed/retried cleanup can leave it available.
    this.handled.add(invite.id);
    void Promise.resolve().then(() => {
      if (generation !== this.generation) return false;
      return community.receiveChannelKeys(bundle.channels!);
    }).then((accepted) => {
      if (generation !== this.generation) return;
      if (!accepted) this.handled.delete(invite.id);
      else {
        this.status.next({
          ...this.status.value,
          grantErrors: this.status.value.grantErrors?.filter((failure) => failure.inviteId !== invite.id),
        });
      }
    }, (error) => {
      if (generation !== this.generation) return;
      this.handled.delete(invite.id);
      if (!this.state.value.invites.some((active) => active.id === invite.id)) return;
      this.status.next({
        ...this.status.value,
        grantErrors: [
          ...(this.status.value.grantErrors ?? []).filter((failure) => failure.inviteId !== invite.id),
          { inviteId: invite.id, communityId: bundle.community_id, error },
        ],
      });
    });
  }
}
