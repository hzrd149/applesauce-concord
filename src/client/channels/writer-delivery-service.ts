import { errorMessage } from "../../logger.ts";
import type { Debugger } from "applesauce-core";
import type { EventTemplate } from "applesauce-core/helpers/event";
import { getPublicKey } from "../../helpers/crypto-provider.ts";
import type { ISigner } from "applesauce-signers";
import { hexToBytes } from "@noble/hashes/utils.js";
import { EMPTY, merge, type Observable, type Subscription } from "rxjs";
import { type ChannelDelivery, channelDeliveryBlobs } from "../../helpers/channel-access.ts";
import { channelRestrictionRequired } from "../../helpers/channel-permissions.ts";
import { canonicalJson } from "../../helpers/community-list.ts";
import { channelAccessGroupKey, channelGroupKey, writerGroupKey } from "../../helpers/crypto.ts";
import { controlPairScope, type PlaneInfo } from "../../helpers/keys.ts";
import { communityChannelPermissions, refoundAuthority } from "../../helpers/permissions.ts";
import { signWriterCertificate } from "../../helpers/writers.ts";
import { type ChannelKey, type CommunityState, type JoinMaterial, PERM } from "../../types.ts";
import type { ChannelAdministration } from "../administration/channel-administration.ts";
import { requirePublishAck } from "../runtime/required-publish.ts";
import { sameMaterialCoordinate } from "../sync/root-coordinate.ts";
import { buildChannelAccessWraps, openChannelAccess } from "./access-delivery.ts";
import type { ChannelAccessIngest } from "./channel-access-ingest.ts";
import type { PrivateChannelMaterialStage } from "./private-channel-host.ts";
import { writerDeliveryCoverage } from "./writer-backstop.ts";
import { writerPostingAllowed } from "../../helpers/channel-chat.ts";
import type { WriterCapabilityStore } from "./writer-capabilities.ts";
import type { WriterLedger } from "./writer-ledger.ts";
import type { ChannelWriterPolicy, WriterPolicy } from "./writer-policy.ts";
import { channelAccessPlane, type WriterSnapshots } from "./writer-snapshot.ts";
import type { WriterOutbox, WriterRuntime, WriterWork } from "./writer-work.ts";

/**
 * Inputs and ports a {@link WriterDeliveryService} reads live. Delivery judges recipients by policy, snapshot and held
 * capabilities, re-admits retained evidence through the ingest, and edits the writer ledger or rotates a channel when
 * a policy write requires it.
 */
export interface WriterDeliveryServiceOptions {
  /** Existing hydration and Access evidence invalidations for bounded local delivery replay. */
  readonly changes$?: Observable<unknown>;
  /** Who acts, committed material, the accepted view, the authority phase and the effect gate. */
  readonly runtime: Pick<WriterRuntime, "self" | "material" | "authority" | "authorityPhase" | "assertEffect">;
  /** Resolves once the accepted authority view matches `material`. */
  waitForAuthorityView(material: JoinMaterial): Promise<void>;
  /** The writers' shared lifecycle and budget. */
  readonly work: Pick<WriterWork, "disposed" | "sealed" | "track">;
  readonly policy: Pick<WriterPolicy, "writerPolicy">;
  readonly snapshots: Pick<WriterSnapshots, "writerBackstopSnapshot">;
  /** Held posting material and certifiers; removals forget replay proofs. */
  readonly capabilities: Pick<WriterCapabilityStore, "postingMaterial" | "certifier" | "holdsCertifier" | "removed$">;
  /** Retained Access evidence and its re-admission. */
  readonly ingest: Pick<ChannelAccessIngest, "readAccessEvidence" | "applyChannelAccess">;
  /** Writer ledger editions: mint, stop and reopen. */
  readonly ledger: Pick<WriterLedger, "mint" | "stop" | "reopen">;
  readonly channelAdministration: Pick<ChannelAdministration<PrivateChannelMaterialStage>, "rotateChannel">;
  /** Signs and sends deliveries. */
  readonly outbox: WriterOutbox;
  /** Logs background replay failures. */
  readonly log: Debugger;
}

/**
 * Publishes channel access (CORD-03 §5, CORD-06 §1): reconciles read and writer access after policy writes, delivers
 * read keys, re-serves writer and certifier material, and replays this member's own retained writer deliveries.
 */
export class WriterDeliveryService {
  private readonly writerDeliveryReplays = new Map<string, Promise<void>>();
  private readonly writerDeliveryReplayProofs = new Map<string, { scope: string; revision: number }>();
  private readonly removals: Subscription;
  private readonly replays: Subscription;

  /** @param options The live inputs and ports. */
  constructor(private readonly options: WriterDeliveryServiceOptions) {
    // A committed removal forgets the channel's capabilities; the replay proof judged from them goes with them.
    this.removals = options.capabilities.removed$.subscribe((id) => this.writerDeliveryReplayProofs.delete(id));
    this.replays = merge(options.runtime.authority.view$, options.changes$ ?? EMPTY).subscribe(() => {
      for (const channel of this.state.channels) {
        // Replay already owns failure reporting and drainage; do not attach another waiter on every invalidation.
        void this.replayHeldWriterDelivery(channel.channel_id);
      }
    });
  }

  /** Stop forgetting replay proofs on removal. */
  dispose(): void {
    this.removals.unsubscribe();
    this.replays.unsubscribe();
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

  private get signer(): ISigner {
    return this.options.outbox.signer;
  }

  private get publisher(): WriterOutbox["publisher"] {
    return this.options.outbox.publisher;
  }

  private get signers(): WriterOutbox["signers"] {
    return this.options.outbox.signers;
  }

  private get disposed(): boolean {
    return this.options.work.disposed;
  }

  private get sealed(): boolean {
    return this.options.work.sealed;
  }

  private transport(): string[] {
    return this.options.outbox.relays();
  }

  private assertAuthorityEffect(): void {
    this.options.runtime.assertEffect();
  }

  private channelPermissions(channelId: string, member = this.pubkey): bigint | undefined {
    return communityChannelPermissions(this.state, channelId, member);
  }

  private writerPolicy(channelId: string): ChannelWriterPolicy | undefined {
    return this.options.policy.writerPolicy(channelId);
  }

  private track<T>(work: Promise<T>): Promise<T> {
    return this.options.work.track(work);
  }

  /**
   * Replay this member's retained writer and certifier deliveries when its current writer epoch lacks them.
   *
   * @param channelId The channel id.
   * @returns The bounded replay, or nothing when none is needed or allowed.
   */
  replayHeldWriterDelivery(channelId: string): Promise<void> | undefined {
    if (this.disposed || this.sealed || !this.options.runtime.authority.hydrated) return;
    const previous = this.writerDeliveryReplays.get(channelId);
    if (previous) return previous;
    const policy = this.writerPolicy(channelId);
    const active = policy && policy.ledger !== "unavailable" ? policy.ledger?.activeWriter : undefined;
    const branch = this.material;
    if (
      !policy?.judgment.isMember(this.pubkey) || active?.root !== branch.root_epoch ||
      !sameMaterialCoordinate(branch, this.state.material)
    ) return;
    const mayPost = policy.judgment.canSend(this.pubkey, 9) &&
      writerPostingAllowed(policy.ledger, this.pubkey, policy.judgment.nowMs, policy.judgment.departures(this.pubkey));
    const manages = policy.judgment.manages(this.pubkey);
    const heldWriter = this.options.capabilities.postingMaterial(channelId, active.epoch);
    const posting =
      heldWriter && writerGroupKey(heldWriter.secret, hexToBytes(channelId), active.epoch).pk === active.writer
        ? heldWriter
        : undefined;
    const certifier = this.options.capabilities.certifier(channelId, active.epoch);
    const needWriter = (mayPost && !posting?.certificate) || (manages && !posting);
    const needCertifier = manages && (!certifier || getPublicKey(certifier) !== active.certifier);
    if (!needWriter && !needCertifier) return;
    const plane = channelAccessPlane(this.material, channelId);
    const key = channelAccessGroupKey(plane.root, hexToBytes(channelId), plane.rootEpoch);
    const info: PlaneInfo = { type: "channel-access", channelId, epoch: branch.root_epoch, convKey: key.convKey };
    if (this.writerDeliveryReplays.size >= 32) return;
    const job = Promise.resolve().then(async () => {
      let invalidated = false;
      const removals = this.options.capabilities.removed$.subscribe((id) => {
        if (id === channelId) invalidated = true;
      });
      try {
        const scope = canonicalJson([
          controlPairScope(branch),
          active.epoch,
          active.writer,
          active.certifier,
          mayPost,
          manages,
        ]);
        const previous = this.writerDeliveryReplayProofs.get(channelId);
        let revision: number | undefined;
        const current = () =>
          !invalidated && !this.disposed && !this.sealed && this.options.runtime.authority.hydrated &&
          sameMaterialCoordinate(branch, this.material) && sameMaterialCoordinate(branch, this.state.material);
        for await (const page of this.options.ingest.readAccessEvidence(info, key.pk, branch)) {
          if (!current()) return;
          // Strict storage cursors bind all pages to one revision. A changed partition replays every row,
          // including earlier deliveries whose judgment may depend on later retained evidence.
          revision = page.revision;
          const unchanged = previous?.scope === scope && previous.revision === revision &&
            this.writerDeliveryReplayProofs.get(channelId) === previous;
          if (unchanged) continue;
          for (const { wrap } of page.rows) {
            if (!current()) return;
            await this.options.ingest.applyChannelAccess(info, wrap);
          }
        }
        // Only a completed, still-current replay can suppress work on a later pass.
        if (current() && revision !== undefined) this.writerDeliveryReplayProofs.set(channelId, { scope, revision });
      } finally {
        // A removal invalidates even previously skipped pages; leave the next scheduled pass to replay them.
        removals.unsubscribe();
      }
    }).catch((error) => {
      this.options.log("writer delivery replay failed: %s", errorMessage(error));
    }).then(() => undefined).finally(() => {
      this.writerDeliveryReplays.delete(channelId);
    });
    this.writerDeliveryReplays.set(channelId, job);
    this.track(job);
    return job;
  }

  /**
   * After a policy write, deliver, rotate, mint, stop or reopen channel access for the members it changed.
   *
   * @param before The accepted state before the write.
   */
  async reconcileChannelAccess(before: CommunityState): Promise<void> {
    if (this.disposed || this.sealed) return;
    await this.options.waitForAuthorityView(before.material);
    const state = this.state;
    if (
      !state.everyone || this.disposed || this.sealed || !sameMaterialCoordinate(before.material, this.material)
    ) return;
    this.assertAuthorityEffect();
    const manages = refoundAuthority(state, PERM.MANAGE_CHANNELS)(this.pubkey);
    const known = new Set([
      this.pubkey,
      state.material.owner,
      ...state.members,
      ...state.grants.keys(),
      ...before.grants.keys(),
    ]);
    const includes = (snapshot: CommunityState, id: string, member: string, bit: bigint) =>
      ((communityChannelPermissions(snapshot, id, member) ?? 0n) & bit) === bit;
    for (const channel of state.channels) {
      const id = channel.channel_id;
      // Conversion has already rotated and delivered its first private key.
      if (channel.private && !before.channels.some((prior) => prior.channel_id === id && !prior.private)) {
        const current = this.material.channels.find((entry) => entry.id === id);
        if (current) {
          const canRead = [...known].filter((member) => includes(state, id, member, PERM.VIEW_CHANNEL));
          const added = canRead.filter((member) => !includes(before, id, member, PERM.VIEW_CHANNEL));
          const needsFresh = added.some((member) => !includes(state, id, member, PERM.READ_MESSAGE_HISTORY));
          const removed = [...known].filter((member) =>
            includes(before, id, member, PERM.VIEW_CHANNEL) && !canRead.includes(member)
          );
          if (
            (removed.length || (needsFresh && before.channels.some((prior) => prior.channel_id === id))) &&
            manages && canRead.includes(this.pubkey)
          ) {
            await this.options.channelAdministration.rotateChannel(id, { keep: canRead, exclude: removed });
          } else if (added.length) await this.deliverChannelRead(id, current, added);
        }
      }
      if (!manages) continue;
      const scope = state.channelSync?.get(id) ?? id;
      const priorScope = before.channelSync?.get(id) ?? id;
      if (state.suspendedChannelPolicy?.has(id) || state.suspendedChannelPolicy?.has(scope)) continue;
      const restricted = channelRestrictionRequired(
        BigInt(state.everyone.permissions),
        scope,
        state.channelOverwrites?.get(scope) ?? [],
      );
      const wasRestricted = channelRestrictionRequired(
        before.everyone ? BigInt(before.everyone.permissions) : undefined,
        priorScope,
        before.channelOverwrites?.get(priorScope) ?? [],
      );
      const active = state.controlVerification?.writerLedgers?.get(id)?.activeWriter;
      const lost = active
        ? [...known].filter((member) =>
          includes(before, id, member, PERM.VIEW_CHANNEL | PERM.SEND_MESSAGES) &&
          !includes(state, id, member, PERM.VIEW_CHANNEL | PERM.SEND_MESSAGES) &&
          !refoundAuthority(state, PERM.MANAGE_CHANNELS)(member)
        )
        : [];
      if (restricted && (!wasRestricted || lost.length > 1)) await this.options.ledger.mint(id);
      if (restricted && active && lost.length === 1) await this.options.ledger.stop(id, lost[0]);
      if (!restricted && wasRestricted && active) await this.options.ledger.reopen(id);
      if (restricted && active && !lost.length && wasRestricted) {
        const added = [...known].filter((member) =>
          includes(state, id, member, PERM.VIEW_CHANNEL | PERM.SEND_MESSAGES) &&
          !includes(before, id, member, PERM.VIEW_CHANNEL | PERM.SEND_MESSAGES)
        );
        if (added.length) {
          const snapshot = this.options.snapshots.writerBackstopSnapshot(id);
          const coverage = snapshot && writerDeliveryCoverage(snapshot);
          const window = snapshot?.ledger?.windows.find((entry) => entry.epoch === active.epoch);
          const fresh = added.some((member) =>
            window?.stops.has(member) ||
            (snapshot?.members.get(member)?.wasWriter && coverage?.mintComplete && !coverage.mintWriters.has(member))
          );
          if (fresh || !this.options.capabilities.holdsCertifier(id, active.epoch)) await this.options.ledger.mint(id);
          else await this.redeliverChannelWriters(id, added);
        }
      }
    }
  }

  /**
   * Deliver a channel read key (and held history keys to members who may read history) on its Access plane.
   *
   * @param channelId The channel id.
   * @param key The channel key to deliver.
   * @param members The candidate recipients; only entitled ones receive it.
   * @param check Re-checked before each publication.
   */
  async deliverChannelRead(
    channelId: string,
    key: ChannelKey,
    members: readonly string[],
    check?: () => void,
    operation?: import("../runtime/write-operation.ts").WriteOperation,
  ): Promise<void> {
    operation?.check();
    check?.();
    if (!this.signer.nip44 || members.length === 0) return;
    this.assertAuthorityEffect();
    const signer = {
      getPublicKey: () => this.signer.getPublicKey(),
      signEvent: (draft: EventTemplate) => this.signer.signEvent(draft),
      nip44: this.signer.nip44,
    };
    const plane = channelAccessPlane(this.material, channelId);
    const branch = this.material;
    const isEntitled = (member: string, bit: bigint) =>
      ((this.channelPermissions(channelId, member) ?? 0n) & bit) === bit;
    const membersToRead = members.filter((member) =>
      member !== this.pubkey &&
      isEntitled(member, PERM.VIEW_CHANNEL | PERM.READ_MESSAGE_HISTORY)
    );
    if (!membersToRead.length || !isEntitled(this.pubkey, PERM.VIEW_CHANNEL)) return;
    const timestamp = Math.floor(Date.now() / 1000);
    const building = buildChannelAccessWraps({
      plane,
      epoch: key.epoch,
      material: { kind: "read", secret: hexToBytes(key.key) },
      recipients: membersToRead,
      createdAt: timestamp,
    }, signer);
    const wraps = [...await (operation ? operation.wait(building) : building)];
    const history = membersToRead.filter((member) => isEntitled(member, PERM.READ_MESSAGE_HISTORY));
    if (history.length) {
      for (const old of key.held ?? []) {
        const read = channelGroupKey(hexToBytes(old.key), hexToBytes(channelId), old.epoch);
        const buildingHistory = buildChannelAccessWraps({
          plane,
          epoch: old.epoch,
          material: { kind: "history", address: read.pk, convKey: read.convKey },
          recipients: history,
          createdAt: timestamp,
        }, signer);
        wraps.push(...await (operation ? operation.wait(buildingHistory) : buildingHistory));
      }
    }
    this.signers.register([channelAccessGroupKey(plane.root, hexToBytes(channelId), plane.rootEpoch)]);
    const assertDeliveryCurrent = () => {
      operation?.check();
      check?.();
      this.assertAuthorityEffect();
      if (
        this.material !== branch || !isEntitled(this.pubkey, PERM.VIEW_CHANNEL) ||
        membersToRead.some((member) => !isEntitled(member, PERM.VIEW_CHANNEL)) ||
        history.some((member) => !isEntitled(member, PERM.READ_MESSAGE_HISTORY))
      ) {
        throw new Error("channel delivery entitlement changed");
      }
    };
    for (const wrap of wraps) {
      requirePublishAck(
        "channel read access",
        await this.publisher.sendUnchanged(this.transport(), wrap, assertDeliveryCurrent, undefined, operation),
      );
    }
  }

  /**
   * Re-serve the active writer epoch's posting material to `members` and its certifier to `managers`.
   *
   * @param channelId The channel id.
   * @param members Posting recipients.
   * @param managers Certifier recipients.
   * @param check Re-checked before each publication.
   */
  async redeliverChannelWriters(
    channelId: string,
    members: readonly string[],
    managers: readonly string[] = [],
    check?: () => void,
  ): Promise<void> {
    this.assertAuthorityEffect();
    const ledger = this.state.controlVerification?.writerLedgers?.get(channelId);
    const active = ledger?.activeWriter;
    if (!active || active.root !== this.material.root_epoch || !this.signer.nip44) return;
    const secret = this.options.capabilities.postingMaterial(channelId, active.epoch)?.secret;
    const certifier = this.options.capabilities.certifier(channelId, active.epoch);
    if (!secret || !certifier) return;
    if (
      writerGroupKey(secret, hexToBytes(channelId), active.epoch).pk !== active.writer ||
      getPublicKey(certifier) !== active.certifier
    ) return;
    const plane = channelAccessPlane(this.material, channelId);
    const branch = this.material;
    const key = channelAccessGroupKey(plane.root, hexToBytes(channelId), plane.rootEpoch);
    const assertCurrent = () => {
      this.assertAuthorityEffect();
      check?.();
      const state = this.state;
      const policy = this.writerPolicy(channelId);
      if (
        !sameMaterialCoordinate(this.material, branch) ||
        state.controlVerification?.writerLedgers?.get(channelId)?.head.hash !== ledger.head.hash ||
        !policy?.judgment.isMember(this.pubkey) || !policy.judgment.manages(this.pubkey)
      ) throw new Error("writer delivery authority changed");
    };
    assertCurrent();
    const certificates = new Map(members.map((member) => [
      member,
      signWriterCertificate(this.communityId, channelId, active.epoch, member, certifier),
    ]));
    const signer = {
      getPublicKey: () => this.signer.getPublicKey(),
      signEvent: (draft: EventTemplate) => this.signer.signEvent(draft),
      nip44: this.signer.nip44,
    };
    const wraps = [
      ...await buildChannelAccessWraps({
        plane,
        epoch: active.epoch,
        writer: active.writer,
        material: { kind: "writer", secret },
        recipients: [...new Set([...members, ...managers])],
        certificates,
        createdAt: Math.floor(Date.now() / 1000),
      }, signer),
    ];
    if (managers.length && active.certifier) {
      wraps.push(
        ...await buildChannelAccessWraps({
          plane,
          epoch: active.epoch,
          writer: active.certifier,
          material: { kind: "certifier", secret: certifier },
          recipients: managers,
          createdAt: Math.floor(Date.now() / 1000),
        }, signer),
      );
    }
    assertCurrent();
    this.signers.register([key]);
    for (const wrap of wraps) {
      assertCurrent();
      const delivery = openChannelAccess(wrap, plane)?.delivery;
      if (!delivery) throw new Error("invalid writer redelivery");
      requirePublishAck(
        "channel writer delivery",
        await this.publisher.sendUnchanged(this.transport(), wrap, () => {
          assertCurrent();
          this.assertWriterDeliveryRecipients(
            channelId,
            [...new Set([...members, ...managers])].filter((member) => channelDeliveryBlobs(delivery, member).length),
            delivery,
          );
        }),
      );
    }
  }

  private assertWriterDeliveryRecipients(
    channelId: string,
    recipients: readonly string[],
    delivery: ChannelDelivery,
  ): void {
    const policy = this.writerPolicy(channelId);
    if (
      delivery.source.author !== this.pubkey || !policy || policy.ledger === "unavailable" ||
      (delivery.kind !== "writer" && delivery.kind !== "certifier") || recipients.length !== delivery.blobs.length ||
      recipients.some((member) => {
        if (!policy.judgment.isMember(member)) return true;
        if (delivery.kind === "certifier" || !delivery.certificates.has(member)) {
          return !policy.judgment.manages(member);
        }
        return !policy.judgment.canSend(member, 9) ||
          !writerPostingAllowed(policy.ledger, member, policy.judgment.nowMs, policy.judgment.departures(member));
      })
    ) throw new Error("writer delivery entitlement changed");
  }
}
