import { errorMessage } from "../../logger.ts";
import type { Debugger } from "applesauce-core";
import type { NostrEvent } from "applesauce-core/helpers/event";
import type { ISigner } from "applesauce-signers";
import { bytesToHex, hexToBytes } from "@noble/hashes/utils.js";
import { type Observable, Subject } from "rxjs";
import { channelAccessGroupKey, channelGroupKey, channelRekeyGroupKey } from "../../helpers/crypto.ts";
import type { PlaneInfo } from "../../helpers/keys.ts";
import {
  channelRotationAuthority,
  channelRotationVac,
  communityChannelPermissions,
  refoundAuthority,
} from "../../helpers/permissions.ts";
import {
  base64ToBytes,
  checkContinuity,
  decodeWrappedKey,
  findBlob,
  groupRotations,
  parseRekeyResult,
  rekeyLocator,
} from "../../helpers/rekey.ts";
import { type ControlVerification, type JoinMaterial, PERM } from "../../types.ts";
import type { PageResult, StoredEnvelope } from "../storage/envelopes/database.ts";
import type { ConcordEnvelopePartition } from "../storage/envelopes/store.ts";
import { readEnvelopeSource } from "../sync/history-evidence.ts";
import type { HistorySync } from "../sync/history-sync.ts";
import { createReceiveDecoder } from "../sync/receive.ts";
import { sameMaterialCoordinate } from "../sync/root-coordinate.ts";
import { openChannelAccess } from "./access-delivery.ts";
import type { ChannelAccess } from "./channel-access.ts";
import type { PrivateChannelHost } from "./private-channel-host.ts";
import { writerDeliveryCoverage } from "./writer-backstop.ts";
import type { WriterCapabilityStore } from "./writer-capabilities.ts";
import type { WriterPolicy } from "./writer-policy.ts";
import { type ChannelAccessEvidence, channelAccessPlane, type WriterSnapshots } from "./writer-snapshot.ts";
import type { WriterRuntime, WriterWork } from "./writer-work.ts";

/** The private engines a delivery is adopted into, and whether a channel is fenced from adoption. */
export type IngestChannels = Pick<PrivateChannelHost, "get" | "adoptDeliveredKey"> & {
  /** Whether the channel's private engine is fenced or account cleanup blocks it. */
  fenced(channelId: string): boolean;
};

/**
 * Inputs and ports a {@link ChannelAccessIngest} reads live. Adoption is where inbound deliveries meet everything they
 * are judged by and land in: the posting policy and backstop snapshot, the shared evidence and capability stores, the
 * delivery collector and the private engines.
 */
export interface ChannelAccessIngestOptions {
  /** Who acts (the only recipient adopted for), committed material and the accepted authority view. */
  readonly runtime: Pick<WriterRuntime, "self" | "material" | "authority">;
  /** Opens deliveries and bootstrap blobs; without NIP-44 nothing is adopted. */
  readonly signer: ISigner;
  /** The writers' shared lifecycle, budget and cancellation. */
  readonly work: Pick<WriterWork, "disposed" | "sealed" | "size" | "track" | "coordinateSignal">;
  readonly policy: Pick<WriterPolicy, "writerPolicy">;
  readonly snapshots: Pick<WriterSnapshots, "writerBackstopSnapshot">;
  /** Where adopted posting, certifier and history capabilities are held. */
  readonly capabilities: Pick<WriterCapabilityStore, "adoptPosting" | "adoptCertifier" | "adoptReadHistory">;
  readonly evidence: Pick<ChannelAccessEvidence, "record" | "notePriorWriters">;
  /** Collects a delivery with bounded signer prompts and after-await authority checks. */
  readonly channelAccess: Pick<ChannelAccess, "collectDelivery">;
  readonly channels: IngestChannels;
  /** Held and retired public roots, for the writer read planes of rootless and retired writer windows. */
  readonly history: Pick<HistorySync, "retiredPublicRoots" | "historicalRoots">;
  /** Opens the retained Access partition. */
  accessPartition(): Promise<ConcordEnvelopePartition>;
  /** Logs background replay failures. */
  readonly log: Debugger;
}

/**
 * Admits inbound Access deliveries and private-channel bootstrap rekeys for this member (CORD-03 §5, CORD-06 §1):
 * records the shared Access evidence, adopts delivered read, history, posting and certifier capabilities under the
 * accepted authority, and derives the Roles v2 Access, bootstrap and writer planes the community reads.
 */
export class ChannelAccessIngest {
  readonly #adopted = new Subject<string>();
  readonly #bootstrapReplays = new Map<string, Promise<void>>();
  readonly #decodeHeld = createReceiveDecoder(4096);
  #cachedV2Planes?: {
    state: ControlVerification | undefined;
    material: JoinMaterial;
    planes: Map<string, PlaneInfo>;
  };
  /** Channels that adopted a capability; emitted synchronously after the private engine refreshed its writer chat. */
  readonly adopted$: Observable<string> = this.#adopted.asObservable();

  /** @param options The live inputs and ports. */
  constructor(private readonly options: ChannelAccessIngestOptions) {}

  private get material(): JoinMaterial {
    return this.options.runtime.material.value;
  }

  private get communityId(): string {
    return this.material.community_id;
  }

  private get disposed(): boolean {
    return this.options.work.disposed;
  }

  private get sealed(): boolean {
    return this.options.work.sealed;
  }

  private channelFenced(id: string): boolean {
    return this.options.channels.fenced(id);
  }

  private channelPermissions(channelId: string, member = this.options.runtime.self): bigint | undefined {
    return communityChannelPermissions(this.options.runtime.authority.view$.value.state, channelId, member);
  }

  /**
   * Read the retained Access rows at `address` for `info`'s plane, bounded to 16 pages.
   *
   * @param info The Access or bootstrap plane.
   * @param address The wrap address.
   * @param material The material the read was planned at; a coordinate change returns nothing.
   * @returns Pull-based pages; the next read waits until the consumer finishes the current page.
   */
  async *readAccessEvidence(
    info: PlaneInfo,
    address: string,
    material: JoinMaterial,
  ): AsyncGenerator<PageResult<StoredEnvelope>> {
    const partition = await this.options.accessPartition();
    const source = readEnvelopeSource(info.type, material.root_epoch, address, info.epoch);
    let cursor: string | undefined;
    for (let pages = 0; pages < 16; pages++) {
      if (this.disposed || this.sealed || !sameMaterialCoordinate(material, this.material)) return;
      const page = await partition.envelopes(
        { wrapAddress: address },
        { limit: 64, cursor },
        { planeType: info.type, channelId: info.channelId, source },
        { priority: "authority" },
      );
      if (this.disposed || this.sealed || !sameMaterialCoordinate(material, this.material)) return;
      yield page;
      cursor = page.cursor;
      if (!cursor) return;
    }
    throw new Error("channel access evidence exceeds its bounded replay");
  }

  /**
   * Admit one Access delivery wrap as tracked writer work.
   *
   * @param info The Access plane.
   * @param source The wire wrap.
   * @returns Resolves once the delivery was judged.
   */
  applyChannelAccess(info: PlaneInfo, source: NostrEvent): Promise<void> {
    if (this.disposed || this.sealed || this.options.work.size >= 256) return Promise.resolve();
    return this.options.work.track(this.applyChannelAccessInner(info, source));
  }

  private async applyChannelAccessInner(info: PlaneInfo, event: NostrEvent): Promise<void> {
    const { signer } = this.options;
    const pubkey = this.options.runtime.self;
    const id = info.channelId;
    if (!id || info.epoch !== this.material.root_epoch || !signer.nip44 || this.channelFenced(id)) return;
    const plane = channelAccessPlane(this.material, id);
    const received = openChannelAccess(event, plane);
    if (!received) return;
    this.options.evidence.record(received.accessAddress, received.delivery);
    const coverage = this.options.snapshots.writerBackstopSnapshot(id);
    if (coverage) this.options.evidence.notePriorWriters(id, writerDeliveryCoverage(coverage).writers);
    const material = this.material;
    const scope = new AbortController();
    const signal = this.options.work.coordinateSignal(material, scope.signal);
    const current = () => !this.disposed && !this.sealed && material === this.material && !this.channelFenced(id);
    const adopted = await this.options.channelAccess.collectDelivery(
      received,
      {
        getPublicKey: () => signer.getPublicKey(),
        signEvent: (draft) => signer.signEvent(draft),
        nip44: signer.nip44,
      },
      (source) => {
        if (!current() || source.rootEpoch !== this.material.root_epoch) {
          return;
        }
        const state = this.options.runtime.authority.view$.value.state;
        const channel = state.channels.find((entry) => entry.channel_id === id);
        if (!channel || !sameMaterialCoordinate(material, state.material)) return;
        const ledger = state.controlVerification?.writerLedgers?.get(id);
        if (source.delivery.kind === "writer" || source.delivery.kind === "certifier") {
          const policy = this.options.policy.writerPolicy(id);
          const writer = ledger?.activeWriter;
          if (
            !writer || writer.root !== material.root_epoch || writer.epoch !== source.delivery.epoch ||
            source.delivery.writer !== (source.delivery.kind === "writer" ? writer.writer : writer.certifier) ||
            !policy?.judgment.isMember(pubkey) ||
            (source.delivery.source.author !== writer.by && !policy.judgment.manages(source.delivery.source.author))
          ) return;
        }
        const held = this.material.channels.find((entry) => entry.id === id)?.epoch;
        const advertised = typeof channel.sealedEpoch === "string" ? Number(channel.sealedEpoch) : undefined;
        if (source.delivery.kind === "read" && advertised && source.delivery.epoch < advertised) return;
        const can = (member: string, bit: bigint) =>
          ((communityChannelPermissions(state, id, member) ?? 0n) & bit) === bit;
        return {
          communityId: this.communityId,
          recipient: pubkey,
          rootEpoch: this.material.root_epoch,
          reachedChannelEpoch: Math.max(held ?? 0, advertised && Number.isSafeInteger(advertised) ? advertised : 0),
          heldChannelEpoch: held,
          ledger,
          canRead: (member) => can(member, PERM.VIEW_CHANNEL),
          canReadHistory: (member) => can(member, PERM.VIEW_CHANNEL | PERM.READ_MESSAGE_HISTORY),
          canPost: (member) => can(member, PERM.VIEW_CHANNEL | PERM.SEND_MESSAGES),
          manages: (member) => refoundAuthority(state, PERM.MANAGE_CHANNELS)(member),
          isBanned: (member) => state.banlist.has(member),
          isMember: (member) =>
            member === this.material.owner ||
            (member === pubkey && (source.delivery.kind === "read" || source.delivery.kind === "history") &&
              !this.options.policy.writerPolicy(id)?.judgment.departures(member).some((entry) =>
                entry.to === undefined
              )) ||
            state.members.has(member),
          cutFromWriter: (member, channel, epoch) => {
            const snapshot = this.options.snapshots.writerBackstopSnapshot(channel);
            if (!snapshot || snapshot.ledger?.activeWriter?.epoch !== epoch) return true;
            const served = writerDeliveryCoverage(snapshot);
            const facts = snapshot.members.get(member);
            return facts?.kicked === true ||
              (facts?.wasWriter === true && snapshot.complete.access && served.mintComplete &&
                !served.mintWriters.has(member));
          },
        };
      },
      current,
      signal,
    ).catch((error) => {
      if (!signal.aborted) throw error;
    }).finally(() => scope.abort());
    if (!adopted || !current()) return;
    const { material: capability, delivery, certificate } = adopted;
    if (capability.kind === "read") {
      const current = this.material.channels.find((channel) => channel.id === id);
      if (current && current.epoch >= delivery.epoch) return;
      await this.options.channels.adoptDeliveredKey(
        { id, key: bytesToHex(capability.secret), epoch: delivery.epoch, name: "" },
        material,
      );
    } else if (capability.kind === "history") {
      this.options.capabilities.adoptReadHistory(id, {
        address: capability.address,
        epoch: delivery.epoch,
        convKey: capability.convKey,
      });
    } else if (capability.kind === "writer") {
      this.options.capabilities.adoptPosting(id, delivery.epoch, { secret: capability.secret, certificate });
    } else {
      this.options.capabilities.adoptCertifier(id, delivery.epoch, capability.secret);
    }
    this.options.channels.get(id)?.refreshWriterChat();
    this.#adopted.next(id);
  }

  /** Replay retained bootstrap rekeys for private channels whose advertised key this member does not hold yet. */
  replayHeldBootstraps(): void {
    for (const [address, info] of this.rolesV2Planes()) {
      if (this.#bootstrapReplays.size >= 8) break;
      if (info.type !== "channel-bootstrap" || this.#bootstrapReplays.has(address)) continue;
      const work = this.applyChannelBootstrap(info, address).then(() => undefined);
      this.#bootstrapReplays.set(address, work);
      this.options.work.track(work);
      void work.catch((error) => this.options.log("private bootstrap replay failed: %s", errorMessage(error))).finally(
        () => {
          this.#bootstrapReplays.delete(address);
        },
      );
    }
  }

  /**
   * Adopt this member's key from a private channel's verified bootstrap rekey, as tracked writer work.
   *
   * @param info The bootstrap plane.
   * @param source The bootstrap wrap address.
   * @returns Resolves once the bootstrap was judged.
   */
  applyChannelBootstrap(info: PlaneInfo, source: string): Promise<void> {
    if (this.disposed || this.sealed || this.options.work.size >= 256) return Promise.resolve();
    return this.options.work.track(this.applyChannelBootstrapInner(info, source));
  }

  private async applyChannelBootstrapInner(info: PlaneInfo, source: string): Promise<void> {
    const { signer } = this.options;
    const pubkey = this.options.runtime.self;
    const id = info.channelId;
    const expectedEpoch = info.epoch;
    if (
      !id || !expectedEpoch || !source || !signer.nip44 ||
      this.material.channels.some(({ id: held }) => held === id)
    ) return;
    const initial = this.material;
    const epoch = BigInt(expectedEpoch);
    const authority = () => {
      const descriptor = this.options.runtime.authority.view$.value.state.channels.find((channel) =>
        channel.channel_id === id
      );
      return this.material === initial && !this.disposed && !this.sealed && !this.channelFenced(id) &&
        descriptor?.private &&
        descriptor.sealedEpoch === String(expectedEpoch) &&
        ((this.channelPermissions(id) ?? 0n) & PERM.VIEW_CHANNEL) !== 0n;
    };
    if (!authority()) return;
    const parsed = [];
    for await (const { rows } of this.readAccessEvidence(info, source, initial)) {
      if (!authority()) return;
      for (const { wrap } of rows) {
        const event = this.#decodeHeld(wrap, info);
        const result = event && parseRekeyResult(event);
        if (
          result?.kind === "parsed" && result.value.scopeIdHex === id &&
          result.value.newEpoch === epoch && result.value.prevEpoch === epoch - 1n
        ) parsed.push(result.value);
      }
    }
    // Bootstrap authority requires the complete grouped proof, never a partial page scan.
    if (!authority()) return;
    const verified = groupRotations(parsed).filter((candidate) => {
      const state = this.options.runtime.authority.view$.value.state;
      if (!candidate.complete || !channelRotationVac(state)(candidate.rotator, candidate.vac)) return false;
      const conversion = checkContinuity(candidate, epoch - 1n, hexToBytes(initial.community_root)).ok;
      return conversion
        ? refoundAuthority(state, PERM.MANAGE_CHANNELS)(candidate.rotator)
        : epoch > 1n && channelRotationAuthority(state)(candidate.rotator);
    });
    const keys: string[] = [];
    for (const candidate of verified) {
      const match = findBlob(candidate, rekeyLocator(candidate.rotator, pubkey, id, epoch));
      if (!match) continue;
      try {
        const clear = await signer.nip44.decrypt(candidate.rotator, match.wrapped);
        if (
          !authority() ||
          !channelRotationVac(this.options.runtime.authority.view$.value.state)(candidate.rotator, candidate.vac)
        ) {
          return;
        }
        keys.push(bytesToHex(decodeWrappedKey(base64ToBytes(clear), hexToBytes(id), epoch)));
      } catch { /* A corrupt delivery is not a removal verdict. */ }
    }
    const key = keys.sort()[0];
    if (key && authority()) {
      await this.options.channels.adoptDeliveredKey({ id, epoch: expectedEpoch, key, name: "" }, initial);
    }
  }

  /**
   * The Roles v2 planes this member reads: each channel's Access plane, each private channel's pending bootstrap
   * rekey plane, and each public channel's writer planes. Cached per Control verification and material.
   *
   * @returns The planes by author address.
   */
  rolesV2Planes(): Map<string, PlaneInfo> {
    const state = this.options.runtime.authority.view$.value.state;
    const previous = this.#cachedV2Planes;
    if (previous?.state === state.controlVerification && previous?.material === this.material) return previous.planes;
    const result = new Map<string, PlaneInfo>();
    if (!state.everyone) return result;
    for (const channel of state.channels) {
      const id = channel.channel_id;
      const access = channelAccessGroupKey(
        hexToBytes(this.material.community_root),
        hexToBytes(id),
        this.material.root_epoch,
      );
      result.set(access.pk, {
        type: "channel-access",
        channelId: id,
        convKey: access.convKey,
        epoch: this.material.root_epoch,
      });
      if (channel.private) {
        const held = this.material.channels.find((entry) => entry.id === id);
        const epoch = Number(channel.sealedEpoch);
        if ((!held || held.epoch < epoch) && Number.isSafeInteger(epoch) && epoch > 0) {
          const bootstrap = channelRekeyGroupKey(hexToBytes(this.material.community_root), hexToBytes(id), epoch);
          result.set(bootstrap.pk, { type: "channel-bootstrap", channelId: id, convKey: bootstrap.convKey, epoch });
        }
        continue; // the private engine owns its Chat inputs
      }
      for (const window of state.controlVerification?.writerLedgers?.get(id)?.windows ?? []) {
        if (window.root === undefined) {
          const held = [
            { key: this.material.community_root, epoch: this.material.root_epoch, retired_at: undefined },
            ...this.options.history.historicalRoots(),
          ];
          const writerReads = held.slice(0, 65).flatMap((root) => {
            try {
              const read = channelGroupKey(hexToBytes(root.key), hexToBytes(id), root.epoch);
              return [{
                address: read.pk,
                epoch: root.epoch,
                convKey: read.convKey,
                beforeMs: root.retired_at === undefined ? undefined : (root.retired_at + 1) * 1000,
              }];
            } catch {
              return [];
            }
          });
          if (writerReads.length) {
            result.set(window.writer, {
              type: "channel",
              channelId: id,
              convKey: writerReads[0].convKey,
              epoch: writerReads[0].epoch,
              writerEpoch: window.epoch,
              writerReads,
            });
          }
          continue;
        }
        if (window.root > this.material.root_epoch) continue;
        const retained = window.root === this.material.root_epoch
          ? { key: this.material.community_root, epoch: this.material.root_epoch, retired_at: undefined }
          : this.options.history.retiredPublicRoots().find((root) => root.epoch === window.root);
        if (!retained) continue;
        const read = channelGroupKey(hexToBytes(retained.key), hexToBytes(id), retained.epoch);
        result.set(window.writer, {
          type: "channel",
          channelId: id,
          convKey: read.convKey,
          epoch: retained.epoch,
          retiredAt: retained.retired_at,
          writerEpoch: window.epoch,
          readAddress: read.pk,
        });
      }
    }
    this.#cachedV2Planes = { state: state.controlVerification, material: this.material, planes: result };
    return result;
  }
}
