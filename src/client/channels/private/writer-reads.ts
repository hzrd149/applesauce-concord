import type { EventStore } from "applesauce-core";
import type { NostrEvent } from "applesauce-core/helpers/event";
import type { Subject } from "rxjs";
import { isRumorExpired } from "../../../helpers/expiration.ts";
import { EPHEMERAL_GIFT_WRAP_KIND } from "../../../helpers/gift-wrap.ts";
import type { PlaneInfo } from "../../../helpers/keys.ts";
import type { DecodedEvent } from "../../../types.ts";
import type { StreamSigners } from "../../runtime/auth.ts";
import type { ValueStream } from "../../runtime/value-stream.ts";
import type { ConcordEnvelopePartition } from "../../storage/envelopes/store.ts";
import { openChannelAccess } from "../access-delivery.ts";
import type { ChannelAdmission } from "../channel-admissions.ts";
import type { PrivateChannelAuthority, PrivateChannelWriterChat } from "../private-channel.ts";
import {
  bindOpenedChannelChat,
  type ChannelChatSource,
  type OpenChannelChat,
  openChannelChat,
} from "../writer-chat.ts";
import { PrivateArchiveRead } from "./archive-read.ts";
import type { PrivateChannelBans } from "./bans.ts";
import type { PrivateHistoryActivity } from "./history-activity.ts";
import type { PrivateChannelJobs } from "./jobs.ts";
import { PrivateReadKeys } from "./read-keys.ts";
import type { PrivateRekeyLedger } from "./rekey-ledger.ts";
import { PrivateScopedPersistence } from "./scoped-persistence.ts";
import type { PrivateChannelState } from "./state.ts";
import type { PrivateSyncReads } from "./sync-workers.ts";
import { PrivateWriterCapability } from "./writer-capability.ts";
import { WriterPostEvidence } from "./writer-post-evidence.ts";
import { PrivateWriterQueue } from "./writer-queue.ts";
import { PrivateWriterTransport } from "./writer-transport.ts";

/** Chat kinds whose future-dated arrivals are held until their signed time. */
const TIMED_CHAT = new Set([9, 11, 1111, 3302]);

/** What {@link PrivateWriterReads} read, persist through and emit to. */
export interface PrivateWriterReadsOptions {
  readonly channelId: string;
  /** The logged-in account. */
  readonly pubkey: string;
  /** Roles v2 restricted Chat policy; absent for a plain channel. */
  readonly writerChat?: PrivateChannelWriterChat;
  /** `"off"` limits writer and archive reads to this session's capabilities. */
  readonly historySync?: "background" | "off";
  /** The community authority; `.value` is read at every decision. */
  readonly authority: ValueStream<PrivateChannelAuthority>;
  /** The generation partition scoped evidence is persisted in. */
  readonly partition: ConcordEnvelopePartition;
  /** The shared wrap store, for wraps a sync job routed by id. */
  readonly eventStore: Pick<EventStore, "getEvent">;
  /** The engine's lifecycle flags and accepted key. */
  readonly state: Readonly<
    Pick<
      PrivateChannelState,
      "disposed" | "historical" | "removalPending" | "leaseOpen" | "started" | "channelKey" | "readable"
    >
  >;
  /** Rekey authority material: the root writer and access planes key on. */
  readonly ledger: Pick<PrivateRekeyLedger, "material">;
  /** Plain-channel ban snapshots holds and admissions are judged against. */
  readonly bans: Pick<PrivateChannelBans, "bans" | "settledBans" | "gated" | "banned">;
  readonly jobs: Pick<PrivateChannelJobs, "track" | "schedule">;
  /** Keeps `historySyncing$` true while the archive read runs. */
  readonly activity: PrivateHistoryActivity;
  readonly reads: PrivateSyncReads;
  /** The engine's live signer registry; renewed when the engine converts to history. */
  readonly signers: () => StreamSigners;
  /** Durable admissions, emitted synchronously as each input is retained and again with its stored row. */
  readonly admissions: Pick<Subject<ChannelAdmission>, "next" | "observed">;
  /** Verified transient inputs. */
  readonly ephemeralInput: Pick<Subject<{ info: PlaneInfo; decoded: DecodedEvent }>, "next">;
  /** The community clock that time-bounded Chat evidence is judged against; defaults to the wall clock. */
  readonly now?: () => number;
  /** Report a non-fatal background failure. */
  readonly failed: (cause: unknown) => void;
}

/**
 * Chat routing and admission for one private channel: it takes live, synced and archived Chat arrivals, routes them
 * through writer admission (writer policy) or plain scoped retention, and announces what was retained. The parts it
 * composes are exposed for the engine: read keys, writer capabilities, writer post evidence, scoped persistence, the
 * writer/access transport and the archived read-only history pass.
 */
export class PrivateWriterReads {
  /** Read capabilities the channel holds now. */
  readonly keys: PrivateReadKeys;
  /** Transient writer and access capabilities, AUTH answers and Chat draft routing. */
  readonly capability: PrivateWriterCapability;
  /** Writer posts seen this session, for manager closing stops. */
  readonly evidence: WriterPostEvidence;
  /** Source-scoped envelope persistence. */
  readonly persistence: PrivateScopedPersistence;
  /** Relay reads of the access plane and writer windows. */
  readonly transport: PrivateWriterTransport;
  /** The archived read-only history pass. */
  readonly archive: PrivateArchiveRead;

  private readonly channelId: string;
  private readonly opts: Pick<PrivateWriterReadsOptions, "writerChat" | "partition" | "state" | "bans" | "now">;
  private readonly queue: PrivateWriterQueue;
  private readonly admissions: PrivateWriterReadsOptions["admissions"];
  private readonly ephemeralInput: PrivateWriterReadsOptions["ephemeralInput"];
  private readonly failed: (cause: unknown) => void;

  /** @param options What the reads use, persist through and emit to. */
  constructor(options: PrivateWriterReadsOptions) {
    const { channelId, writerChat, historySync, authority, state, ledger, jobs, reads, failed } = options;
    this.channelId = channelId;
    this.opts = options;
    this.admissions = options.admissions;
    this.ephemeralInput = options.ephemeralInput;
    this.failed = failed;
    this.keys = new PrivateReadKeys({ channelId, authority, writerChat, state });
    this.capability = new PrivateWriterCapability({
      channelId,
      pubkey: options.pubkey,
      writerChat,
      authority,
      ledger,
      state,
      reads,
      signers: options.signers,
    });
    this.evidence = new WriterPostEvidence(channelId, writerChat);
    this.persistence = new PrivateScopedPersistence({
      channelId,
      authority,
      partition: options.partition,
      state,
      bans: options.bans,
    });
    const admit = {
      accept: (wrap: NostrEvent | undefined, chat: OpenChannelChat) => this.acceptWriterInput(wrap, chat),
      retain: (info: PlaneInfo, decoded: DecodedEvent, wrap: NostrEvent, silent: boolean) =>
        this.retainChat(info, decoded, wrap, silent),
    };
    this.queue = new PrivateWriterQueue({ state, jobs, resync: () => this.transport.resync(), failed });
    this.transport = new PrivateWriterTransport({
      channelId,
      writerChat,
      historySync,
      state,
      ledger,
      keys: this.keys,
      capability: this.capability,
      queue: this.queue,
      admit,
      jobs,
      reads,
      eventStore: options.eventStore,
      failed,
    });
    this.archive = new PrivateArchiveRead({
      channelId,
      writerChat,
      historySync,
      state,
      keys: this.keys,
      admit,
      jobs,
      activity: options.activity,
      reads,
      failed,
    });
  }

  private readable(): boolean {
    return this.opts.state.readable();
  }

  /**
   * Take a live wrap addressed to the access plane or to an extra writer/held Chat source.
   *
   * @returns Whether the wrap belonged to one of them; others go to the ordinary live receiver.
   */
  ingest(event: NostrEvent): boolean {
    const authority = this.capability.accessPlane();
    if (authority?.key.pk === event.pubkey) {
      const opened = openChannelAccess(event, authority.plane);
      if (opened && this.opts.state.started) {
        this.queue.enqueue(event, async () => {
          if (this.capability.accessPlane()?.key.pk === opened.accessAddress) {
            await this.opts.writerChat?.receiveDelivery?.(opened);
          }
        });
      }
      return true;
    }
    const sources = this.keys.extraSources(event.pubkey, true);
    if (sources.length) {
      for (const source of sources) {
        const opened = openChannelChat(event, source);
        if (!opened) continue;
        this.queue.enqueue(event, async () => {
          const current = this.keys.refresh(opened.source);
          if (current) await this.acceptWriterInput(event, { ...opened, source: current });
        });
        break;
      }
      return true;
    }
    return false;
  }

  /**
   * Retain one bound, current-plane Chat rumor: through writer admission when the channel has writer policy, otherwise
   * through plain retention.
   *
   * @param info The plane that currently opens the wrap.
   * @param decoded The verified rumor.
   * @param wrap Its wrap, when still available.
   */
  async routeChat(info: PlaneInfo, decoded: DecodedEvent, wrap: NostrEvent | undefined): Promise<void> {
    if (this.opts.writerChat) {
      const guard = info.retiredAt;
      const source: ChannelChatSource = {
        channelId: this.channelId,
        read: {
          address: decoded.wrapAuthor!,
          epoch: info.epoch!,
          convKey: info.convKey,
          beforeMs: guard === undefined ? undefined : (guard + 1) * 1000,
        },
      };
      const chat = bindOpenedChannelChat(decoded, source);
      if (chat) {
        await this.queue.queue(async () => {
          const read = this.keys.refresh(chat.source);
          if (!read) return;
          await this.acceptWriterInput(wrap, { ...chat, source: read });
        });
      }
    } else if (wrap) await this.retainChat(info, decoded, wrap);
  }

  /** Refresh durable writer take-backs for this channel's partition while it is readable. */
  refreshScopedWriters(): void {
    if (this.readable()) {
      this.opts.writerChat?.scopedAccess.refresh(this.channelId, this.opts.partition.lease);
    }
  }

  private now(): number {
    return this.opts.now?.() ?? Date.now();
  }

  private async retainChat(info: PlaneInfo, decoded: DecodedEvent, wrap: NostrEvent, silent = false): Promise<boolean> {
    if (!this.readable() || isRumorExpired(decoded.rumor) || decoded.ms > this.now() + 3_600_000) return false;
    const validate = () =>
      this.keys.readKeys(true).some((read) =>
        read.address === (info.readAddress ?? wrap.pubkey) && read.epoch === info.epoch &&
        decoded.ms < (read.beforeMs ?? Infinity)
      );
    if (!validate()) return false;
    const bans = this.opts.bans;
    if (wrap.kind === EPHEMERAL_GIFT_WRAP_KIND) {
      if (bans.banned(decoded.author)) return false;
      this.ephemeralInput.next({ info, decoded });
      return true;
    }
    if (TIMED_CHAT.has(decoded.rumor.kind) && decoded.ms > this.now()) {
      const authorBanned = () => bans.banned(decoded.author);
      if (authorBanned()) return false;
      await this.persistence.persist(info, decoded, wrap, "held", false, () => !authorBanned() && validate());
      return false;
    }
    const retained = await this.persistence.persist(info, decoded, wrap, "history", silent, validate);
    if (!retained || !this.readable() || !validate() || isRumorExpired(decoded.rumor)) return false;
    if (retained !== "duplicate") {
      if (!silent) this.notifyRetainedInput(info, decoded);
      await this.notifyDurableInput(info, decoded, wrap.id);
    }
    return true;
  }

  private notifyRetainedInput(info: PlaneInfo, decoded: DecodedEvent): void {
    this.admissions.next({ channelId: this.channelId, info, decoded });
  }

  private async notifyDurableInput(info: PlaneInfo, decoded: DecodedEvent, wrapId: string): Promise<void> {
    if (!this.admissions.observed || !this.readable()) return;
    try {
      const [row] = (await this.opts.partition.envelopes(
        { wrapIds: [wrapId] },
        { limit: 1 },
        { planeType: "channel", disposition: "history" },
      )).rows;
      if (row && this.readable() && this.keys.visibleReadOrigin(row)) {
        this.admissions.next({ channelId: this.channelId, info, decoded, row });
      }
    } catch (error) {
      if (this.readable()) this.failed(error);
    }
  }

  private async acceptWriterInput(wrap: NostrEvent | undefined, chat: OpenChannelChat): Promise<void> {
    if (!this.readable() || !wrap || chat.event.ms >= (chat.source.read.beforeMs ?? Infinity)) return;
    const policy = this.opts.writerChat?.policy();
    const access = this.opts.writerChat?.scopedAccess;
    if (!access) return;
    const info = this.keys.sourceInfo(chat.source);
    if (policy) this.evidence.note(chat, { ...policy.judgment, ledger: policy.ledger });
    if (wrap.kind === EPHEMERAL_GIFT_WRAP_KIND) {
      if (access.allowsTransient(this.channelId, chat)) this.ephemeralInput.next({ info, decoded: chat.event });
      return;
    }
    const envelope = this.persistence.envelope(info, chat.event, wrap);
    if (!envelope) return;
    const outcome = await access.admit(envelope, this.opts.partition.lease);
    if (outcome === "retry") throw new Error("Private writer evidence admission incomplete; retry required");
    if (outcome === "history" && this.readable()) this.notifyRetainedInput(info, chat.event);
    if (outcome === "history" || outcome === "silent") await this.notifyDurableInput(info, chat.event, wrap.id);
  }
}
