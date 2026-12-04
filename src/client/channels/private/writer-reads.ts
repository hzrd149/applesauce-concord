import type { NostrEvent } from "applesauce-core/helpers/event";
import type { Subject } from "rxjs";
import { isRumorExpired } from "../../../helpers/expiration.ts";
import { EPHEMERAL_GIFT_WRAP_KIND } from "../../../helpers/gift-wrap.ts";
import type { PlaneInfo } from "../../../helpers/keys.ts";
import type { DecodedEvent } from "../../../types.ts";
import { openChannelAccess } from "../access-delivery.ts";
import type { ChannelAdmission } from "../channel-admissions.ts";
import {
  bindOpenedChannelChat,
  type ChannelChatSource,
  type OpenChannelChat,
  openChannelChat,
} from "../../../helpers/channel-chat.ts";
import type { PrivateChannelBans } from "./bans.ts";
import type { PrivateReadKeys } from "./read-keys.ts";
import type { PrivateChannelScope } from "./scope.ts";
import type { PrivateScopedPersistence } from "./scoped-persistence.ts";
import type { PrivateChannelState } from "./state.ts";
import type { PrivateWriterCapability } from "./writer-capability.ts";
import type { WriterPostEvidence } from "./writer-post-evidence.ts";
import type { PrivateWriterQueue } from "./writer-queue.ts";
import type { StoredEnvelope } from "../../storage/envelopes/database.ts";

/** Chat kinds whose future-dated arrivals are held until their signed time. */
const TIMED_CHAT = new Set([9, 11, 1111, 3302]);

/** What {@link PrivateWriterReads} read, persist through and emit to. */
export interface PrivateWriterReadsOptions
  extends Pick<PrivateChannelScope, "channelId" | "writerChat" | "partition" | "now" | "failed"> {
  /** The engine's lifecycle flags. */
  readonly state: Readonly<Pick<PrivateChannelState, "started" | "readable">>;
  /** Plain-channel ban snapshots admissions are judged against. */
  readonly bans: Pick<PrivateChannelBans, "banned">;
  /** Read capabilities the channel holds now. */
  readonly keys: Pick<PrivateReadKeys, "extraSources" | "refresh" | "readKeys" | "visibleReadOrigin" | "sourceInfo">;
  /** The access plane deliveries arrive on. */
  readonly capability: Pick<PrivateWriterCapability, "accessPlane">;
  /** Writer posts seen this session, for manager closing stops. */
  readonly evidence: Pick<WriterPostEvidence, "note">;
  /** Source-scoped envelope persistence. */
  readonly persistence: Pick<PrivateScopedPersistence, "persist" | "persistWithRow" | "envelope">;
  /** The serial admission lane writer arrivals join. */
  readonly queue: Pick<PrivateWriterQueue, "enqueue" | "queue">;
  /** Durable admissions, emitted synchronously as each input is retained and again with its stored row. */
  readonly admissions: Pick<Subject<ChannelAdmission>, "next" | "observed">;
  /** Verified transient inputs. */
  readonly ephemeralInput: Pick<Subject<{ info: PlaneInfo; decoded: DecodedEvent }>, "next">;
}

/**
 * Chat routing and admission for one private channel: it takes live, synced and archived Chat arrivals, routes them
 * through writer admission (writer policy) or plain scoped retention, and announces what was retained. Its
 * {@link accept} and {@link retain} are the admission port the writer transport and the archive read deliver to.
 */
export class PrivateWriterReads {
  private readonly channelId: string;
  private readonly writerChat: PrivateWriterReadsOptions["writerChat"];
  private readonly partition: PrivateWriterReadsOptions["partition"];
  private readonly state: PrivateWriterReadsOptions["state"];
  private readonly bans: PrivateWriterReadsOptions["bans"];
  private readonly evidence: PrivateWriterReadsOptions["evidence"];
  private readonly clock: PrivateWriterReadsOptions["now"];
  private readonly keys: PrivateWriterReadsOptions["keys"];
  private readonly capability: PrivateWriterReadsOptions["capability"];
  private readonly persistence: PrivateWriterReadsOptions["persistence"];
  private readonly queue: PrivateWriterReadsOptions["queue"];
  private readonly admissions: PrivateWriterReadsOptions["admissions"];
  private readonly ephemeralInput: PrivateWriterReadsOptions["ephemeralInput"];
  private readonly failed: (cause: unknown) => void;

  /** @param options What the reads use, persist through and emit to. */
  constructor(options: PrivateWriterReadsOptions) {
    this.channelId = options.channelId;
    this.writerChat = options.writerChat;
    this.partition = options.partition;
    this.state = options.state;
    this.bans = options.bans;
    this.evidence = options.evidence;
    this.clock = options.now;
    this.keys = options.keys;
    this.capability = options.capability;
    this.persistence = options.persistence;
    this.queue = options.queue;
    this.admissions = options.admissions;
    this.ephemeralInput = options.ephemeralInput;
    this.failed = options.failed;
  }

  private readable(): boolean {
    return this.state.readable();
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
      if (opened && this.state.started) {
        this.queue.enqueue(event, async () => {
          if (this.capability.accessPlane()?.key.pk === opened.accessAddress) {
            await this.writerChat?.receiveDelivery?.(opened);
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
          if (current) await this.accept(event, { ...opened, source: current });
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
    if (this.writerChat) {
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
          await this.accept(wrap, { ...chat, source: read });
        });
      }
    } else if (wrap) await this.retain(info, decoded, wrap);
  }

  /** Refresh durable writer take-backs for this channel's partition while it is readable. */
  refreshScopedWriters(): void {
    if (this.readable()) {
      this.writerChat?.scopedAccess.refresh(this.channelId, this.partition.lease);
    }
  }

  private now(): number {
    return this.clock?.() ?? Date.now();
  }

  /**
   * Retain one plain-channel Chat arrival: transient input is announced, a future-dated timed kind is held, and other
   * input becomes history.
   *
   * @param info The plane that opened the wrap.
   * @param decoded The verified rumor.
   * @param wrap Its wrap.
   * @param silent Retain without an immediate admission notice.
   * @returns Whether the input was retained as history or announced as transient.
   */
  async retain(info: PlaneInfo, decoded: DecodedEvent, wrap: NostrEvent, silent = false): Promise<boolean> {
    if (!this.readable() || isRumorExpired(decoded.rumor) || decoded.ms > this.now() + 3_600_000) return false;
    const validate = () =>
      this.keys.readKeys(true).some((read) =>
        read.address === (info.readAddress ?? wrap.pubkey) && read.epoch === info.epoch &&
        decoded.ms < (read.beforeMs ?? Infinity)
      );
    if (!validate()) return false;
    const bans = this.bans;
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
    const retained = await this.persistence.persistWithRow(info, decoded, wrap, "history", silent, validate);
    if (!retained.status || !this.readable() || !validate() || isRumorExpired(decoded.rumor)) return false;
    if (retained.status !== "duplicate") {
      if (!silent) this.notifyRetainedInput(info, decoded);
      await this.notifyDurableInput(info, decoded, wrap.id, retained.row);
    }
    return true;
  }

  private notifyRetainedInput(info: PlaneInfo, decoded: DecodedEvent): void {
    this.admissions.next({ channelId: this.channelId, info, decoded });
  }

  private async notifyDurableInput(
    info: PlaneInfo,
    decoded: DecodedEvent,
    wrapId: string,
    committed?: StoredEnvelope | null,
  ): Promise<void> {
    if (!this.admissions.observed || !this.readable()) return;
    try {
      const row = committed === undefined
        ? (await this.partition.envelopes(
          { wrapIds: [wrapId] },
          { limit: 1 },
          { planeType: "channel", disposition: "history" },
        )).rows[0]
        : committed;
      if (
        row && row.projection.disposition === "history" && this.readable() &&
        !isRumorExpired(decoded.rumor) && this.keys.visibleReadOrigin(row)
      ) {
        this.admissions.next({ channelId: this.channelId, info, decoded, row });
      }
    } catch (error) {
      if (this.readable()) this.failed(error);
    }
  }

  /**
   * Admit one bound writer Chat arrival through the channel's durable writer access.
   *
   * @param wrap Its wrap, when still available.
   * @param chat The opened Chat and the read source it was opened under.
   */
  async accept(wrap: NostrEvent | undefined, chat: OpenChannelChat): Promise<void> {
    if (!this.readable() || !wrap || chat.event.ms >= (chat.source.read.beforeMs ?? Infinity)) return;
    const policy = this.writerChat?.policy();
    const access = this.writerChat?.scopedAccess;
    if (!access) return;
    const info = this.keys.sourceInfo(chat.source);
    if (policy) this.evidence.note(chat, { ...policy.judgment, ledger: policy.ledger });
    if (wrap.kind === EPHEMERAL_GIFT_WRAP_KIND) {
      if (access.allowsTransient(this.channelId, chat)) this.ephemeralInput.next({ info, decoded: chat.event });
      return;
    }
    const envelope = this.persistence.envelope(info, chat.event, wrap);
    if (!envelope) return;
    const outcome = access.admitWithRow
      ? await access.admitWithRow(envelope, this.partition.lease)
      : { status: await access.admit(envelope, this.partition.lease), row: undefined };
    if (outcome.status === "retry") throw new Error("Private writer evidence admission incomplete; retry required");
    if (outcome.status === "history" && this.readable()) this.notifyRetainedInput(info, chat.event);
    if (outcome.status === "history" || outcome.status === "silent") {
      await this.notifyDurableInput(info, chat.event, wrap.id, outcome.row);
    }
  }
}
