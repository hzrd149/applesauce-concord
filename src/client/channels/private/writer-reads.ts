import type { EventStore } from "applesauce-core";
import type { EventTemplate, NostrEvent } from "applesauce-core/helpers/event";
import { getSeenRelays } from "applesauce-core/helpers/relays";
import { bytesToHex, hexToBytes } from "@noble/hashes/utils.js";
import type { Subject } from "rxjs";
import { channelAccessGroupKey, writerGroupKey } from "../../../helpers/crypto.ts";
import { isRumorExpired, rumorExpiration } from "../../../helpers/expiration.ts";
import { EPHEMERAL_GIFT_WRAP_KIND } from "../../../helpers/gift-wrap.ts";
import { deriveChannelKeys, type PlaneInfo } from "../../../helpers/keys.ts";
import { readWriterCertificate, verifyWriterCertificate } from "../../../helpers/writers.ts";
import type { ChannelKey, DecodedEvent, JoinMaterial } from "../../../types.ts";
import { StreamSigners } from "../../runtime/auth.ts";
import type { ValueStream } from "../../runtime/value-stream.ts";
import type { EnvelopeSource, StoredEnvelope } from "../../storage/envelopes/database.ts";
import { envelopeFromDecoded, sourceKey } from "../../storage/envelopes/evidence.ts";
import type { ConcordEnvelopePartition } from "../../storage/envelopes/store.ts";
import type { SyncSigners } from "../../sync/context.ts";
import { streamAuthorBatch } from "../../sync/sync-stream.ts";
import { type ChannelAccessPlane, openChannelAccess } from "../access-delivery.ts";
import type { ChannelAdmission } from "../channel-admissions.ts";
import { projectSources, sourceAdmission } from "../channel-visibility.ts";
import type { PrivateChannelAuthority, PrivateChannelWriterChat } from "../private-channel.ts";
import type { SeenWriterPost } from "../writer-backstop.ts";
import {
  bindOpenedChannelChat,
  type ChannelChatJudgment,
  type ChannelChatReadKey,
  type ChannelChatSource,
  channelKindMoves,
  type OpenChannelChat,
  openChannelChat,
  routeChannelChat,
  type RoutedChannelChat,
  writerPostingAllowed,
} from "../writer-chat.ts";
import type { PrivateHistoryActivity } from "./history-activity.ts";
import type { PrivateChannelJobs } from "./jobs.ts";
import { envelopeSources } from "./planes.ts";
import type { PrivateRekeyLedger } from "./rekey-ledger.ts";
import type { PrivateChannelRetention } from "./retention.ts";
import type { PrivateChannelState } from "./state.ts";
import type { PrivateSyncReads } from "./sync-workers.ts";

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
  readonly retention: Pick<PrivateChannelRetention, "bans" | "settledBans" | "gated" | "banned">;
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
  /** Report a non-fatal background failure. */
  readonly failed: (cause: unknown) => void;
}

/**
 * Chat reads and retention for one private channel: writer Chat routing and admission, archived and held read keys,
 * scoped persistence of verified evidence, the writer/access transport and the archived read-only history pass.
 */
export class PrivateWriterReads {
  private readonly channelId: string;
  private readonly opts: Pick<
    PrivateWriterReadsOptions,
    "pubkey" | "writerChat" | "historySync" | "authority" | "eventStore"
  >;
  private readonly partition: ConcordEnvelopePartition;
  private readonly state: PrivateWriterReadsOptions["state"];
  private readonly ledger: PrivateWriterReadsOptions["ledger"];
  private readonly retention: PrivateWriterReadsOptions["retention"];
  private readonly jobs: PrivateWriterReadsOptions["jobs"];
  private readonly activity: PrivateHistoryActivity;
  private readonly reads: PrivateSyncReads;
  private readonly signers: () => StreamSigners;
  private readonly admissions: PrivateWriterReadsOptions["admissions"];
  private readonly ephemeralInput: PrivateWriterReadsOptions["ephemeralInput"];
  private readonly failed: (cause: unknown) => void;
  private writerEvidenceCoordinate?: string;
  private readonly writerPostEvidence = new Map<string, SeenWriterPost>();
  private writerWork: Promise<void> = Promise.resolve();
  private writerReads = new Set<string>();
  private readonly writerSessionReadKeys = new Set<string>();
  private readonly writerSessionWindows = new Set<number>();
  private writerTransport?: AbortController;
  private writerTransportKey = "";
  private writerGapWork?: Promise<void>;
  private readonly pendingWriterWraps = new Set<string>();
  private pendingWriterBytes = 0;
  private archivedRead?: Promise<void>;
  private archiveCoordinate?: string;
  private archiveController?: AbortController;
  private archiveDirty = false;

  /** @param options What the reads use, persist through and emit to. */
  constructor(options: PrivateWriterReadsOptions) {
    this.channelId = options.channelId;
    this.opts = options;
    this.partition = options.partition;
    this.state = options.state;
    this.ledger = options.ledger;
    this.retention = options.retention;
    this.jobs = options.jobs;
    this.activity = options.activity;
    this.reads = options.reads;
    this.signers = options.signers;
    this.admissions = options.admissions;
    this.ephemeralInput = options.ephemeralInput;
    this.failed = options.failed;
  }

  private get channelKey(): ChannelKey {
    return this.state.channelKey;
  }

  private readable(): boolean {
    return this.state.readable();
  }

  /** Abort the writer/access transport. */
  abortTransport(): void {
    this.writerTransport?.abort();
  }

  /** Abort the writer/access transport and forget its source snapshot, so the next start re-reads. */
  stopTransport(): void {
    this.writerTransport?.abort();
    this.writerTransportKey = "";
  }

  /** Forget writer posts seen this session. */
  clearEvidence(): void {
    this.writerPostEvidence.clear();
  }

  /**
   * Take a live wrap addressed to the access plane or to an extra writer/held Chat source.
   *
   * @returns Whether the wrap belonged to one of them; others go to the ordinary live receiver.
   */
  ingest(event: NostrEvent): boolean {
    const authority = this.accessPlane();
    if (authority?.key.pk === event.pubkey) {
      const opened = openChannelAccess(event, authority.plane);
      if (opened && this.state.started) {
        this.enqueueWriterWrap(event, async () => {
          if (this.accessPlane()?.key.pk === opened.accessAddress) {
            await this.opts.writerChat?.receiveDelivery?.(opened);
          }
        });
      }
      return true;
    }
    const sources = this.extraChatSources(event.pubkey, true);
    if (sources.length) {
      for (const source of sources) {
        const opened = openChannelChat(event, source);
        if (!opened) continue;
        this.enqueueWriterWrap(event, async () => {
          const current = this.refreshChatSource(opened.source);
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
        await this.queueWriter(async () => {
          const read = this.refreshChatSource(chat.source);
          if (!read) return;
          await this.acceptWriterInput(wrap, { ...chat, source: read });
        });
      }
    } else if (wrap) await this.retainChat(info, decoded, wrap);
  }

  /** Resolve a private Chat draft with the held read key and the independent, current writer signing material. */
  routeWriterChat(draft: EventTemplate): RoutedChannelChat | undefined {
    if (!this.readable() || this.state.historical) return;
    const policy = this.opts.writerChat?.policy();
    if (!policy) return;
    const material = this.ledger.material();
    const committed = this.opts.authority.value.material;
    // A verified rotation can commit in the parent before this observer catches
    // up. Use the committed key so a send never returns to the retired plane.
    const held = committed.channels.find(({ id }) => id === this.channelId);
    if (!held) return;
    const keys = deriveChannelKeys(committed, held);
    const { ledger, judgment } = policy;
    const self = this.opts.pubkey;
    const permitted = self === judgment.owner ||
      (!judgment.isBanned(self) && judgment.isMember(self) && judgment.canSend(self, draft.kind) &&
        (!channelKindMoves(draft.kind) ||
          writerPostingAllowed(ledger, self, judgment.nowMs, judgment.departures(self))));
    const writer = ledger && ledger !== "unavailable" && ledger.activeWriter
      ? this.opts.writerChat?.postingMaterial(ledger.activeWriter.epoch)
      : undefined;
    return routeChannelChat(
      draft,
      material.community_id,
      this.channelId,
      material.root_epoch,
      self,
      {
        address: keys.current.pk,
        epoch: keys.epoch,
        convKey: keys.current.convKey,
        secret: keys.current.sk,
      },
      ledger,
      permitted,
      writer,
    );
  }

  refreshScopedWriters(): void {
    if (this.readable()) {
      this.opts.writerChat?.scopedAccess.refresh(this.channelId, this.partition.lease);
    }
  }

  /** Resolve one exact, still-readable private source for a durable writer review. Does not return signing keys. */
  readCapability(source: EnvelopeSource): ChannelChatReadKey | undefined {
    if (!this.readable()) return;
    const read = this.writerReadKeys(true).find((key) =>
      key.address === source.readAddress && key.epoch === source.readEpoch
    );
    if (!read) return;
    const beforeMs = Math.min(read.beforeMs ?? Infinity, source.beforeMs ?? Infinity);
    return {
      address: read.address,
      epoch: read.epoch,
      convKey: read.convKey.slice(),
      beforeMs: Number.isFinite(beforeMs) ? beforeMs : undefined,
    };
  }

  /** Authenticated, current-epoch writer posts already seen by this device, for manager closing stops. */
  knownWriterPosts(): readonly SeenWriterPost[] {
    const ledger = this.opts.writerChat?.policy()?.ledger;
    const active = ledger && ledger !== "unavailable" ? ledger.activeWriter : undefined;
    return active && this.writerEvidenceCoordinate === `${active.epoch}:${active.writer}`
      ? [...this.writerPostEvidence.values()]
      : [];
  }

  private noteWriterPost(chat: OpenChannelChat, judgment: ChannelChatJudgment): void {
    const ledger = judgment.ledger;
    const active = ledger && ledger !== "unavailable" ? ledger.activeWriter : undefined;
    const { source: { writer }, event: { rumor, author, ms } } = chat;
    if (
      !active || !writer || writer.writer !== active.writer || writer.epoch !== active.epoch ||
      ![9, 11, 1111, 3302].includes(rumor.kind) || ms > judgment.nowMs + 3_600_000 ||
      (active.certifier && !verifyWriterCertificate(
        readWriterCertificate(rumor.tags),
        judgment.communityId,
        this.channelId,
        active.epoch,
        author,
        active.certifier,
      ))
    ) return;
    const coordinate = `${active.epoch}:${active.writer}`;
    if (this.writerEvidenceCoordinate !== coordinate) {
      this.writerEvidenceCoordinate = coordinate;
      this.writerPostEvidence.clear();
    }
    if (ms > (this.writerPostEvidence.get(author)?.ms ?? -1)) {
      this.writerPostEvidence.set(author, {
        author,
        ms,
        writerAddress: active.writer,
        writerEpoch: active.epoch,
      });
    }
  }

  private queueWriter(task: () => Promise<void>): Promise<void> {
    const run = this.writerWork.then(async () => {
      if (!this.state.disposed) await task();
    });
    this.writerWork = run.catch(() => {});
    return this.jobs.track(run);
  }

  private enqueueWriterWrap(wrap: NostrEvent, task: () => Promise<void>): void {
    if (this.pendingWriterWraps.has(wrap.id)) return;
    const bytes = new TextEncoder().encode(JSON.stringify(wrap)).length;
    if (this.pendingWriterWraps.size >= 64 || this.pendingWriterBytes + bytes > 4 * 1024 * 1024) {
      this.failed(new Error("Private writer ingress overflow; history reconciliation required"));
      if (wrap.kind !== EPHEMERAL_GIFT_WRAP_KIND && !this.writerGapWork) {
        const job = this.jobs.track(this.writerWork.then(() => {
          if (!this.readable() || this.state.historical) return;
          this.writerTransportKey = "";
          this.writerReads.clear();
          this.startWriterReads();
        }));
        this.writerGapWork = job;
        void job.catch((error) => this.failed(error)).finally(() => {
          if (this.writerGapWork === job) this.writerGapWork = undefined;
        });
      }
      return;
    }
    this.pendingWriterWraps.add(wrap.id);
    this.pendingWriterBytes += bytes;
    void this.queueWriter(task).catch((cause) => this.failed(cause)).finally(() => {
      this.pendingWriterWraps.delete(wrap.id);
      this.pendingWriterBytes -= bytes;
    });
  }

  private writerReadKeys(historical: boolean): ChannelChatReadKey[] {
    if (this.state.historical) return historical ? this.archivedReadKeys() : [];
    const keys = deriveChannelKeys(this.opts.authority.value.material, this.channelKey);
    const result: ChannelChatReadKey[] = [{
      address: keys.current.pk,
      epoch: keys.epoch,
      convKey: keys.current.convKey,
    }];
    if (!historical) return result;
    for (const { key, epoch, retiredAt } of keys.held) {
      result.push({
        address: key.pk,
        epoch,
        convKey: key.convKey,
        beforeMs: retiredAt === undefined ? undefined : (retiredAt + 1) * 1000,
      });
    }
    for (const read of this.opts.writerChat?.readHistory?.() ?? []) {
      if (!result.some((key) => key.address === read.address && key.epoch === read.epoch)) {
        result.push({ ...read, secret: undefined });
      }
    }
    for (const read of this.archivedReadKeys()) {
      if (!result.some((key) => key.address === read.address && key.epoch === read.epoch)) result.push(read);
    }
    return result;
  }

  private archivedReadKeys(): ChannelChatReadKey[] {
    return archivedReadKeys(this.channelId, this.opts.authority.value.material);
  }

  startArchiveRead(): void {
    if (this.opts.historySync === "off" || this.state.disposed) return;
    const reads = this.archivedReadKeys();
    if (!reads.length) {
      this.archiveController?.abort();
      this.archiveCoordinate = undefined;
      return;
    }
    const policy = this.opts.writerChat?.policy();
    const ledger = policy?.ledger;
    const writers = this.state.historical && ledger && ledger !== "unavailable" ? ledger.windows : [];
    const coordinate = JSON.stringify([
      this.state.historical,
      reads.map(({ address, epoch, beforeMs, convKey }) => [address, epoch, beforeMs, bytesToHex(convKey)]),
      writers.map(({ writer, epoch }) => [writer, epoch]),
      this.reads.transport(),
    ]);
    if (this.archiveCoordinate === coordinate) return;
    if (this.archivedRead) {
      this.archiveDirty = true;
      this.archiveController?.abort();
      return;
    }
    this.archiveCoordinate = coordinate;
    const controller = new AbortController();
    this.archiveController = controller;
    this.activity.begin("archive");
    const job = this.jobs.track((async () => {
      for (const read of reads) {
        const key = { channelId: this.channelId, read };
        const sources: ChannelChatSource[] = [
          key,
          ...writers.map(({ writer, epoch }) => ({ ...key, writer: { writer, epoch } })),
        ];
        if (this.state.disposed || controller.signal.aborted) return;
        const authors = [...new Set(sources.map((source) => source.writer?.writer ?? read.address))];
        const info = this.sourceInfo(key);
        const batch = await this.jobs.schedule("history", (signal) =>
          streamAuthorBatch(
            {
              ...this.reads.context(signal),
              // Holds no key, so these reads wait for and answer no AUTH.
              signers: new StreamSigners(),
              route: async (_info, decoded, _report, wrap) => {
                if (signal.aborted || this.state.removalPending || !wrap) return;
                for (const candidate of sources) {
                  const source = this.refreshChatSource(candidate);
                  const chat = source && bindOpenedChannelChat(decoded, source);
                  if (!source || !chat || decoded.ms >= (source.read.beforeMs ?? Infinity)) continue;
                  if (this.opts.writerChat) await this.acceptWriterInput(wrap, chat);
                  else await this.retainChat(info, decoded, wrap, true);
                  break;
                }
              },
            },
            authors,
            new Map(authors.map((author) => [author, info])),
          ), controller.signal);
        if (batch.cancelled && this.archiveCoordinate === coordinate) this.archiveCoordinate = undefined;
        if (!batch.cancelled && !batch.complete) {
          this.failed(new Error("Private archive coverage incomplete: not every relay completed"));
          if (this.archiveCoordinate === coordinate) this.archiveCoordinate = undefined;
        }
      }
    })());
    this.archivedRead = job;
    void job.catch((error) => {
      if (this.archiveCoordinate === coordinate) this.archiveCoordinate = undefined;
      this.failed(error);
    }).finally(() => {
      this.archivedRead = undefined;
      this.archiveController = undefined;
      this.activity.end("archive");
      if (this.archiveDirty) {
        this.archiveDirty = false;
        this.startArchiveRead();
      }
    });
  }

  private extraChatSources(address: string, historical: boolean): ChannelChatSource[] {
    const policy = this.opts.writerChat?.policy();
    if (!policy) return [];
    const reads = this.writerReadKeys(historical);
    const ledger = policy.ledger;
    const windows = ledger && ledger !== "unavailable"
      ? ledger.windows.filter((window) => window.writer === address)
      : [];
    if (windows.length) {
      return windows.flatMap(({ writer, epoch }) =>
        reads.map((read) => ({
          channelId: this.channelId,
          read,
          writer: { writer, epoch },
        }))
      );
    }
    if (this.opts.writerChat?.readHistory?.().some((key) => key.address === address)) {
      return reads.filter((key) => key.address === address).map((read) => ({ channelId: this.channelId, read }));
    }
    return [];
  }

  accessPlane(): { plane: ChannelAccessPlane; key: ReturnType<typeof channelAccessGroupKey> } | undefined {
    if (this.state.historical || this.state.disposed || this.state.removalPending) return;
    if (!this.opts.writerChat?.receiveDelivery || !this.opts.writerChat.policy()) return;
    const material = this.ledger.material();
    const plane = {
      channelId: this.channelId,
      root: hexToBytes(material.community_root),
      rootEpoch: material.root_epoch,
    };
    return { plane, key: channelAccessGroupKey(plane.root, hexToBytes(this.channelId), plane.rootEpoch) };
  }

  writerAuthKey(address: string): ReturnType<typeof writerGroupKey> | undefined {
    if (this.state.historical || this.state.disposed || this.state.removalPending) return;
    const policy = this.opts.writerChat?.policy();
    const ledger = policy?.ledger;
    const active = ledger && ledger !== "unavailable" ? ledger.activeWriter : undefined;
    if (!policy || !active || active.writer !== address || active.root !== this.ledger.material().root_epoch) return;
    const self = this.opts.pubkey;
    if (
      self !== policy.judgment.owner &&
      (policy.judgment.isBanned(self) || !policy.judgment.isMember(self))
    ) return;
    const material = this.opts.writerChat?.postingMaterial(active.epoch);
    if (!material || material.secret.length !== 32) return;
    const key = writerGroupKey(material.secret, hexToBytes(this.channelId), active.epoch);
    return key.pk === address ? key : undefined;
  }

  readonly onWriterAuthRequired: StreamSigners["onAuthRequired"] = (ctx) =>
    this.signers().withTransientKey((pk) => this.writerAuthKey(pk), (address) => {
      if (this.state.disposed || this.state.historical || !this.state.leaseOpen) return false;
      // Conflicting authority can still overturn a prepared revoke; Chat/access AUTH cannot.
      return this.state.removalPending ? this.reads.plane(address)?.type === "rekey" : this.readable();
    })(ctx);

  /** Sync jobs register into `signers` and answer AUTH with its transient writer capability too. */
  readonly syncSigners: SyncSigners = this.writerSyncSigners(() => this.signers());

  /** A sync signer view over `held` whose AUTH answers include the active writer capability. */
  private writerSyncSigners(held: () => StreamSigners): SyncSigners {
    return {
      get: (pubkey) => held().get(pubkey),
      register: (keys) => held().register(keys),
      onAuthRequired: this.onWriterAuthRequired,
    };
  }

  private sourceInfo(source: ChannelChatSource): PlaneInfo {
    return {
      type: "channel",
      channelId: this.channelId,
      epoch: source.read.epoch,
      convKey: source.read.convKey,
      readAddress: source.read.address,
      writerEpoch: source.writer?.epoch,
      beforeMs: source.read.beforeMs,
      ...(source.read.beforeMs === undefined ? {} : { retiredAt: Math.ceil(source.read.beforeMs / 1000) - 1 }),
    };
  }

  private scopedEnvelope(
    info: PlaneInfo,
    decoded: DecodedEvent,
    wrap: NostrEvent,
  ): ReturnType<typeof envelopeFromDecoded> | undefined {
    const sources = envelopeSources(this.channelId, this.opts.authority.value, info, wrap);
    if (!sources.length) return;
    const expiration = info.type === "channel" ? rumorExpiration(decoded.rumor) : undefined;
    return envelopeFromDecoded(
      this.partition.lease.partition,
      wrap,
      decoded,
      {
        ...info,
        channelId: this.channelId,
        readAddress: info.type === "channel" ? info.readAddress ?? wrap.pubkey : undefined,
      },
      sources,
      [...getSeenRelays(wrap) ?? []].map((url) => ({ url, type: "returned" as const })),
      expiration === undefined ? undefined : { expiresAt: expiration },
    );
  }

  async persistScoped(
    info: PlaneInfo,
    decoded: DecodedEvent,
    wrap: NostrEvent,
    disposition?: "history" | "held",
    silent = false,
    validate: () => boolean = () => true,
  ): Promise<"stored" | "duplicate" | false> {
    const partition = this.partition;
    const envelope = this.scopedEnvelope(info, decoded, wrap);
    if (!envelope) return false;
    if (!disposition) {
      const result = await partition.add(envelope, { priority: "authority" });
      if (result.status !== "durable") {
        throw new Error(`Private channel envelope persistence ${result.status}: ${result.operationId}`);
      }
      return "stored";
    }
    const [prior] = (await partition.envelopes({ wrapIds: [wrap.id] }, { limit: 1 })).rows;
    if (!this.readable() || !validate()) return false;
    const bans = this.retention.bans;
    const settledBans = this.retention.settledBans;
    const hold = prior?.projection.disposition === "held" &&
      ((this.retention.gated && !settledBans) || bans.has(decoded.author) || settledBans?.has(decoded.author));
    const admitted = hold ? "held" : disposition;
    const existing = new Set(prior?.sources.map(sourceKey));
    const updates = envelope.sources.flatMap((source) => {
      const old = prior && sourceAdmission(prior, source);
      if (old?.disposition === "history" || old?.disposition === admitted) return [];
      return [{
        sourceKey: sourceKey(source),
        disposition: admitted,
        admittedHistory: admitted === "history" || old?.admittedHistory,
        silent: admitted === "history" && (silent || !!prior),
      }];
    });
    if (!updates.length) {
      const result = await partition.add(envelope);
      if (result.status !== "durable") {
        throw new Error(`Private channel envelope persistence ${result.status}: ${result.operationId}`);
      }
      return "duplicate";
    }
    const projection = projectSources(prior, updates);
    const expectedSourceRevision = prior
      ? prior.sourceRevision + Number(envelope.sources.some((source) => !existing.has(sourceKey(source))))
      : 0;
    const result = await partition.transition({
      put: [envelope],
      mark: [{
        wrapId: wrap.id,
        expectedRevision: prior?.projection.judgmentRevision ?? 0,
        expectedSourceRevision,
        projection,
      }],
    }, {
      stillCurrent: () =>
        this.readable() && validate() &&
        (prior?.projection.disposition !== "held" || admitted !== "history" ||
          (this.retention.bans === bans && this.retention.settledBans === settledBans)),
    });
    if (result.status !== "applied" || result.evicted.some(({ wrapId }) => wrapId === wrap.id)) return false;
    return prior || admitted === "held" ? "duplicate" : "stored";
  }

  private async retainChat(info: PlaneInfo, decoded: DecodedEvent, wrap: NostrEvent, silent = false): Promise<boolean> {
    if (!this.readable() || isRumorExpired(decoded.rumor) || decoded.ms > Date.now() + 3_600_000) return false;
    const validate = () =>
      this.writerReadKeys(true).some((read) =>
        read.address === (info.readAddress ?? wrap.pubkey) && read.epoch === info.epoch &&
        decoded.ms < (read.beforeMs ?? Infinity)
      );
    if (!validate()) return false;
    if (wrap.kind === EPHEMERAL_GIFT_WRAP_KIND) {
      if (this.retention.banned(decoded.author)) return false;
      this.ephemeralInput.next({ info, decoded });
      return true;
    }
    if (TIMED_CHAT.has(decoded.rumor.kind) && decoded.ms > Date.now()) {
      const authorBanned = () => this.retention.banned(decoded.author);
      if (authorBanned()) return false;
      await this.persistScoped(
        info,
        decoded,
        wrap,
        "held",
        false,
        () => !authorBanned() && validate(),
      );
      return false;
    }
    const retained = await this.persistScoped(info, decoded, wrap, "history", silent, validate);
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
      const [row] = (await this.partition.envelopes(
        { wrapIds: [wrapId] },
        { limit: 1 },
        { planeType: "channel", disposition: "history" },
      )).rows;
      if (row && this.readable() && this.visibleReadOrigin(row)) {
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
    const info = this.sourceInfo(chat.source);
    if (policy) this.noteWriterPost(chat, { ...policy.judgment, ledger: policy.ledger });
    if (wrap.kind === EPHEMERAL_GIFT_WRAP_KIND) {
      if (access.allowsTransient(this.channelId, chat)) this.ephemeralInput.next({ info, decoded: chat.event });
      return;
    }
    const envelope = this.scopedEnvelope(info, chat.event, wrap);
    if (!envelope) return;
    const outcome = await access.admit(envelope, this.partition.lease);
    if (outcome === "retry") throw new Error("Private writer evidence admission incomplete; retry required");
    if (outcome === "history" && this.readable()) this.notifyRetainedInput(info, chat.event);
    if (outcome === "history" || outcome === "silent") await this.notifyDurableInput(info, chat.event, wrap.id);
  }

  private refreshChatSource(prior: ChannelChatSource): ChannelChatSource | undefined {
    const read = this.writerReadKeys(true).find((candidate) =>
      candidate.address === prior.read.address && candidate.epoch === prior.read.epoch &&
      bytesToHex(candidate.convKey) === bytesToHex(prior.read.convKey)
    );
    if (!read) return;
    const beforeMs = Math.min(prior.read.beforeMs ?? Infinity, read.beforeMs ?? Infinity);
    return { ...prior, read: { ...read, beforeMs: Number.isFinite(beforeMs) ? beforeMs : undefined } };
  }

  /** Distinct read capability passes for writer (same address across independent private read epochs). */
  startWriterReads(): void {
    if (
      !this.state.started || this.state.disposed || this.state.historical || this.state.removalPending ||
      !this.opts.writerChat
    ) return;
    const policy = this.opts.writerChat.policy();
    const ledger = policy?.ledger;
    const history = this.opts.historySync !== "off";
    const currentRead = this.writerReadKeys(false)[0];
    this.writerSessionReadKeys.add(currentRead.address);
    const activeWriter = ledger && ledger !== "unavailable" ? ledger.activeWriter : undefined;
    if (activeWriter?.root === this.ledger.material().root_epoch) this.writerSessionWindows.add(activeWriter.epoch);
    const reads = this.writerReadKeys(true).filter(({ address }) => history || this.writerSessionReadKeys.has(address));
    const windows = ledger && ledger !== "unavailable"
      ? ledger.windows.filter(({ epoch }) => history || this.writerSessionWindows.has(epoch))
      : [];
    const access = this.accessPlane();
    const relays = this.reads.transport();
    const auth = ledger && ledger !== "unavailable" && ledger.activeWriter
      ? this.writerAuthKey(ledger.activeWriter.writer)
      : undefined;
    const signature = JSON.stringify([
      windows.map(({ writer, epoch }) => [writer, epoch]),
      reads.map(({ address, epoch }) => [address, epoch]),
      access?.key.pk,
      auth?.pk,
      relays,
    ]);
    if (signature === this.writerTransportKey) return;
    this.writerTransportKey = signature;
    this.writerTransport?.abort();
    const controller = new AbortController();
    this.writerTransport = controller;
    // Scoped signers are discarded with this exact source snapshot; no departed writer key stays in the registry.
    const signers = new StreamSigners();
    signers.register([...(auth ? [auth] : []), ...(access ? [access.key] : [])]);
    const scoped = this.writerSyncSigners(() => signers);
    const context = (signal: AbortSignal) => ({ ...this.reads.context(signal, relays), signers: scoped });
    let complete = true;
    const failed = (cause: unknown) => {
      complete = false;
      if (!controller.signal.aborted) this.failed(cause);
    };
    const readAccess = async () => {
      if (access) {
        const info: PlaneInfo = { type: "rekey", convKey: access.key.convKey };
        const batch = await this.jobs.schedule(
          "authority",
          (signal) =>
            streamAuthorBatch(
              {
                ...context(signal),
                route: async (_info, decoded, _report, incoming) => {
                  if (signal.aborted || this.accessPlane()?.key.pk !== access.key.pk) return;
                  const wrap = incoming ?? this.opts.eventStore.getEvent(decoded.wrapId);
                  const opened = wrap && openChannelAccess(wrap, access.plane);
                  if (opened) await this.opts.writerChat?.receiveDelivery?.(opened);
                },
              },
              [access.key.pk],
              new Map([[access.key.pk, info]]),
            ),
          controller.signal,
        );
        complete &&= batch.complete;
      }
    };
    const readChat = async () => {
      const groups: { read: ChannelChatReadKey; selected: typeof windows; current: boolean }[] = [];
      if (activeWriter?.root === this.ledger.material().root_epoch) {
        groups.push({
          read: currentRead,
          selected: windows.filter(({ epoch }) => epoch === activeWriter.epoch),
          current: true,
        });
      }
      for (const read of reads) {
        groups.push({
          read,
          selected: read.address === currentRead.address
            ? windows.filter(({ epoch }) =>
              epoch !== activeWriter?.epoch || activeWriter.root !== this.ledger.material().root_epoch
            )
            : windows,
          current: false,
        });
      }
      for (const { read, selected, current } of groups) {
        if (controller.signal.aborted) break;
        const sources = new Map<string, ChannelChatSource[]>();
        for (const { writer, epoch } of selected) {
          const candidates = sources.get(writer) ?? [];
          candidates.push({ channelId: this.channelId, read, writer: { writer, epoch } });
          sources.set(writer, candidates);
        }
        if (
          !current && history && this.opts.writerChat?.readHistory?.().some(({ address }) => address === read.address)
        ) {
          sources.set(read.address, [...sources.get(read.address) ?? [], { channelId: this.channelId, read }]);
        }
        const authors = [...sources.keys()];
        if (!authors.length) continue;
        const key = JSON.stringify([authors, read.address, read.epoch, auth?.pk, relays]);
        if (this.writerReads.has(key)) continue;
        const info = this.sourceInfo({ read, channelId: this.channelId });
        const batch = await this.jobs.schedule(
          current ? "current" : "history",
          (signal) =>
            streamAuthorBatch(
              {
                ...context(signal),
                route: async (_info, decoded, _report, incoming) => {
                  if (signal.aborted) return;
                  const wrap = incoming ?? this.opts.eventStore.getEvent(decoded.wrapId);
                  const expected = decoded.wrapAuthor ? sources.get(decoded.wrapAuthor) : undefined;
                  if (!expected) return;
                  await this.queueWriter(async () => {
                    if (signal.aborted) return;
                    for (const candidate of expected) {
                      const source = this.refreshChatSource(candidate);
                      const chat = source && bindOpenedChannelChat(decoded, source);
                      if (!chat) continue;
                      await this.acceptWriterInput(wrap, chat);
                      break;
                    }
                  });
                },
              },
              authors,
              new Map(authors.map((author) => [author, info])),
            ),
          controller.signal,
        ).catch((cause) => {
          failed(cause);
          return undefined;
        });
        if (batch?.complete) this.writerReads.add(key);
        else complete = false;
      }
    };
    // Current writer Chat progresses even when an access relay is waiting on AUTH.
    void this.jobs.track(Promise.all([readAccess().catch(failed), readChat().catch(failed)])).finally(() => {
      if (!complete && this.writerTransport === controller) this.writerTransportKey = "";
    });
  }

  visibleReadOrigin(row: StoredEnvelope): EnvelopeSource | undefined {
    if (row.plane.channelId !== this.channelId) return;
    return row.sources.find((source) => {
      const read = this.readCapability(source);
      return sourceAdmission(row, source)?.disposition === "history" && read && row.ms < (read.beforeMs ?? Infinity);
    });
  }
}

/** Decryption-only archived read keys the authority grants for `channelId` (`private_history`), never posting keys. */
export function archivedReadKeys(channelId: string, material: JoinMaterial): ChannelChatReadKey[] {
  return (material.private_history ?? []).flatMap((entry) => {
    if (
      entry.channel_id !== channelId || !/^[a-f0-9]{64}$/i.test(entry.address) ||
      !/^[a-f0-9]{64}$/i.test(entry.conv_key) || !Number.isSafeInteger(entry.epoch) || entry.epoch < 0
    ) return [];
    const cutoff = Math.min(
      entry.before_ms ?? Infinity,
      entry.retired_at === undefined ? Infinity : (entry.retired_at + 1) * 1000,
    );
    if (Number.isNaN(cutoff) || cutoff < 0) return [];
    return [{
      address: entry.address,
      epoch: entry.epoch,
      convKey: hexToBytes(entry.conv_key),
      beforeMs: Number.isFinite(cutoff) ? cutoff : undefined,
    }];
  });
}
