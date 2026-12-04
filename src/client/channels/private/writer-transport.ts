import type { EventStore } from "applesauce-core";
import type { NostrEvent } from "applesauce-core/helpers/event";
import type { PlaneInfo } from "../../../helpers/keys.ts";
import { StreamSigners } from "../../runtime/auth.ts";
import { streamAuthorBatch } from "../../sync/sync-stream.ts";
import { openChannelAccess } from "../access-delivery.ts";
import type { PrivateChannelWriterChat } from "../private-channel.ts";
import {
  bindOpenedChannelChat,
  type ChannelChatReadKey,
  type ChannelChatSource,
  type OpenChannelChat,
} from "../../../helpers/channel-chat.ts";
import type { PrivateChannelJobs } from "./jobs.ts";
import type { PrivateReadKeys } from "./read-keys.ts";
import type { PrivateRekeyLedger } from "./rekey-ledger.ts";
import type { PrivateChannelScope } from "./scope.ts";
import type { PrivateChannelState } from "./state.ts";
import type { PrivateSyncReads } from "./sync-workers.ts";
import type { PrivateWriterCapability } from "./writer-capability.ts";
import type { PrivateWriterQueue } from "./writer-queue.ts";
import { type HistoryCheckpoints, historyReadScope } from "../../sync/history-checkpoints.ts";

/** What {@link PrivateWriterTransport} reads from relays with and admits through. */
export interface PrivateWriterTransportOptions
  extends Pick<PrivateChannelScope, "channelId" | "historySync" | "sync" | "failed"> {
  /** Roles v2 restricted Chat policy; the transport runs only when present. */
  readonly writerChat?: Pick<PrivateChannelWriterChat, "policy" | "readHistory" | "receiveDelivery">;
  readonly state: Readonly<
    Pick<PrivateChannelState, "disposed" | "historical" | "removalPending" | "started" | "readable">
  >;
  readonly ledger: Pick<PrivateRekeyLedger, "material">;
  readonly keys: Pick<PrivateReadKeys, "readKeys" | "refresh" | "sourceInfo">;
  readonly capability: Pick<PrivateWriterCapability, "accessPlane" | "writerAuthKey" | "signersOver">;
  /** The serial admission lane writer arrivals join. */
  readonly queue: Pick<PrivateWriterQueue, "queue">;
  /** Admit one bound writer Chat arrival. */
  readonly admit: { accept(wrap: NostrEvent | undefined, chat: OpenChannelChat): Promise<void> };
  readonly jobs: Pick<PrivateChannelJobs, "track" | "read" | "signal">;
  readonly reads: Pick<PrivateSyncReads, "context" | "transport">;
  /** The shared wrap store, for wraps a sync job routed by id. */
  readonly eventStore: Pick<EventStore, "getEvent">;
  readonly checkpoints?: HistoryCheckpoints;
}

/**
 * The relay reads of a writer-policy channel's extra sources: the access plane and every writer window under every
 * held read key. One snapshot of sources runs at a time; a changed snapshot aborts and replaces it, and sources that
 * completed under it are not read again.
 */
export class PrivateWriterTransport {
  private controller?: AbortController;
  private snapshot = "";
  private readonly completed = new Set<string>();
  private readonly sessionReadKeys = new Set<string>();
  private readonly sessionWindows = new Set<number>();
  private work: Promise<void> = Promise.resolve();
  private manualHistory = false;

  /** @param options What the transport reads with and admits through. */
  constructor(private readonly options: PrivateWriterTransportOptions) {}

  /** Repeat optional historical sources after an explicit retry request. */
  retryHistory(): void {
    this.manualHistory = true;
    this.controller?.abort();
    void this.options.jobs.track(this.work.then(() => {
      this.snapshot = "";
      this.completed.clear();
      this.start();
    }));
  }

  /** Abort the running reads. */
  abort(): void {
    this.controller?.abort();
  }

  /** Abort the running reads and forget their source snapshot, so the next start re-reads. */
  stop(): void {
    this.controller?.abort();
    this.snapshot = "";
  }

  /** Read every source again, including ones already completed: live ingress dropped some of their wraps. */
  async resync(): Promise<void> {
    if (
      !this.options.state.readable() || this.options.state.historical ||
      this.options.sync?.get(this.options.channelId).current === false
    ) return;
    // Overflow must not cancel the read already repairing the same sources.
    await this.work;
    if (!this.options.state.readable() || this.options.state.historical || this.options.state.disposed) return;
    this.snapshot = "";
    this.completed.clear();
    this.start();
    await this.work;
  }

  /** Distinct read capability passes for writer (same address across independent private read epochs). */
  start(): void {
    const { state, writerChat, ledger: rekeys, keys, capability, jobs, reads: syncReads, eventStore } = this.options;
    if (state.historical || state.removalPending || state.disposed || !state.started || !writerChat) return;
    const policy = writerChat.policy();
    const ledger = policy?.ledger;
    const syncPolicy = this.options.sync?.get(this.options.channelId);
    const history = syncPolicy?.history ?? (this.options.historySync !== "off" || this.manualHistory);
    const currentRead = keys.readKeys(false)[0];
    this.sessionReadKeys.add(currentRead.address);
    const activeWriter = ledger && ledger !== "unavailable" ? ledger.activeWriter : undefined;
    if (activeWriter?.root === rekeys.material().root_epoch) this.sessionWindows.add(activeWriter.epoch);
    const reads = keys.readKeys(true).filter(({ address }) => history || this.sessionReadKeys.has(address));
    const windows = ledger && ledger !== "unavailable"
      ? ledger.windows.filter(({ epoch }) => history || this.sessionWindows.has(epoch))
      : [];
    const access = capability.accessPlane();
    const relays = syncReads.transport();
    const auth = ledger && ledger !== "unavailable" && ledger.activeWriter
      ? capability.writerAuthKey(ledger.activeWriter.writer)
      : undefined;
    const signature = JSON.stringify([
      windows.map(({ writer, epoch }) => [writer, epoch]),
      reads.map(({ address, epoch }) => [address, epoch]),
      access?.key.pk,
      auth?.pk,
      relays,
      syncPolicy?.current,
      history,
    ]);
    if (signature === this.snapshot) return;
    this.snapshot = signature;
    this.controller?.abort();
    const controller = new AbortController();
    this.controller = controller;
    // Scoped signers are discarded with this exact source snapshot; no departed writer key stays in the registry.
    const signers = new StreamSigners({
      logger: syncReads.context(controller.signal, relays).logger.extend("auth"),
    });
    signers.register([...(auth ? [auth] : []), ...(access ? [access.key] : [])]);
    const scoped = capability.signersOver(
      () => signers,
      [...windows.map(({ writer }) => writer), ...(auth ? [auth.pk] : [])],
    );
    const context = (signal: AbortSignal) => ({ ...syncReads.context(signal, relays), signers: scoped });
    let complete = true;
    const failed = (cause: unknown) => {
      complete = false;
      if (!controller.signal.aborted) this.options.failed(cause);
    };
    const readAccess = async () => {
      if (access) {
        const info: PlaneInfo = { type: "rekey", convKey: access.key.convKey };
        const batch = await jobs.read(
          (signal) =>
            streamAuthorBatch(
              {
                ...context(signal),
                route: async (_info, decoded, _report, incoming) => {
                  if (signal.aborted || capability.accessPlane()?.key.pk !== access.key.pk) return;
                  const wrap = incoming ?? eventStore.getEvent(decoded.wrapId);
                  const opened = wrap && openChannelAccess(wrap, access.plane);
                  if (opened) await writerChat.receiveDelivery?.(opened);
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
      if (activeWriter?.root === rekeys.material().root_epoch) {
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
              epoch !== activeWriter?.epoch || activeWriter.root !== rekeys.material().root_epoch
            )
            : windows,
          current: false,
        });
      }
      for (const { read, selected, current } of groups) {
        if (current ? syncPolicy?.current === false : !history) continue;
        if (controller.signal.aborted) break;
        const sources = new Map<string, ChannelChatSource[]>();
        for (const { writer, epoch } of selected) {
          const candidates = sources.get(writer) ?? [];
          candidates.push({ channelId: this.options.channelId, read, writer: { writer, epoch } });
          sources.set(writer, candidates);
        }
        if (!current && history && writerChat.readHistory?.().some(({ address }) => address === read.address)) {
          sources.set(read.address, [...sources.get(read.address) ?? [], { channelId: this.options.channelId, read }]);
        }
        const authors = [...sources.keys()];
        if (!authors.length) continue;
        const key = JSON.stringify([authors, read.address, read.epoch, auth?.pk, relays]);
        if (this.completed.has(key)) continue;
        const info = keys.sourceInfo({ read, channelId: this.options.channelId });
        const run = (parent: AbortSignal) => {
          const acquire = (parent: AbortSignal) =>
            jobs.read(
              (signal) =>
                streamAuthorBatch(
                  {
                    ...context(signal),
                    route: async (_info, decoded, _report, incoming) => {
                      if (signal.aborted) return;
                      const wrap = incoming ?? eventStore.getEvent(decoded.wrapId);
                      const expected = decoded.wrapAuthor ? sources.get(decoded.wrapAuthor) : undefined;
                      if (!expected) return;
                      await this.options.queue.queue(async () => {
                        if (signal.aborted) return;
                        for (const candidate of expected) {
                          const source = keys.refresh(candidate);
                          const chat = source && bindOpenedChannelChat(decoded, source);
                          if (!chat) continue;
                          await this.options.admit.accept(wrap, chat);
                          break;
                        }
                      });
                    },
                  },
                  authors,
                  new Map(authors.map((author) => [author, info])),
                ),
              parent,
            );
          return this.options.sync
            ? this.options.sync.run(
              this.options.channelId,
              current ? "current" : "history",
              parent,
              acquire,
              current ? authors[0] : `writer:${read.address}`,
            )
            : acquire(parent);
        };
        const batch = await (!current && this.options.checkpoints
          ? this.options.checkpoints.run(
            `writer:${authors.map((author) => historyReadScope(author, info)).sort().join(":")}:${
              selected.map(({ writer, epoch }) => `${writer}:${epoch}`).sort().join(":")
            }`,
            AbortSignal.any([controller.signal, jobs.signal]),
            run,
          )
          : run(controller.signal)).catch((cause) => {
            failed(cause);
            return undefined;
          });
        if (batch?.complete) this.completed.add(key);
        else complete = false;
      }
    };
    // Current writer Chat progresses even when an access relay is waiting on AUTH.
    this.work = jobs.track(Promise.all([readAccess().catch(failed), readChat().catch(failed)])).then(() => {
      if (!complete && this.controller === controller) this.snapshot = "";
    });
  }
}
