import type { NostrEvent } from "applesauce-core/helpers/event";
import { bytesToHex } from "@noble/hashes/utils.js";
import type { PlaneInfo } from "../../../helpers/keys.ts";
import type { DecodedEvent } from "../../../types.ts";
import { StreamSigners } from "../../runtime/auth.ts";
import { streamAuthorBatch } from "../../sync/sync-stream.ts";
import type { PrivateChannelWriterChat } from "../private-channel.ts";
import { bindOpenedChannelChat, type ChannelChatSource, type OpenChannelChat } from "../../../helpers/channel-chat.ts";
import type { PrivateHistoryActivity } from "./history-activity.ts";
import type { PrivateChannelJobs } from "./jobs.ts";
import type { PrivateReadKeys } from "./read-keys.ts";
import type { PrivateChannelScope } from "./scope.ts";
import type { PrivateChannelState } from "./state.ts";
import type { PrivateSyncReads } from "./sync-workers.ts";
import { type HistoryCheckpoints, historyReadScope } from "../../sync/history-checkpoints.ts";

/** What {@link PrivateArchiveRead} reads with and admits through. */
export interface PrivateArchiveReadOptions
  extends Pick<PrivateChannelScope, "channelId" | "historySync" | "sync" | "failed"> {
  readonly checkpoints?: HistoryCheckpoints;
  /** Roles v2 restricted Chat policy; its writer windows are read too once the engine is historical. */
  readonly writerChat?: Pick<PrivateChannelWriterChat, "policy">;
  readonly state: Readonly<Pick<PrivateChannelState, "disposed" | "historical" | "removalPending">>;
  readonly keys: Pick<PrivateReadKeys, "archived" | "refresh" | "sourceInfo">;
  /** Admit an archived arrival: through writer admission when the channel has writer policy, else plain retention. */
  readonly admit: {
    accept(wrap: NostrEvent | undefined, chat: OpenChannelChat): Promise<void>;
    retain(info: PlaneInfo, decoded: DecodedEvent, wrap: NostrEvent, silent: boolean): Promise<boolean>;
  };
  readonly jobs: Pick<PrivateChannelJobs, "track" | "read" | "signal">;
  /** Keeps `historySyncing$` true while the archive read runs. */
  readonly activity: Pick<PrivateHistoryActivity, "begin" | "end">;
  readonly reads: Pick<PrivateSyncReads, "context" | "transport">;
}

/**
 * The read-only history pass over archived `private_history` grants. One pass runs at a time per coordinate (keys,
 * writer windows, transport); a changed coordinate aborts the running pass and starts again once it settles.
 */
export class PrivateArchiveRead {
  private running?: Promise<void>;
  private coordinate?: string;
  private controller?: AbortController;
  private dirty = false;
  private manualHistory = false;

  /** @param options What the archive pass reads with and admits through. */
  constructor(private readonly options: PrivateArchiveReadOptions) {}

  /** Explicitly repeat the optional archive pass without dropping retained messages. */
  retryHistory(): void {
    this.manualHistory = true;
    this.coordinate = undefined;
    this.start();
  }

  /** Start, restart or keep the archive pass for the current coordinate. */
  start(): void {
    const { state, keys, writerChat, reads: syncReads, jobs, activity, admit, channelId } = this.options;
    if (this.options.sync?.get(channelId).history === false) {
      this.controller?.abort();
      this.coordinate = undefined;
      return;
    }
    if ((this.options.historySync === "off" && !this.manualHistory) || state.disposed) return;
    const reads = keys.archived();
    if (!reads.length) {
      this.controller?.abort();
      this.coordinate = undefined;
      return;
    }
    const policy = writerChat?.policy();
    const ledger = policy?.ledger;
    const writers = state.historical && ledger && ledger !== "unavailable" ? ledger.windows : [];
    const coordinate = JSON.stringify([
      state.historical,
      reads.map(({ address, epoch, beforeMs, convKey }) => [address, epoch, beforeMs, bytesToHex(convKey)]),
      writers.map(({ writer, epoch }) => [writer, epoch]),
      syncReads.transport(),
    ]);
    if (this.coordinate === coordinate) return;
    if (this.running) {
      this.dirty = true;
      this.controller?.abort();
      return;
    }
    this.coordinate = coordinate;
    const controller = new AbortController();
    this.controller = controller;
    activity.begin("archive");
    const job = jobs.track((async () => {
      for (const read of reads) {
        const key = { channelId, read };
        const sources: ChannelChatSource[] = [
          key,
          ...writers.map(({ writer, epoch }) => ({ ...key, writer: { writer, epoch } })),
        ];
        if (state.disposed || controller.signal.aborted) return;
        const authors = [...new Set(sources.map((source) => source.writer?.writer ?? read.address))];
        const info = keys.sourceInfo(key);
        const run = (parent: AbortSignal) => {
          const acquire = (parent: AbortSignal) =>
            jobs.read((signal) =>
              streamAuthorBatch(
                {
                  ...syncReads.context(signal),
                  // Holds no key, so these reads wait for and answer no AUTH.
                  signers: new StreamSigners(),
                  route: async (_info, decoded, _report, wrap) => {
                    if (signal.aborted || state.removalPending || !wrap) return;
                    for (const candidate of sources) {
                      const source = keys.refresh(candidate);
                      const chat = source && bindOpenedChannelChat(decoded, source);
                      if (!source || !chat || decoded.ms >= (source.read.beforeMs ?? Infinity)) continue;
                      if (writerChat) await admit.accept(wrap, chat);
                      else await admit.retain(info, decoded, wrap, true);
                      break;
                    }
                  },
                },
                authors,
                new Map(authors.map((author) => [author, info])),
              ), parent);
          return this.options.sync
            ? this.options.sync.run(channelId, "history", parent, acquire, `archive:${read.address}`)
            : acquire(parent);
        };
        const batch = this.options.checkpoints
          ? await this.options.checkpoints.run(
            `archive:${authors.map((author) => historyReadScope(author, info)).sort().join(":")}:${
              writers.map(({ writer, epoch }) => `${writer}:${epoch}`).sort().join(":")
            }`,
            AbortSignal.any([controller.signal, jobs.signal]),
            run,
          )
          : await run(controller.signal);
        if (!batch) continue;
        if (batch.cancelled && this.coordinate === coordinate) this.coordinate = undefined;
        if (!batch.cancelled && !batch.complete) {
          this.options.failed(new Error("Private archive coverage incomplete: not every relay completed"));
          if (this.coordinate === coordinate) this.coordinate = undefined;
        }
      }
    })());
    this.running = job;
    void job.catch((error) => {
      if (this.coordinate === coordinate) this.coordinate = undefined;
      this.options.failed(error);
    }).finally(() => {
      this.running = undefined;
      this.controller = undefined;
      activity.end("archive");
      if (this.dirty) {
        this.dirty = false;
        this.start();
      }
    });
  }
}
