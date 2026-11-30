import { readWriterCertificate, verifyWriterCertificate } from "../../../helpers/writers.ts";
import type { PrivateChannelWriterChat } from "../private-channel.ts";
import type { SeenWriterPost } from "../writer-backstop.ts";
import type { ChannelChatJudgment, OpenChannelChat } from "../../../helpers/channel-chat.ts";

/**
 * Authenticated posts this device saw under the active writer window, kept per author (latest only) so a manager can
 * name closing stops. A new active window replaces the evidence of the previous one.
 */
export class WriterPostEvidence {
  private coordinate?: string;
  private readonly posts = new Map<string, SeenWriterPost>();

  /**
   * @param channelId The channel the posts belong to.
   * @param writerChat The writer policy whose active window the evidence must match.
   */
  constructor(
    private readonly channelId: string,
    private readonly writerChat: Pick<PrivateChannelWriterChat, "policy"> | undefined,
  ) {}

  /** Authenticated, current-epoch writer posts already seen by this device, for manager closing stops. */
  known(): readonly SeenWriterPost[] {
    const ledger = this.writerChat?.policy()?.ledger;
    const active = ledger && ledger !== "unavailable" ? ledger.activeWriter : undefined;
    return active && this.coordinate === `${active.epoch}:${active.writer}` ? [...this.posts.values()] : [];
  }

  /** Record `chat` when it is a timely, certified post through the active writer window. */
  note(chat: OpenChannelChat, judgment: ChannelChatJudgment): void {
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
    if (this.coordinate !== coordinate) {
      this.coordinate = coordinate;
      this.posts.clear();
    }
    if (ms > (this.posts.get(author)?.ms ?? -1)) {
      this.posts.set(author, {
        author,
        ms,
        writerAddress: active.writer,
        writerEpoch: active.epoch,
      });
    }
  }

  /** Forget writer posts seen this session. */
  clear(): void {
    this.posts.clear();
  }
}
