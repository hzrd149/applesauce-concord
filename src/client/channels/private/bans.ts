import type { Observable, Subscription } from "rxjs";

/**
 * The plain (no writer policy) ban snapshots of one private channel: the current display bans and the settled ban
 * decisions. Holds, admissions and retention passes read them; only {@link watch} writes them.
 */
export class PrivateChannelBans {
  private current: ReadonlySet<string> = new Set();
  private settled?: ReadonlySet<string>;
  private banSub?: Subscription;
  private settledBanSub?: Subscription;

  /**
   * @param enabled False for a channel with writer policy, whose ChannelAccess judges bans itself.
   * @param gated A live `bans` stream was supplied, so promotion waits for a settled snapshot.
   */
  constructor(private readonly enabled: boolean, readonly gated: boolean) {}

  /** The current display bans. */
  get bans(): ReadonlySet<string> {
    return this.current;
  }

  /** The settled ban decisions, or undefined while unsettled. */
  get settledBans(): ReadonlySet<string> | undefined {
    return this.settled;
  }

  /** Whether `author` is banned by the current or settled snapshot. */
  banned(author: string): boolean {
    return this.current.has(author) || this.settled?.has(author) === true;
  }

  /**
   * Follow the ban streams. Does nothing for a channel with writer policy.
   *
   * @param bans The current display bans.
   * @param settledBans The settled ban decisions.
   * @param changed Runs after each snapshot change.
   */
  watch(
    bans: Observable<ReadonlySet<string>>,
    settledBans: Observable<ReadonlySet<string> | undefined> | undefined,
    changed: () => void,
  ): void {
    if (!this.enabled) return;
    this.banSub = bans.subscribe((next) => {
      this.current = next;
      changed();
    });
    this.settledBanSub = settledBans?.subscribe((next) => {
      this.settled = next;
      changed();
    });
  }

  /** Stop following the ban streams. */
  unsubscribe(): void {
    this.banSub?.unsubscribe();
    this.settledBanSub?.unsubscribe();
  }
}
