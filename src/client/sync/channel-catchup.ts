/** One logical channel may have several read/writer addresses; all share one admission slot. */
interface Waiting {
  key: string;
  lane: "current" | "history";
  priority: () => "foreground" | "background";
  signal: AbortSignal;
  start(): void;
}

interface Running {
  job: Waiting;
  controller: AbortController;
  preempted: boolean;
}

/**
 * Account-wide logical-channel admission, not a network/per-relay request budget.
 * Installed loaders own stalled relay deadlines, liveness, pagination and AUTH.
 * Slots stay held until admitted persistence drains, including after cancellation.
 */
export class ChannelCatchupScheduler {
  private readonly active = { current: new Map<string, number>(), history: new Map<string, number>() };
  private readonly waiting: Waiting[] = [];
  private readonly running = new Set<Running>();
  private readonly protectedBackground = new Set<string>();
  private preempting?: string;
  private foreground = 0;

  constructor(private readonly currentLimit = 4, private readonly historyLimit = 1) {}

  /** Run one bounded subjob, retaining its channel slot through physical write settlement. */
  run<T>(
    key: string,
    lane: "current" | "history",
    priority: () => "foreground" | "background",
    signal: AbortSignal,
    read: (signal: AbortSignal) => Promise<T>,
    paused?: () => void,
  ): Promise<T> {
    return new Promise<T>((resolve, reject) => {
      const cancel = () => {
        const index = this.waiting.indexOf(job);
        if (index < 0) return;
        this.waiting.splice(index, 1);
        signal.removeEventListener("abort", cancel);
        reject(signal.reason);
        this.pump();
      };
      const job: Waiting = {
        key,
        lane,
        priority,
        signal,
        start: () => {
          signal.removeEventListener("abort", cancel);
          const active = this.active[lane];
          active.set(key, (active.get(key) ?? 0) + 1);
          const controller = new AbortController();
          const attempt: Running = { job, controller, preempted: false };
          this.running.add(attempt);
          let work: Promise<T>;
          try {
            signal.throwIfAborted();
            work = read(AbortSignal.any([signal, controller.signal]));
          } catch (error) {
            work = Promise.reject(error);
          }
          const finish = (result: { value: T } | { error: unknown }) => {
            this.running.delete(attempt);
            const count = active.get(key)! - 1;
            if (count) active.set(key, count);
            else {
              active.delete(key);
              if (lane === "current") {
                this.protectedBackground.delete(key);
                if (this.preempting === key) this.preempting = undefined;
              }
            }
            // Only optional current work can be preempted. Reuse the original read factory after its
            // transport and admitted writes drain; no detached tails or source-resume mechanism.
            if (attempt.preempted && !signal.aborted) {
              paused?.();
              if (signal.aborted) reject(signal.reason);
              else {
                this.waiting.push(job);
                signal.addEventListener("abort", cancel, { once: true });
              }
            } else if ("error" in result) reject(result.error);
            else resolve(result.value);
            this.pump();
          };
          void work.then((value) => finish({ value }), (error) => finish({ error }));
        },
      };
      this.waiting.push(job);
      signal.addEventListener("abort", cancel, { once: true });
      if (signal.aborted) cancel();
      else this.pump();
    });
  }

  private preempt(): void {
    if (this.preempting || this.foreground >= 3 || this.active.current.size < this.currentLimit) return;
    const foreground = this.waiting.some((job) =>
      job.lane === "current" && job.priority() === "foreground" && !this.active.current.has(job.key)
    );
    if (!foreground) return;
    // Map insertion order rotates victims when their drained jobs are eventually re-admitted.
    for (const key of this.active.current.keys()) {
      if (this.protectedBackground.has(key)) continue;
      const jobs = [...this.running].filter(({ job }) => job.lane === "current" && job.key === key);
      if (!jobs.length || jobs.some(({ job }) => job.signal.aborted || job.priority() !== "background")) continue;
      this.preempting = key;
      for (const attempt of jobs) {
        attempt.preempted = true;
        attempt.controller.abort(new DOMException("Foreground channel catchup selected", "AbortError"));
      }
      return;
    }
  }

  private pump(): void {
    for (;;) {
      this.preempt();
      const eligible = this.waiting.filter(({ key, lane }) =>
        lane === "current" && key === this.preempting
          ? false
          : this.active[lane].has(key)
          ? this.active[lane].get(key)! < 2
          : this.active[lane].size < (lane === "current" ? this.currentLimit : this.historyLimit)
      );
      if (!eligible.length) return;
      const foreground = eligible.find((job) => job.lane === "current" && job.priority() === "foreground");
      const background = eligible.find((job) => job.lane === "current" && job.priority() === "background");
      const next = foreground && (!background || this.foreground < 3) ? foreground : background ?? eligible[0];
      if (next.lane === "current") {
        if (next === background && foreground && this.foreground >= 3) this.protectedBackground.add(next.key);
        this.foreground = next === foreground ? this.foreground + 1 : 0;
      }
      this.waiting.splice(this.waiting.indexOf(next), 1);
      next.start();
    }
  }
}
