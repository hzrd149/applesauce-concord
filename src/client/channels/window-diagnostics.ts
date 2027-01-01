import { logger } from "../../logger.ts";

const log = logger.extend("window");

/** Only retain known source locations. Exception names, messages and paths can contain private data. */
export function windowErrorSummary(error: unknown): string {
  if (!(error instanceof Error)) return "unknown";
  const kind = error instanceof TypeError
    ? "TypeError"
    : error instanceof RangeError
    ? "RangeError"
    : error instanceof SyntaxError
    ? "SyntaxError"
    : "Error";
  const frames = typeof error.stack === "string" ? error.stack.slice(0, 8192).split("\n").slice(1) : [];
  const locations = frames.flatMap((line) => {
    const match =
      /^\s+at .*\/(envelope-timeline|timeline-resident-queries|channel-visibility|sqlite\/(?:backend|native))\.ts:(\d{1,6}):(\d{1,6})\)?$/
        .exec(line);
    return match ? [`${match[1]}:${match[2]}:${match[3]}`] : [];
  });
  return [kind, ...locations.slice(0, 3)].join(" ");
}

/** Trace local read failures without forwarding arbitrary storage errors to debug sinks. */
export function logWindowFailure(
  channelId: string,
  error: unknown,
  stage: "candidates" | "effects" | "projection",
  attempts: number,
  elapsedMs: number,
  staleRetries: number,
  changes: number,
): void {
  try {
    if (!log.enabled) return;
    log(
      "channel=%s stage=%s attempt=%d elapsedMs=%d staleRetries=%d changes=%d %s",
      channelId.slice(0, 8),
      stage,
      attempts,
      elapsedMs,
      staleRetries,
      changes,
      windowErrorSummary(error),
    );
  } catch {
    // A throwing stack getter or debug sink must not interrupt retries.
  }
}
