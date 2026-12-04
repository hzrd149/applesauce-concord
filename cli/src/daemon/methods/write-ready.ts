/**
 * Chat writes wait on their own channel's readiness, not the whole community's authority (#design 8fe5f0ba, slice
 * C). The library's `writeReadiness$` is advisory and every write rechecks before dispatch, so a write refused with
 * `ConcordChannelNotReadyError` (which promises nothing was published) waits again and retries within one deadline.
 * Any other failure is the caller's: never resent.
 */
import {
  type ConcordChannel,
  ConcordChannelNotReadyError,
  type ConcordChannelWriteAction,
  type ConcordChannelWriteReadiness,
} from "@applesauce/concord/client";
import { filter, firstValueFrom, map, type Observable, tap, timeout } from "rxjs";
import { CliError } from "../../rpc/errors.ts";
import type { HandlerContext } from "../server.ts";

/** How long a chat write waits for its channel, in all, before giving up. */
export const WRITE_WAIT_MS = 60_000;
/** Only a wait that lasts this long gets a progress note, so warm writes stay quiet. */
const NOTE_AFTER_MS = 1_000;

const EXPLAIN: Record<string, string> = {
  loading: "loading the channel's state",
  authority: "waiting for the channel's permissions to verify",
  "read-key": "waiting for the channel's key",
  "writer-key": "waiting for this account's writer key",
};

type Readiness = Pick<ConcordChannel, "id" | "writeReadiness$">;
type Context = Pick<HandlerContext, "progress"> | undefined;

/**
 * Resolve once the channel reports `action` ready, or reports a refusal no wait will change (`denied`,
 * `unavailable`): the write itself then fails with the library's own reason. Rejects with NOT_READY after `ms`.
 */
export async function whenWritable(
  channel: Readiness,
  action: ConcordChannelWriteAction,
  ctx: Context,
  ms: number = WRITE_WAIT_MS,
): Promise<void> {
  let last: ConcordChannelWriteReadiness | undefined;
  const note = setTimeout(() => {
    const reason = last && !last.ready ? last.reason : "loading";
    ctx?.progress(`${EXPLAIN[reason] ?? "waiting for the channel"} before writing`);
  }, NOTE_AFTER_MS);
  const readiness$: Observable<ConcordChannelWriteReadiness> = channel.writeReadiness$(action);
  await firstValueFrom(
    readiness$.pipe(
      tap((state) => last = state),
      filter((state) => state.ready || state.reason === "denied" || state.reason === "unavailable"),
      map(() => undefined),
      timeout({ first: ms }),
    ),
  ).finally(() => clearTimeout(note)).catch((error) => {
    if ((error as Error).name !== "TimeoutError") throw error;
    const reason = last && !last.ready ? last.reason : "unknown";
    throw new CliError(
      "NOT_READY",
      `The channel is not ready for writes after ${Math.round(ms / 1000)}s (${reason}); nothing was published`,
      "Check `concord community info` and retry.",
    );
  });
}

/**
 * Wait for the channel, then write. A `ConcordChannelNotReadyError` (nothing published) waits again and retries,
 * within the same overall deadline; every other error is thrown as is.
 */
export async function writeWhenReady<T>(
  channel: Readiness,
  action: ConcordChannelWriteAction,
  ctx: Context,
  write: () => Promise<T>,
  ms: number = WRITE_WAIT_MS,
): Promise<T> {
  const deadline = Date.now() + ms;
  for (;;) {
    await whenWritable(channel, action, ctx, Math.max(0, deadline - Date.now()));
    try {
      return await write();
    } catch (error) {
      if (!(error instanceof ConcordChannelNotReadyError) || Date.now() >= deadline) throw error;
      ctx?.progress(`${EXPLAIN[error.reason] ?? "the channel became unready"}; retrying`);
    }
  }
}
