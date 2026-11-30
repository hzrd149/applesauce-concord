import { type Debugger, logger as coreLogger } from "applesauce-core";

/** The `applesauce:concord` namespace root every module and per-instance `??`
 *  fallback derives from (D-01). Extends the shared `applesauce-core` base
 *  logger rather than starting a new `debug` instance. */
export const logger: Debugger = coreLogger.extend("concord");

/** Render a failure as one short line without inspecting arbitrary objects or including stacks. */
export function errorMessage(error: unknown): string {
  let message: string;
  if (typeof error === "string") message = error;
  else if (error && typeof error === "object" && "message" in error && typeof error.message === "string") {
    message = error.message;
  } else if (error == null || typeof error === "object" || typeof error === "function") {
    message = "Unknown error";
  } else message = String(error);
  return message.replace(/\s+/g, " ").trim().slice(0, 240) || "Unknown error";
}
