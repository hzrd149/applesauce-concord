import type { Paths } from "../paths.ts";
import { type DaemonSession, emptySession } from "./main.ts";

/** Build the daemon session for a data directory. */
export function createSession(_paths: Paths): DaemonSession {
  return emptySession();
}
