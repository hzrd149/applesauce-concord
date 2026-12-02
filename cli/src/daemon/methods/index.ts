import type { Handlers } from "../main.ts";
import type { SessionAccess } from "../session.ts";

/** Every handler that needs a running client. */
export function clientHandlers(_session: SessionAccess): Handlers {
  return {};
}
