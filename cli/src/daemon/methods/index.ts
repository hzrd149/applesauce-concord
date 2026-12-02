import type { Handlers } from "../main.ts";
import type { SessionAccess } from "../session.ts";
import { channelHandlers } from "./channel.ts";
import { communityHandlers } from "./community.ts";
import { inviteHandlers } from "./invite.ts";
import { watchHandlers } from "./watch.ts";

/** Every handler that needs a running client. */
export function clientHandlers(session: SessionAccess): Handlers {
  return {
    ...communityHandlers(session),
    ...channelHandlers(session),
    ...inviteHandlers(session),
    ...watchHandlers(session),
  };
}
