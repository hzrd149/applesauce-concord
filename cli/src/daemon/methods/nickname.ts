import type { ConcordCommunity } from "@applesauce/concord/client";
import { CliError } from "../../rpc/errors.ts";
import type { NicknameDto } from "../../rpc/types.ts";
import { toNpub } from "../../signer.ts";
import type { Handlers } from "../main.ts";
import { resolveCommunity, resolveMember } from "../resolve.ts";
import type { SessionAccess } from "../session.ts";
import { whenAuthoritative } from "./community.ts";

/** CORD-04 §10 keeps the first 32 characters of a nickname. */
const MAX_NICKNAME = 32;

function nicknameDto(community: ConcordCommunity, pubkey: string): NicknameDto {
  return { pubkey, npub: toNpub(pubkey) ?? pubkey, nickname: community.nickname(pubkey) };
}

/** Community nickname handlers. */
export function nicknameHandlers(session: SessionAccess): Handlers {
  return {
    "nickname.get": async ({ community: ref, member }) => {
      const client = await session.client();
      const community = resolveCommunity(client, ref);
      return nicknameDto(community, member ? resolveMember(member) : client.pubkey);
    },
    "nickname.set": async ({ community: ref, name, member }, ctx) => {
      const client = await session.client();
      const community = resolveCommunity(client, ref);
      const pubkey = member ? resolveMember(member) : client.pubkey;
      const trimmed = name.trim();
      if ([...trimmed].length > MAX_NICKNAME) {
        throw new CliError("BAD_REQUEST", `Nicknames are at most ${MAX_NICKNAME} characters`);
      }
      await whenAuthoritative(community, ctx);
      try {
        await community.setNickname(trimmed, pubkey, { signal: ctx.signal });
      } catch (error) {
        const message = (error as Error).message;
        if (/permission|timed out|cannot rename/i.test(message)) {
          throw new CliError(
            "PERMISSION",
            message,
            pubkey === client.pubkey
              ? "Your roles need CHANGE_NICKNAME."
              : "Renaming others needs MANAGE_NICKNAMES and a higher rank.",
          );
        }
        throw new CliError("BAD_REQUEST", `Nickname change failed: ${message}`);
      }
      return { ...nicknameDto(community, pubkey), nickname: trimmed || undefined };
    },
  };
}
