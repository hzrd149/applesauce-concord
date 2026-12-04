import { Command } from "@cliffy/command";
import { withDaemon } from "../context.ts";
import { fields, output, short, shortNpub, table, time } from "../output.ts";
import { CliError } from "../rpc/errors.ts";
import type { InviteDto } from "../rpc/types.ts";

/** Parse `30m`, `24h`, `7d`, `2w` or an ISO date into a unix-seconds expiry. */
export function parseExpiry(input: string, now: number = Date.now()): number {
  const match = /^(\d+)\s*([mhdw])$/.exec(input.trim());
  if (match) {
    const unit = { m: 60, h: 3600, d: 86400, w: 604800 }[match[2] as "m" | "h" | "d" | "w"];
    return Math.floor(now / 1000) + Number(match[1]) * unit;
  }
  const date = Date.parse(input);
  if (Number.isNaN(date)) {
    throw new CliError("BAD_REQUEST", `Unrecognized expiry "${input}"`, "Use 30m, 24h, 7d, 2w or an ISO date.");
  }
  return Math.floor(date / 1000);
}

function renderInvite(invite: InviteDto): void {
  fields([
    ["id", invite.id],
    ["url", invite.url],
    ["label", invite.label],
    ["community", invite.communityId],
    ["channels", invite.channels.length ? invite.channels : undefined],
    ["expires", invite.expiresAt ? time(invite.expiresAt) : "never"],
    ["revoked", invite.revoked || undefined],
  ]);
}

/** `concord invite …`. */
export const inviteCommand = new Command()
  .description("Create, list and revoke invite links; read and accept Direct Invites.")
  .action(function () {
    this.showHelp();
  })
  .command("create <community:string>", "Mint an invite link (needs CREATE_INVITE).")
  .option("--label <label:string>", "Your label for the link.")
  .option("--expires <when:string>", "Expiry: 30m, 24h, 7d, 2w or an ISO date.")
  .option("--channel <channel:string>", "Private channel to include (repeatable).", { collect: true })
  .option("--base <url:string>", "Link base URL (default: config invite-base).")
  .action((options, community) =>
    withDaemon(options, async (rpc) => {
      const invite = await rpc.call("invite.create", {
        community,
        label: options.label,
        expiresAt: options.expires ? parseExpiry(options.expires) : undefined,
        channels: options.channel,
        base: options.base,
      });
      output(options, invite, renderInvite);
    })
  )
  .command("list [community:string]", "List your invite links.")
  .action((options, community) =>
    withDaemon(options, async (rpc) => {
      output(options, await rpc.call("invite.list", { community }), (invites) =>
        table(
          ["id", "community", "label", "expires", "revoked", "url"],
          invites.map((i) => [
            short(i.id, 8),
            short(i.communityId),
            i.label,
            i.expiresAt ? time(i.expiresAt) : "never",
            i.revoked ? "yes" : "",
            i.url,
          ]),
        ));
    })
  )
  .command("revoke <invite:string>", "Revoke one of your links by the id `invite list` prints, its label, or its URL.")
  .action((options, invite) =>
    withDaemon(options, async (rpc) => output(options, await rpc.call("invite.revoke", { invite }), renderInvite))
  )
  .command("direct", "Direct Invites sent to you.")
  .action((options) =>
    withDaemon(options, async (rpc) => {
      output(options, await rpc.call("invite.directList", {}), (invites) =>
        table(
          ["id", "from", "community", "label", "received"],
          invites.map((i) => [short(i.id), shortNpub(i.from), short(i.communityId), i.name, time(i.createdAt)]),
        ));
    })
  )
  .command("accept <id:string>", "Join through a Direct Invite (id or id prefix).")
  .option("--wait-live", "Wait until the community is live.")
  .option("--timeout <seconds:integer>", "How long --wait-live waits.", { default: 60 })
  .action((options, id) =>
    withDaemon(options, async (rpc) => {
      const joined = await rpc.call("invite.directAccept", {
        id,
        waitLive: options.waitLive,
        timeout: options.timeout * 1000,
      });
      output(options, joined, (c) => console.log(`joined ${c.name ?? c.id} (${c.status.phase})`));
    })
  );
