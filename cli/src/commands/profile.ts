import { Command, EnumType } from "@cliffy/command";
import { withDaemon } from "../context.ts";
import { fields, output, time } from "../output.ts";
import { type BlossomServersDto, PROFILE_FIELDS, type ProfileDto, type ProfileField } from "../rpc/types.ts";

function renderProfile(dto: ProfileDto): void {
  if (!dto.found) console.log(`No profile found for ${dto.npub}`);
  const known = new Set<string>(PROFILE_FIELDS);
  fields([
    ["npub", dto.npub],
    ...PROFILE_FIELDS.map((key): [string, unknown] => [key, dto.profile[key]]),
    ...Object.entries(dto.profile).filter(([key]) => !known.has(key)).map(([key, value]): [string, unknown] => [
      key,
      typeof value === "string" ? value : JSON.stringify(value),
    ]),
    ["updated", dto.createdAt === undefined ? undefined : time(dto.createdAt)],
    ["outboxes", dto.outboxes.length ? dto.outboxes : undefined],
    ["published to", dto.publishedTo],
  ]);
}

function renderBlossomServers(dto: BlossomServersDto): void {
  if (!dto.found) console.log(`No Blossom server list found for ${dto.npub}`);
  fields([
    ["npub", dto.npub],
    ["servers", dto.servers.length ? dto.servers : undefined],
    ["updated", dto.createdAt === undefined ? undefined : time(dto.createdAt)],
    ["outboxes", dto.outboxes.length ? dto.outboxes : undefined],
    ["published to", dto.publishedTo],
  ]);
}

/** `concord profile blossom …`: the user's Blossom server list (kind 10063). */
const blossomCommand = new Command()
  .description("Show or set your Blossom server list (kind 10063), where your files go when a community sets none.")
  .action(function () {
    this.showHelp();
  })
  .command("show [member:string]", "Show a Blossom server list (yours by default; member is an npub or hex pubkey).")
  .action((options, member) =>
    withDaemon(
      options,
      async (rpc) => output(options, await rpc.call("profile.blossomServers", { member }), renderBlossomServers),
    )
  )
  .command(
    "set <servers...:string>",
    "Replace your server list, preferred first. Publishes to your outbox relays and the configured relays.",
  )
  .action((options, ...servers) =>
    withDaemon(options, async (rpc) => {
      output(options, await rpc.call("profile.setBlossomServers", { servers }), renderBlossomServers);
    })
  );

/** `concord profile …`: the signed-in user's public Nostr profile (kind 0). */
export const profileCommand = new Command()
  .description("Show or edit your public Nostr profile.")
  .action(function () {
    this.showHelp();
  })
  .command("blossom", blossomCommand)
  .command("show [member:string]", "Show a profile (yours by default; member is an npub or hex pubkey).")
  .action((options, member) =>
    withDaemon(options, async (rpc) => output(options, await rpc.call("profile.get", { member }), renderProfile))
  )
  .command("set", "Change profile fields; other fields and tags are kept. Publishes to your outbox relays.")
  .type("field", new EnumType(PROFILE_FIELDS))
  .option("--name <name:string>", "Short name.")
  .option("--display-name <name:string>", "Display name.")
  .option("--about <text:string>", "Bio.")
  .option("--picture <url:string>", "Avatar URL.")
  .option("--banner <url:string>", "Banner image URL.")
  .option("--website <url:string>", "Website URL.")
  .option("--nip05 <id:string>", "NIP-05 identifier (name@domain).")
  .option("--lud16 <address:string>", "Lightning address.")
  .option("--unset <field:field>", "Remove a field (repeatable).", { collect: true })
  .option("--create", "Publish a new profile when none is found on your relays.")
  .action((options) =>
    withDaemon(options, async (rpc) => {
      const fields: Partial<Record<ProfileField, string>> = {
        name: options.name,
        display_name: options.displayName,
        about: options.about,
        picture: options.picture,
        banner: options.banner,
        website: options.website,
        nip05: options.nip05,
        lud16: options.lud16,
      };
      const result = await rpc.call("profile.set", { fields, unset: options.unset, create: options.create });
      output(options, result, renderProfile);
    })
  );
