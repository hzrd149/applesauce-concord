import type { Paths } from "./paths.ts";

/** User configuration stored in `<dataDir>/config.json`. Unset fields fall back to library defaults. */
export interface CliConfig {
  /** Fallback relays for the user's lists and for communities that define none. */
  relays?: string[];
  /** Extra relays added to every request and publish. */
  extraRelays?: string[];
  /** Background backfill of older epochs: `background` (default) or `off`. */
  historySync?: "background" | "off";
  /** Base URL used when minting invite links. */
  inviteBase?: string;
  /** Local or private hosts that relays from invites and community metadata, media downloads and uploads may reach. */
  allowHosts?: string[];
}

/** Default base for invite links minted by the CLI; a reserved placeholder until `invite-base` is configured. */
export const DEFAULT_INVITE_BASE = "https://concord.invalid";

/** Config keys settable through `concord config set`, mapped to their parsers. */
export const CONFIG_KEYS: Record<
  string,
  { field: keyof CliConfig; parse: (values: string[]) => CliConfig[keyof CliConfig] }
> = {
  "relays": { field: "relays", parse: parseRelays },
  "extra-relays": { field: "extraRelays", parse: parseRelays },
  "history-sync": {
    field: "historySync",
    parse: ([value]) => {
      if (value !== "background" && value !== "off") throw new Error("history-sync must be 'background' or 'off'");
      return value;
    },
  },
  "allow-hosts": { field: "allowHosts", parse: parseHosts },
  "invite-base": {
    field: "inviteBase",
    parse: ([value]) => {
      if (!value) throw new Error("invite-base needs a URL");
      return new URL(value).toString().replace(/\/$/, "");
    },
  },
};

/** Split, trim and validate relay URLs (comma or whitespace separated). */
export function parseRelays(values: string[]): string[] {
  const relays = values.flatMap((value) => value.split(/[\s,]+/)).filter(Boolean);
  for (const relay of relays) {
    const url = new URL(relay);
    if (url.protocol !== "wss:" && url.protocol !== "ws:") throw new Error(`Not a relay URL: ${relay}`);
  }
  return relays;
}

/**
 * Split hosts (comma or whitespace separated) and normalize each the way a URL parser would, so `LOCALHOST`,
 * `localhost:10547` and `http://localhost:24242/` all name `localhost`. Ports and paths are ignored; IPv6 literals
 * need brackets (`[fd00::1]`).
 */
export function parseHosts(values: string[]): string[] {
  const hosts = values.flatMap((value) => value.split(/[\s,]+/)).filter(Boolean).map((entry) => {
    let hostname: string;
    try {
      hostname = new URL(entry.includes("://") ? entry : `http://${entry}`).hostname;
    } catch {
      throw new Error(`Not a host: ${entry}`);
    }
    if (!hostname) throw new Error(`Not a host: ${entry}`);
    return hostname.replace(/\.$/, "");
  });
  return [...new Set(hosts)];
}

/** Read the config file; a missing file is an empty config. */
export async function loadConfig(paths: Paths): Promise<CliConfig> {
  try {
    return JSON.parse(await Deno.readTextFile(paths.config)) as CliConfig;
  } catch (error) {
    if (error instanceof Deno.errors.NotFound) return {};
    throw error;
  }
}

/** Write the config file atomically. */
export async function saveConfig(paths: Paths, config: CliConfig): Promise<void> {
  await writePrivateFile(paths.config, JSON.stringify(config, null, 2) + "\n");
}

/** Atomically write a file readable only by the current user (mode 0600). */
export async function writePrivateFile(path: string, content: string): Promise<void> {
  const tmp = `${path}.${crypto.randomUUID()}.tmp`;
  await Deno.writeTextFile(tmp, content, { mode: 0o600 });
  await Deno.chmod(tmp, 0o600).catch(() => {});
  await Deno.rename(tmp, path);
}
