import { sha256 } from "@noble/hashes/sha2.js";
import { bytesToHex } from "@noble/hashes/utils.js";

/** Filesystem locations for one CLI identity (one data directory, one daemon). */
export interface Paths {
  /** Root of everything this identity owns; created with mode 0700. */
  dataDir: string;
  /** Unix socket the daemon listens on. */
  socket: string;
  /** Exclusive lock file that elects a single daemon per data directory. */
  lock: string;
  /** Daemon pid, written after the socket is listening. */
  pid: string;
  /** Daemon log (stdout and stderr of a background daemon). */
  log: string;
  /** User configuration (relays, history sync, invite base). */
  config: string;
  /** Persisted signer (private key or NIP-46 session); mode 0600. */
  signer: string;
  /** Per-account storage directories (`<accounts>/<pubkey>/`). */
  accounts: string;
  /** Decrypted attachments `media get` saves by default; created with mode 0700. */
  media: string;
}

// AF_UNIX sun_path is 108 bytes on Linux and 104 on macOS; keep headroom for the NUL terminator.
const MAX_SOCKET_PATH = 100;

function env(name: string): string | undefined {
  try {
    return Deno.env.get(name) || undefined;
  } catch {
    return undefined;
  }
}

/** Resolve the default data directory: `CONCORD_HOME`, else `$XDG_DATA_HOME/concord`, else `~/.local/share/concord`. */
export function defaultDataDir(): string {
  const home = env("CONCORD_HOME");
  if (home) return home;
  const xdg = env("XDG_DATA_HOME");
  if (xdg) return `${xdg}/concord`;
  const userHome = env("HOME");
  if (!userHome) throw new Error("Cannot resolve a data directory: set CONCORD_HOME or pass --data-dir");
  return `${userHome}/.local/share/concord`;
}

/**
 * The data directory of a named profile: `concord-<name>` beside the default data directory (so
 * `~/.local/share/concord-bellows`), one identity per profile.
 */
export function profileDataDir(name: string, base: string = defaultDataDir()): string {
  if (!/^[\w.-]{1,64}$/.test(name) || name.startsWith(".")) {
    throw new Error(`Invalid profile name "${name}": use letters, digits, '.', '_' or '-'`);
  }
  const parent = base.replace(/\/+$/, "").replace(/\/[^/]*$/, "") || "/";
  return `${parent === "/" ? "" : parent}/concord-${name}`;
}

function absolute(path: string): string {
  if (path.startsWith("/")) return path.replace(/\/+$/, "") || "/";
  return `${Deno.cwd()}/${path}`.replace(/\/\.\//g, "/").replace(/\/+$/, "");
}

/** Resolve every path for a data directory. A socket path that would overflow `sun_path` moves to the runtime dir. */
export function resolvePaths(dataDir: string = defaultDataDir()): Paths {
  const dir = absolute(dataDir);
  let socket = `${dir}/daemon.sock`;
  if (new TextEncoder().encode(socket).length > MAX_SOCKET_PATH) {
    const runtime = env("XDG_RUNTIME_DIR") ?? "/tmp";
    const hash = bytesToHex(sha256(new TextEncoder().encode(dir))).slice(0, 16);
    socket = `${runtime}/concord-${hash}/daemon.sock`;
  }
  return {
    dataDir: dir,
    socket,
    lock: `${dir}/daemon.lock`,
    pid: `${dir}/daemon.pid`,
    log: `${dir}/daemon.log`,
    config: `${dir}/config.json`,
    signer: `${dir}/signer.json`,
    accounts: `${dir}/accounts`,
    media: `${dir}/media`,
  };
}

/** Create a directory (and parents) readable only by the current user. */
export async function ensurePrivateDir(path: string): Promise<void> {
  await Deno.mkdir(path, { recursive: true, mode: 0o700 });
  await Deno.chmod(path, 0o700).catch(() => {});
}

/** Create the data directory and the socket's directory. */
export async function ensureDirs(paths: Paths): Promise<void> {
  await ensurePrivateDir(paths.dataDir);
  await ensurePrivateDir(paths.socket.slice(0, paths.socket.lastIndexOf("/")));
}
