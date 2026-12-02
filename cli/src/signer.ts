import { npubEncode } from "applesauce-core/helpers/pointers";
import { generateSecretKey, getPublicKey } from "applesauce-core/helpers/keys";
import { NostrConnectSigner, PrivateKeySigner } from "applesauce-signers";
import type { RelayPool } from "applesauce-relay";
import { bytesToHex } from "@noble/hashes/utils.js";
import { writePrivateFile } from "./config.ts";
import type { Paths } from "./paths.ts";
import { CliError } from "./rpc/errors.ts";

/** What `<dataDir>/signer.json` holds (mode 0600). */
export type StoredSigner = { type: "key"; key: string } | { type: "bunker"; nbunksec: string };

/** Environment variable that supplies an nsec or hex key without persisting it. */
export const NSEC_ENV = "CONCORD_NSEC";

/** Read the persisted signer, preferring the `CONCORD_NSEC` environment override. */
export async function loadStoredSigner(paths: Paths): Promise<StoredSigner | undefined> {
  const fromEnv = Deno.env.get(NSEC_ENV);
  if (fromEnv) return { type: "key", key: parseSecretKey(fromEnv) };
  try {
    return JSON.parse(await Deno.readTextFile(paths.signer)) as StoredSigner;
  } catch (error) {
    if (error instanceof Deno.errors.NotFound) return undefined;
    throw error;
  }
}

/** Persist a signer with owner-only permissions. */
export async function saveStoredSigner(paths: Paths, stored: StoredSigner): Promise<void> {
  await writePrivateFile(paths.signer, JSON.stringify(stored) + "\n");
}

/** Forget the persisted signer. */
export async function clearStoredSigner(paths: Paths): Promise<void> {
  await Deno.remove(paths.signer).catch((error) => {
    if (!(error instanceof Deno.errors.NotFound)) throw error;
  });
}

/** Normalize an nsec or 64-char hex secret key to hex; throws `BAD_REQUEST` otherwise. */
export function parseSecretKey(input: string): string {
  try {
    return bytesToHex(PrivateKeySigner.fromKey(input.trim()).key);
  } catch {
    throw new CliError("BAD_REQUEST", "Not a valid nsec or hex private key");
  }
}

/** A freshly generated hex secret key. */
export function generateKey(): string {
  return bytesToHex(generateSecretKey());
}

/** The pubkey of a hex secret key. */
export function pubkeyOf(hexKey: string): string {
  return getPublicKey(PrivateKeySigner.fromKey(hexKey).key);
}

/** Safe npub encoding (undefined on invalid input). */
export function toNpub(pubkey: string | undefined): string | undefined {
  if (!pubkey) return undefined;
  try {
    return npubEncode(pubkey);
  } catch {
    return undefined;
  }
}

/** Build a live signer from its stored form. NIP-46 sessions reuse the daemon's relay pool. */
export async function buildSigner(
  stored: StoredSigner,
  pool: RelayPool,
): Promise<PrivateKeySigner | NostrConnectSigner> {
  if (stored.type === "key") return PrivateKeySigner.fromKey(stored.key);
  return await NostrConnectSigner.fromNbunksec(stored.nbunksec, { pool });
}
