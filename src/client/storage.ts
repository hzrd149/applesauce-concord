// Pluggable persistence + media upload for ConcordClient.

import type { AsyncRumorStore, RumorStore } from "applesauce-core";
import { sha256 } from "@noble/hashes/sha2.js";
import { bytesToHex, utf8ToBytes } from "@noble/hashes/utils.js";
import type { ISigner } from "applesauce-signers";

import type { MediaAttachment } from "../helpers/imeta.ts";
import type { PendingRefoundingRecord, PendingRefoundingStage } from "./refounding.ts";

/** Progress for a batch of attachments sent with a chat message. */
export interface ConcordUploadProgress {
  /** Files in this send operation. */
  total: number;
  /** Files fully uploaded so far, so the file being worked on is `done + 1`. */
  done: number;
  /** Which half of the current file's trip is in progress. */
  phase: "encrypting" | "uploading";
}

/** Per-file options for one {@link ConcordUploader.upload} call. */
export interface ConcordUploadOptions {
  /** Called as the file changes phase, so a UI can tell local encryption apart
   *  from the network leg of the same file rather than showing one opaque wait. */
  onProgress?: (phase: ConcordUploadProgress["phase"]) => void;
}

/** A per-plane rumor store — either the in-memory {@link RumorStore} or an
 *  {@link AsyncRumorStore} backed by an async event database. */
export type ConcordRumorStore = RumorStore | AsyncRumorStore;

/** Creates the per-plane {@link ConcordRumorStore} for a community — the persistent
 *  cache seam. Return an {@link AsyncRumorStore} backed by an async event database to
 *  persist decrypted rumors across reloads; the default is a fresh in-memory
 *  {@link RumorStore}. */
export type ConcordStoreFactory = (communityId: string, planeKey: string) => ConcordRumorStore;

/** Async key/value storage for Concord membership/key material and sync cursors. */
export interface ConcordStorage {
  /** Resolves the stored value, or `null` when the key was never written. */
  getItem(key: string): Promise<string | null>;
  /** Writes `value`, replacing any existing entry for `key`. */
  setItem(key: string, value: string): Promise<void>;
  /** Drops the entry for `key`. Removing a key that is not present is not an error. */
  removeItem(key: string): Promise<void>;
}

/** An in-memory {@link ConcordStorage}. Not durable — real clients should pass one. */
export function memoryStorage(): ConcordStorage {
  const map = new Map<string, string>();
  return {
    getItem: async (k) => map.get(k) ?? null,
    setItem: async (k, v) => void map.set(k, v),
    removeItem: async (k) => void map.delete(k),
  };
}

interface SyncStorage {
  getItem(key: string): string | null;
  setItem(key: string, value: string): void;
  removeItem(key: string): void;
}

/** The best default storage: wrapped `localStorage` if present, else memory. */
export function defaultStorage(): ConcordStorage {
  const ls = (globalThis as { localStorage?: SyncStorage }).localStorage;
  if (!ls) return memoryStorage();
  return {
    getItem: async (k) => ls.getItem(k),
    setItem: async (k, v) => void ls.setItem(k, v),
    removeItem: async (k) => void ls.removeItem(k),
  };
}

const BYTE_MARKER = "$concordBytes";

function encodePending(record: PendingRefoundingRecord): string {
  return JSON.stringify(
    record,
    (_key, value) => value instanceof Uint8Array ? { [BYTE_MARKER]: bytesToHex(value) } : value,
  );
}

function decodePending(value: string): unknown {
  return JSON.parse(value, (_key, item) => {
    if (
      item &&
      typeof item === "object" &&
      Object.keys(item).length === 1 &&
      typeof item[BYTE_MARKER] === "string" &&
      /^[0-9a-f]*$/i.test(item[BYTE_MARKER]) &&
      item[BYTE_MARKER].length % 2 === 0
    ) {
      return Uint8Array.from(item[BYTE_MARKER].match(/.{2}/g)?.map((byte: string) => Number.parseInt(byte, 16)) ?? []);
    }
    return item;
  });
}

function isPendingRecord(value: unknown, communityId: string): value is PendingRefoundingRecord {
  if (!value || typeof value !== "object") return false;
  const record = value as Partial<PendingRefoundingRecord>;
  return (
    record.version === 1 &&
    record.communityId === communityId &&
    Number.isSafeInteger(record.priorEpoch) &&
    typeof record.rotationId === "string" &&
    ["prepared", "mandatory-confirmed", "adopted", "snapshot-attempted"].includes(record.stage ?? "") &&
    !!record.plan &&
    record.plan.newEpoch === record.priorEpoch! + 1 &&
    record.plan.next?.material?.community_id === communityId &&
    record.plan.next?.material?.root_epoch === record.plan.newEpoch &&
    record.plan.rekeyWraps?.[0]?.id === record.rotationId &&
    Array.isArray(record.mandatoryEvidence) &&
    Array.isArray(record.commonRelays) &&
    Array.isArray(record.warnings)
  );
}

/** Authenticated, self-encrypted durable storage for one pending Refounding. */
export class PendingRefoundingStore {
  /** The storage key in use — derived from a hash of `pubkey:communityId`, so two
   *  communities (or two accounts in one app) can never overwrite each other's
   *  pending Refounding, and the key itself discloses neither value. */
  readonly key: string;

  /**
   * Binds a store to one account-and-community pair. Nothing is read until {@link load}.
   *
   * @param storage Where the encrypted record lands.
   * @param signer Must support NIP-44: a pending Refounding carries the next epoch's
   *   key material, so the record is self-encrypted to `pubkey` rather than written
   *   in plaintext next to ordinary app state.
   * @param pubkey The record owner, and the NIP-44 conversation counterparty with itself.
   * @param communityId Bound into both the key and the record, so a record belonging to
   *   another community is rejected on load instead of being half-applied.
   * @param key Overrides the derived storage key; for tests and for apps that namespace storage themselves.
   */
  constructor(
    private readonly storage: ConcordStorage,
    private readonly signer: ISigner,
    private readonly pubkey: string,
    private readonly communityId: string,
    key?: string,
  ) {
    this.key = key ?? `concord:pending-refounding:v1:${bytesToHex(sha256(utf8ToBytes(`${pubkey}:${communityId}`)))}`;
  }

  /** Decrypts the stored record, or `null` when none is pending. Throws rather than
   *  returning a partial record if it fails validation for this community — a
   *  half-trusted Refounding is more dangerous than no resumption at all. */
  async load(): Promise<PendingRefoundingRecord | null> {
    const ciphertext = await this.storage.getItem(this.key);
    if (ciphertext === null) return null;
    if (!this.signer.nip44) throw new Error("pending refounding protection requires NIP-44");
    const plaintext = await this.signer.nip44.decrypt(this.pubkey, ciphertext);
    const record = decodePending(plaintext);
    if (!isPendingRecord(record, this.communityId)) throw new Error("invalid pending refounding record for community");
    return record;
  }

  /** Validates, then self-encrypts and writes the record. Validating on the way out as
   *  well as on the way in keeps a malformed record from ever reaching storage. */
  async save(record: PendingRefoundingRecord): Promise<void> {
    if (!isPendingRecord(record, this.communityId)) throw new Error("invalid pending refounding record for community");
    if (!this.signer.nip44) throw new Error("pending refounding protection requires NIP-44");
    const ciphertext = await this.signer.nip44.encrypt(this.pubkey, encodePending(record));
    await this.storage.setItem(this.key, ciphertext);
  }

  /** Advances the record to `stage`, optionally folding in newly gathered evidence, and
   *  returns what was persisted — callers continue from the stored value rather than
   *  from their own now-stale copy. */
  async updateStage(
    record: PendingRefoundingRecord,
    stage: PendingRefoundingStage,
    updates: Partial<Pick<PendingRefoundingRecord, "mandatoryEvidence" | "commonRelays" | "warnings">> = {},
  ): Promise<PendingRefoundingRecord> {
    const next = { ...record, ...updates, stage };
    await this.save(next);
    return next;
  }

  /** Clears the pending record, once the Refounding has completed or been abandoned. */
  remove(): Promise<void> {
    return this.storage.removeItem(this.key);
  }
}

/**
 * Encrypts and uploads chat/community media, returning the NIP-92 attachment
 * (url + per-file `encryption` + `originalSha256`) that rides in the message's
 * imeta tag / a community `BlobPointer`. Injected so the core client carries no
 * Blossom dependency; the app supplies a Blossom-backed implementation.
 */
export interface ConcordUploader {
  /** Encrypts and uploads one file for `communityId`, resolving the attachment
   *  descriptor the caller embeds. Implementations must not upload plaintext:
   *  the returned `encryption` material is what makes the blob readable. */
  upload(file: Blob, communityId: string, options?: ConcordUploadOptions): Promise<MediaAttachment>;
}

/** Which stream a cached rumor was decoded from. Chat is capped per channel; the
 *  other two planes are small enough to keep whole (see {@link MAX_CHANNEL_CACHE}). */
export type CachePlane = "control" | "guestbook" | "channel";

/** One decoded rumor held in the reload-surviving cache. */
export interface CachedEntry {
  /** The stream this rumor came from. */
  plane: CachePlane;
  /** Which channel, for `"channel"` entries only. */
  channelId?: string;
  /** The decoded rumor plus its verified author — never a raw kind-1059 wrap, so
   *  restoring the cache cannot reintroduce an unverified envelope. */
  decoded: import("../types.ts").DecodedEvent;
}

/** Cap cached chat per channel; control/guestbook are small and kept whole. */
export const MAX_CHANNEL_CACHE = 300;
