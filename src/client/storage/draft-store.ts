// Draft store backends that need no platform database: an in-memory store, a key/value adapter store, and the shared
// core the persistent backends build on.

import {
  type ConcordDraftAddress,
  type ConcordDraftStore,
  type ConcordMessageDraft,
  snapshotDraft,
} from "../channels/drafts.ts";

/** One saved attachment's description; its bytes live under the same draft key and `id`. */
interface SavedFile {
  id: string;
  name: string;
  type: string;
  lastModified: number;
}

/** Record and attachment primitives a persistent backend supplies to {@link createLayeredDraftStore}. */
export interface DraftStoreParts {
  /** Reads the serialized draft record. */
  getRecord(key: string): Promise<string | undefined>;
  /** Writes the serialized draft record. */
  setRecord(key: string, record: string): Promise<void>;
  /** Removes the draft record. */
  removeRecord(key: string): Promise<void>;
  /** Attachment byte storage; drafts keep their text but drop attachments when omitted. */
  files?: {
    /** Reads one attachment's bytes, or `undefined` when they are missing. */
    get(key: string, id: string): Promise<Blob | undefined>;
    /** Writes one attachment's bytes. */
    set(key: string, id: string, bytes: Blob): Promise<void>;
    /** Removes one attachment's bytes. */
    remove(key: string, id: string): Promise<void>;
  };
}

/** Encodes an address as one collision-free string key. */
export function draftKey(address: ConcordDraftAddress): string {
  return JSON.stringify([address.account, address.communityId, address.channelId, address.threadId ?? ""]);
}

function savedFiles(record: string | undefined): SavedFile[] {
  if (record === undefined) return [];
  try {
    const files = JSON.parse(record)?.files;
    if (!Array.isArray(files)) return [];
    return files.filter((file): file is SavedFile =>
      typeof file?.id === "string" && typeof file.name === "string" && typeof file.type === "string" &&
      Number.isFinite(file.lastModified)
    );
  } catch {
    // An unreadable record is replaced anyway; its attachments can only be left behind.
    return [];
  }
}

/**
 * Builds a {@link ConcordDraftStore} over record and attachment primitives. Attachment bytes are written before the
 * record that references them and unreferenced ones are removed afterward, so an interrupted write can only leave an
 * orphaned attachment behind. A `File` restored from or saved to this store is not rewritten when the same object is
 * saved again, so saving on every keystroke does not copy attachments each time.
 */
export function createLayeredDraftStore(parts: DraftStoreParts): ConcordDraftStore {
  const stored = new WeakMap<File, { key: string; id: string }>();

  const removeFiles = async (key: string, files: SavedFile[]): Promise<void> => {
    for (const file of files) {
      try {
        await parts.files?.remove(key, file.id);
      } catch {
        // The record no longer references these bytes.
      }
    }
  };

  return {
    async get(address) {
      const key = draftKey(address);
      const serialized = await parts.getRecord(key);
      if (serialized === undefined) return undefined;
      const record = JSON.parse(serialized);
      if (record?.version !== 1) throw new Error("Unsupported channel draft version");
      const draft = { ...record.draft } as ConcordMessageDraft;
      const files: File[] = [];
      if (parts.files) {
        for (const saved of savedFiles(serialized)) {
          const bytes = await parts.files.get(key, saved.id);
          if (!bytes) continue;
          const file = new File([bytes], saved.name, { type: saved.type, lastModified: saved.lastModified });
          stored.set(file, { key, id: saved.id });
          files.push(file);
        }
      }
      if (files.length) draft.files = files;
      return snapshotDraft(draft);
    },

    async set(address, value) {
      const { files = [], ...fields } = snapshotDraft(value);
      const key = draftKey(address);
      const previous = savedFiles(await parts.getRecord(key));
      const previousIds = new Set(previous.map((file) => file.id));
      const next: SavedFile[] = [];
      if (parts.files) {
        for (const file of files) {
          const known = stored.get(file);
          let id = known?.key === key && previousIds.has(known.id) ? known.id : undefined;
          if (!id) {
            id = crypto.randomUUID();
            await parts.files.set(key, id, file);
            stored.set(file, { key, id });
          }
          next.push({ id, name: file.name, type: file.type, lastModified: file.lastModified });
        }
      }
      await parts.setRecord(key, JSON.stringify({ version: 1, draft: fields, files: next }));
      const kept = new Set(next.map((file) => file.id));
      await removeFiles(key, previous.filter((file) => !kept.has(file.id)));
    },

    async clear(address) {
      const key = draftKey(address);
      const previous = savedFiles(await parts.getRecord(key));
      await parts.removeRecord(key);
      await removeFiles(key, previous);
    },
  };
}

/** A draft store that keeps drafts in memory; useful for tests and for sharing drafts between clients in one page. */
export function createMemoryDraftStore(): ConcordDraftStore {
  const drafts = new Map<string, Readonly<ConcordMessageDraft>>();
  return {
    get: async (address) => drafts.get(draftKey(address)),
    set: async (address, draft) => void drafts.set(draftKey(address), snapshotDraft(draft)),
    clear: async (address) => void drafts.delete(draftKey(address)),
  };
}

/** Async string key/value storage for draft records, such as localForage, unstorage or AsyncStorage. */
export interface ConcordDraftRecordStorage {
  /** Resolves the stored value, or `null`/`undefined` when the key is missing. */
  getItem(key: string): Promise<string | null | undefined> | string | null | undefined;
  /** Writes a value; the result is ignored. */
  setItem(key: string, value: string): unknown;
  /** Removes a value; removing a missing key is not an error. */
  removeItem(key: string): unknown;
}

/** Async `Blob` key/value storage for draft attachments, such as a localForage instance. */
export interface ConcordDraftFileStorage {
  /** Resolves the stored bytes, or `null`/`undefined` when the key is missing. */
  getItem(key: string): Promise<Blob | null | undefined> | Blob | null | undefined;
  /** Writes bytes; the result is ignored. */
  setItem(key: string, value: Blob): unknown;
  /** Removes bytes; removing a missing key is not an error. */
  removeItem(key: string): unknown;
}

/**
 * A draft store over key/value storage such as localForage. Records are written under `concord:draft:` keys and
 * attachments under `concord:draft-file:` keys. Without `fileStorage`, drafts keep their text but not attachments.
 * @param storage String storage for draft records.
 * @param fileStorage Optional `Blob` storage for attachments; may be the same localForage instance.
 */
export function createKeyValueDraftStore(
  storage: ConcordDraftRecordStorage,
  fileStorage?: ConcordDraftFileStorage,
): ConcordDraftStore {
  const fileKey = (key: string, id: string) => `concord:draft-file:${key}:${id}`;
  return createLayeredDraftStore({
    getRecord: async (key) => (await storage.getItem(`concord:draft:${key}`)) ?? undefined,
    setRecord: async (key, record) => void await storage.setItem(`concord:draft:${key}`, record),
    removeRecord: async (key) => void await storage.removeItem(`concord:draft:${key}`),
    files: fileStorage && {
      get: async (key, id) => (await fileStorage.getItem(fileKey(key, id))) ?? undefined,
      set: async (key, id, bytes) => void await fileStorage.setItem(fileKey(key, id), bytes),
      remove: async (key, id) => void await fileStorage.removeItem(fileKey(key, id)),
    },
  });
}
