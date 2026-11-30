import type { ConcordEnvelopeDatabaseFactory } from "../database.ts";
import { EnvelopeDatabaseBase, type EnvelopeRetentionOptions, resolveRetentionPolicy } from "../implementation.ts";
import { IndexedDBEnvelopeBackend } from "./backend.ts";

/** Namespace and held caps for browser envelope databases. */
export interface ConcordIndexedDBEnvelopeOptions extends EnvelopeRetentionOptions {
  /** Application namespace; defaults to `concord:envelopes:v1`. */
  prefix?: string;
}

/** IndexedDB envelope storage with one fixed-schema database per account and community. */
export class IndexedDBEnvelopeDatabase extends EnvelopeDatabaseBase {
  /** Create a lazy, owned connection. Data is stored as decrypted records in browser storage. */
  constructor(accountPubkey: string, communityId: string, options: ConcordIndexedDBEnvelopeOptions = {}) {
    const prefix = options.prefix ?? "concord:envelopes:v1";
    super(new IndexedDBEnvelopeBackend(`${prefix}:${JSON.stringify([accountPubkey, communityId])}`), {
      accountPubkey,
      communityId,
    }, options.retention);
  }
}

/** Create an IndexedDB factory whose returned connections are individually owned and closed. */
export function createIndexedDBEnvelopeDatabaseFactory(
  options: ConcordIndexedDBEnvelopeOptions = {},
): ConcordEnvelopeDatabaseFactory {
  const prefix = options.prefix;
  const retention = resolveRetentionPolicy(options.retention);
  return (accountPubkey, communityId) =>
    new IndexedDBEnvelopeDatabase(accountPubkey, communityId, { prefix, retention });
}
