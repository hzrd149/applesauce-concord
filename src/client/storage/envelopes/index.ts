/** Envelope databases for authenticated wraps, proofs and bounded channel queries. @module */

export { createMemoryEnvelopeDatabaseFactory, MemoryEnvelopeDatabase } from "./memory/database.ts";
export {
  type ConcordIndexedDBEnvelopeOptions,
  createIndexedDBEnvelopeDatabaseFactory,
  IndexedDBEnvelopeDatabase,
} from "./indexeddb/database.ts";
export {
  type ConcordSQLiteEnvelopeConnection,
  type ConcordSQLiteEnvelopeOptions,
  createSqliteEnvelopeDatabaseFactory,
  SqliteEnvelopeDatabase,
} from "./sqlite/database.ts";
export {
  createEnvelopeDatabase,
  type CreateEnvelopeDatabaseOptions,
  DEFAULT_RETENTION_POLICY,
  type EnvelopeRetentionOptions,
  type RetentionPolicy,
} from "./implementation.ts";
export { compareKey, ENVELOPE_SCHEMA_VERSION, envelopeTableSchema } from "./backend.ts";
export type { Backend, Key, Rows, Table, TableSchema, Transaction } from "./backend.ts";
export { ConcordEnvelopePartition, ConcordEnvelopeStore, EnvelopeOperationError } from "./store.ts";
export type {
  ConcordEnvelopeStoreOptions,
  EnvelopeAddResult,
  EnvelopeEvidenceView,
  EnvelopeEvidenceViewOptions,
  EnvelopeHydration,
  EnvelopeResidentBudget,
  EnvelopeResidentViewOptions,
  EnvelopeRumorView,
  EnvelopeTransitionOptions,
  EnvelopeView,
  EnvelopeViewMode,
  EnvelopeViewOptions,
  EnvelopeWindowOptions,
  EnvelopeWindowViewOptions,
  EnvelopeWorkOptions,
  PartitionEnvelopeScope,
} from "./store.ts";
export type { EnvelopeDrain } from "./scheduler.ts";
export {
  EnvelopeConflictError,
  EnvelopeOperationUnknownError,
  EnvelopePageBudgetError,
  StaleEnvelopeCursorError,
  StalePartitionLeaseError,
} from "./database.ts";
export type {
  CommunityStorageState,
  ConcordEnvelopeDatabase,
  ConcordEnvelopeDatabaseFactory,
  Envelope,
  EnvelopeChange,
  EnvelopeDatabaseIdentity,
  EnvelopeDisposition,
  EnvelopeFilters,
  EnvelopeGroup,
  EnvelopePlane,
  EnvelopeProjection,
  EnvelopeQuery,
  EnvelopeRelay,
  EnvelopeScope,
  EnvelopeSource,
  EnvelopeSourceAdmission,
  EnvelopeSyncPair,
  EnvelopeWriteReceipt,
  HeldTotals,
  LatestRumor,
  Page,
  PageResult,
  PartitionLease,
  PartitionState,
  RetentionTransition,
  StoredEnvelope,
  TakeBackObligation,
  TakeBackRecord,
  TakeBackScan,
  TakeBackUpdate,
  TransitionResult,
} from "./database.ts";
