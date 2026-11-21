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
export { createEnvelopeDatabase, type CreateEnvelopeDatabaseOptions } from "./implementation.ts";
export { compareKey, envelopeTableSchema } from "./backend.ts";
export type {
  Backend,
  BudgetRow,
  CheckpointRow,
  EnvelopeRow,
  Key,
  LifecycleRow,
  RelationRow,
  Rows,
  RumorRow,
  Table,
  TableSchema,
  TakeBackRow,
  Transaction,
} from "./backend.ts";
export { ConcordEnvelopePartition, ConcordEnvelopeStore, EnvelopeOperationError } from "./store.ts";
export type {
  ConcordEnvelopeStoreOptions,
  EnvelopeAddResult,
  EnvelopeHydration,
  EnvelopeTransitionOptions,
  EnvelopeWindowOptions,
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
