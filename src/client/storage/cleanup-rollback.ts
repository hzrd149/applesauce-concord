import type { CleanupIntent } from "./cleanup-coordinator.ts";
import { accountCleanupRollbackKey } from "./key-value/keys.ts";
import type { NormalizedConcordStorage } from "./key-value/storage.ts";

/**
 * One account's temporary per-operation cleanup records: material-owner rollback data while a removal is prepared,
 * then a durable approval receipt once the owner confirmed erasure. Same trust boundary as the membership mirror.
 */
export class CleanupRollbackJournal {
  /** Bind the journal to one account's normalized key-value storage. */
  constructor(private readonly storage: NormalizedConcordStorage, private readonly account: string) {}

  /** The raw rollback or receipt record of one operation, or `null`. */
  read(operationId: string): Promise<string | null> {
    return this.storage.getItem(accountCleanupRollbackKey(this.account, operationId));
  }

  /** Persist the material owner's compensation record before it stages a removal. */
  write(operationId: string, record: unknown): Promise<void> {
    return this.storage.setItem(accountCleanupRollbackKey(this.account, operationId), JSON.stringify(record));
  }

  /** Replace any rollback record with a receipt proving the owner approved erasure of `transition.after`. */
  approve(intent: CleanupIntent): Promise<void> {
    return this.write(intent.id, { approved: intent.transition.after });
  }

  /** Whether a durable receipt approves this exact prepared transition. */
  async approved(intent: CleanupIntent): Promise<boolean> {
    const raw = await this.read(intent.id);
    return raw === JSON.stringify({ approved: intent.transition.after });
  }

  /** Drop the operation's record; idempotent when nothing was written. */
  release(operationId: string): Promise<void> {
    return this.storage.removeItem(accountCleanupRollbackKey(this.account, operationId));
  }
}
