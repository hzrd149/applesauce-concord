/**
 * Write-transaction boundary shared by the engine modules.
 * @module
 */
import type { Backend, Transaction } from "../backend.ts";
import type { EnvelopeChange } from "../database.ts";

/** Run a write transaction and notify its changes only after commit. */
export async function write<T>(
  backend: Backend,
  work: (tx: Transaction, changes: EnvelopeChange[]) => Promise<T>,
): Promise<T> {
  const changes: EnvelopeChange[] = [];
  const result = await backend.run(true, (tx) => work(tx, changes));
  if (changes.length) backend.notify(structuredClone(changes));
  return result;
}
