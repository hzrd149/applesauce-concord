import type { EventStore } from "applesauce-core";
import { SyncScheduler } from "./scheduler.ts";

const budgets = new WeakMap<EventStore, SyncScheduler>();

/** Share transport capacity with every community/private channel using this canonical wrap store. */
export function sharedSyncScheduler(store: EventStore): SyncScheduler {
  let scheduler = budgets.get(store);
  if (!scheduler) {
    scheduler = new SyncScheduler();
    budgets.set(store, scheduler);
  }
  return scheduler;
}
