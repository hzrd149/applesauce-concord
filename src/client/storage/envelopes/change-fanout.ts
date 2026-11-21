import type { Subject } from "rxjs";
import type { EnvelopeChange } from "./database.ts";

/** One handle's membership in a logical database's same-realm change group. */
export interface ChangeFanoutMember<S> {
  /** State shared by every handle of the same logical database while any of them is a member. */
  readonly shared: S;
  /** Deliver committed changes to every current member of the group, including this one. */
  publish(changes: readonly EnvelopeChange[]): void;
  /** Leave the group; the shared state is released with its last member. Idempotent. */
  leave(): void;
}

interface Group<S> {
  shared: S;
  listeners: Set<Subject<EnvelopeChange>>;
}

/**
 * Same-realm commit fan-out between handles of one logical envelope database. Each handle joins with its own
 * change subject; a commit published by any handle reaches all of them. Cross-process delivery is the backend's
 * own concern.
 */
export class ChangeFanout<S = undefined> {
  private readonly groups = new Map<string, Group<S>>();

  /** @param createShared Per-group state, created when a logical database gains its first member. */
  constructor(private readonly createShared: () => S) {}

  /**
   * Add `listener` to the group for `key`.
   * @param key Logical database identity.
   * @param listener Subject receiving every change published to the group.
   */
  join(key: string, listener: Subject<EnvelopeChange>): ChangeFanoutMember<S> {
    let group = this.groups.get(key);
    if (!group) {
      group = { shared: this.createShared(), listeners: new Set() };
      this.groups.set(key, group);
    }
    const joined = group;
    joined.listeners.add(listener);
    let member = true;
    return {
      shared: joined.shared,
      publish: (changes) => {
        for (const change of changes) {
          // Snapshot so a handle joining or leaving during delivery cannot skew this commit's recipients.
          for (const other of [...joined.listeners]) other.next(change);
        }
      },
      leave: () => {
        if (!member) return;
        member = false;
        joined.listeners.delete(listener);
        if (joined.listeners.size === 0 && this.groups.get(key) === joined) this.groups.delete(key);
      },
    };
  }
}
