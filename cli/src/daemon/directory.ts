// The daemon's member directory: a local index of every joined community's members, their community nicknames and
// their public profile names, so mentions and display names resolve without waiting on relays. Profiles load in the
// background as members appear and persist across restarts; nicknames and Roles are read from local community state.

import type { ConcordClient, ConcordCommunity } from "@applesauce/concord/client";
import type { EventStore } from "applesauce-core";
import { kinds } from "applesauce-core/helpers/event";
import { npubEncode } from "applesauce-core/helpers/pointers";
import { getProfileContent } from "applesauce-core/helpers/profile";
import { catchError, distinct, EMPTY, filter, from, mergeMap, Subject, Subscription } from "rxjs";
import type { ProfileCache } from "../storage/sqlite.ts";

/** One member and the names they go by. */
export interface DirectoryEntry {
  pubkey: string;
  npub: string;
  /** Community nickname. */
  nickname?: string;
  /** Profile `display_name`. */
  displayName?: string;
  /** Profile `name`. */
  name?: string;
}

/** A Role that can be mentioned by name. */
export interface DirectoryRole {
  id: string;
  name: string;
}

/** Everything known locally about one community's members and Roles. */
export interface CommunityDirectory {
  members: DirectoryEntry[];
  roles: DirectoryRole[];
  /** How many members have a known public profile. */
  profiles: number;
}

/** What the directory reads from the client. */
export type DirectoryClient = Pick<ConcordClient, "communities$" | "getCommunity">;

/** Options for {@link MemberDirectory}. */
export interface MemberDirectoryOptions {
  client: DirectoryClient;
  /** The store profiles land in; the directory reads names from it synchronously. */
  store: EventStore;
  /** Fetch one member's profile into `store`; failures are ignored. */
  load: (pubkey: string) => Promise<unknown>;
  /** Durable profile cache, restored into `store` on start. */
  cache?: ProfileCache;
  /** Profile loads in flight at once. */
  concurrency?: number;
}

/** Display names for members and Roles. */
export interface NameLookup {
  user(pubkey: string): string | undefined;
  role(id: string): string | undefined;
}

/** The best name to show for a member: nickname, then profile display name, then profile name. */
export function displayName(entry: DirectoryEntry): string | undefined {
  return entry.nickname ?? entry.displayName ?? entry.name;
}

/** A local, always-current index of community members and their names. */
export class MemberDirectory {
  readonly #options: MemberDirectoryOptions;
  /** Latest member set per community id. */
  readonly #members = new Map<string, Set<string>>();
  readonly #watching = new Map<string, Subscription>();
  /** Every pubkey whose profile this directory keeps. */
  readonly #tracked = new Set<string>();
  readonly #requests = new Subject<string>();
  readonly #subscription = new Subscription();

  constructor(options: MemberDirectoryOptions) {
    this.#options = options;
    const { store, cache, client } = options;
    for (const event of cache?.all() ?? []) {
      this.#tracked.add(event.pubkey);
      store.add(event);
    }
    if (cache) {
      this.#subscription.add(
        store.insert$.pipe(filter((e) => e.kind === kinds.Metadata && this.#tracked.has(e.pubkey)))
          .subscribe((event) => cache.put(event)),
      );
    }
    // Each member's profile is fetched once per daemon run, refreshing what the cache restored.
    this.#subscription.add(
      this.#requests.pipe(
        distinct(),
        mergeMap((pubkey) => from(options.load(pubkey)).pipe(catchError(() => EMPTY)), options.concurrency ?? 4),
      ).subscribe(),
    );
    this.#subscription.add(
      client.communities$.subscribe((states) => this.#watch(states.map((s) => s.material.community_id))),
    );
  }

  #watch(ids: string[]): void {
    for (const [id, sub] of this.#watching) {
      if (ids.includes(id)) continue;
      sub.unsubscribe();
      this.#watching.delete(id);
      this.#members.delete(id);
    }
    for (const id of ids) {
      if (this.#watching.has(id)) continue;
      const community = this.#options.client.getCommunity(id);
      if (!community) continue;
      this.#track(community.material.owner);
      this.#watching.set(
        id,
        community.members$.subscribe((members) => {
          this.#members.set(id, members);
          for (const pubkey of members) this.#track(pubkey);
        }),
      );
    }
  }

  #track(pubkey: string): void {
    this.#tracked.add(pubkey);
    this.#requests.next(pubkey);
  }

  /** One member's names in `community` (works for non-members too, from their cached profile). */
  entry(community: ConcordCommunity | undefined, pubkey: string): DirectoryEntry {
    const event = this.#options.store.getReplaceable(kinds.Metadata, pubkey);
    const profile = event ? getProfileContent(event) : undefined;
    const text = (value: unknown) => typeof value === "string" && value.trim() ? value.trim() : undefined;
    return {
      pubkey,
      npub: npubEncode(pubkey),
      nickname: community?.nickname(pubkey),
      displayName: text(profile?.display_name) ?? text(profile?.displayName),
      name: text(profile?.name),
    };
  }

  /** The best known name for `pubkey`, or undefined when none is known locally. */
  name(community: ConcordCommunity | undefined, pubkey: string): string | undefined {
    return displayName(this.entry(community, pubkey));
  }

  /** The community's members (owner included) and live named Roles, from local state only. */
  get(community: ConcordCommunity): CommunityDirectory {
    const id = community.material.community_id;
    const pubkeys = new Set([community.material.owner, ...(this.#members.get(id) ?? [])]);
    const members = [...pubkeys].map((pubkey) => this.entry(community, pubkey));
    const roles = (community.state$.value?.roles ?? [])
      .filter((role) => !role.deleted && role.name)
      .map((role) => ({ id: role.role_id, name: role.name }));
    const profiles = members.filter((m) => m.displayName !== undefined || m.name !== undefined).length;
    return { members, roles, profiles };
  }

  /** Display names for `community`'s members and Roles, read when asked so they stay current. */
  lookup(community: ConcordCommunity): NameLookup {
    return {
      user: (pubkey) => this.name(community, pubkey),
      role: (id) =>
        community.state$.value?.roles.find((role) => role.role_id === id && !role.deleted)?.name || undefined,
    };
  }

  /** Stop watching communities and loading profiles. */
  dispose(): void {
    this.#subscription.unsubscribe();
    for (const sub of this.#watching.values()) sub.unsubscribe();
    this.#watching.clear();
  }
}
