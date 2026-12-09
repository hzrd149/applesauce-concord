import type { RelayPool } from "applesauce-relay";
import { combineLatest, distinctUntilChanged, map, type Observable, shareReplay, switchMap, takeUntil } from "rxjs";
import type { CategoryDocument } from "../../helpers/categories.ts";
import { arrangeChannels, type ChannelGroup, sortChannels } from "../../helpers/channel-order.ts";
import type { ChannelOverwrite } from "../../helpers/channel-permissions.ts";
import { hasChannelKey } from "../../helpers/community.ts";
import { communityChannelPermissions } from "../../helpers/permissions.ts";
import { standingRoles } from "../../helpers/control-write.ts";
import { getCommunityMediaServers, sameMediaServers } from "../../helpers/media-servers.ts";
import { sameRelaySet } from "../../helpers/relays.ts";
import {
  type CommunityMetadata,
  type CommunityState,
  type ConcordCommunityStatus,
  type ConcordSyncPhase,
  PERM,
  type Role,
} from "../../types.ts";
import { type ChannelView, channelViews, sameChannelViews } from "../channels/channel-view.ts";
import { connectedRelays$ } from "../runtime/auth.ts";
import type { ConcordCommunityView } from "./authority.ts";

/** What {@link buildCommunityProjections} derives the community's public reads from. */
export interface CommunityProjectionSources<C> {
  /** The accepted folded state. */
  readonly state$: Observable<CommunityState>;
  /** Material, state and channel routes from one revision. */
  readonly view$: Observable<ConcordCommunityView>;
  /** The member whose channel visibility is judged. */
  readonly pubkey: string;
  /** The stable channel object for a visible channel id. */
  channel(channelId: string): C;
  /** The transport extras, the root epoch and committed material: any move re-derives {@link transport}. */
  readonly extraRelays$: Observable<unknown>;
  readonly epoch$: Observable<number>;
  readonly material$: Observable<unknown>;
  /** The merged transport relay set. */
  transport(): string[];
  /** The community's own relay set, normalized. */
  communityRelays(): string[];
  /** Whose sockets {@link CommunityProjections.connected$} watches. */
  readonly pool: RelayPool;
  readonly phase$: Observable<ConcordSyncPhase>;
  readonly error$: Observable<string | null>;
  /** Completes the long-lived projections. */
  readonly disposed$: Observable<void>;
}

/** The community's derived public reads; each emits only when its own slice changes. */
export interface CommunityProjections<C> {
  readonly dissolved$: Observable<boolean>;
  readonly metadata$: Observable<CommunityMetadata | undefined>;
  readonly mediaServers$: Observable<string[]>;
  readonly channelViews$: Observable<ChannelView[]>;
  readonly channels$: Observable<C[]>;
  readonly categories$: Observable<readonly CategoryDocument[]>;
  readonly arrangement$: Observable<ChannelGroup<ChannelView>[]>;
  readonly channelOverwrites$: Observable<ReadonlyMap<string, readonly ChannelOverwrite[]>>;
  readonly channelSync$: Observable<ReadonlyMap<string, string>>;
  readonly rolesV2$: Observable<boolean>;
  channelPermissions$(channelId: string, member: string): Observable<bigint | undefined>;
  readonly roles$: Observable<Role[]>;
  readonly standingRoles$: Observable<Role[]>;
  readonly grants$: Observable<Map<string, string[]>>;
  readonly banlist$: Observable<Set<string>>;
  readonly inviteLinks$: Observable<Set<string>>;
  readonly members$: Observable<Set<string>>;
  readonly relays$: Observable<string[]>;
  readonly communityRelays$: Observable<string[]>;
  readonly connected$: Observable<boolean>;
  readonly status$: Observable<ConcordCommunityStatus>;
}

/** Content equality for the member/ban sets, which are rebuilt on every fold. */
function sameSet(a: ReadonlySet<string>, b: ReadonlySet<string>): boolean {
  if (a === b) return true;
  if (a.size !== b.size) return false;
  for (const value of a) if (!b.has(value)) return false;
  return true;
}

const NO_CATEGORIES: readonly CategoryDocument[] = Object.freeze([]);
const NO_OVERWRITES: ReadonlyMap<string, readonly ChannelOverwrite[]> = new Map();
const NO_SYNC: ReadonlyMap<string, string> = new Map();

/** Content equality for the folded Categories, which a Control refold rebuilds even when unchanged. */
function sameCategories(a: readonly CategoryDocument[], b: readonly CategoryDocument[]): boolean {
  return a === b || (a.length === b.length &&
    a.every((category, i) =>
      category.id === b[i].id && category.name === b[i].name && category.position === b[i].position &&
      JSON.stringify(category.fields) === JSON.stringify(b[i].fields)
    ));
}

/** Content equality for scope-keyed maps rebuilt by every Control refold. */
function sameMap<V>(
  a: ReadonlyMap<string, V>,
  b: ReadonlyMap<string, V>,
  same: (x: V, y: V) => boolean,
): boolean {
  if (a === b) return true;
  if (a.size !== b.size) return false;
  for (const [key, value] of a) {
    const other = b.get(key);
    if (other === undefined || !same(value, other)) return false;
  }
  return true;
}

function sameOverwrites(a: readonly ChannelOverwrite[], b: readonly ChannelOverwrite[]): boolean {
  return a.length === b.length &&
    a.every((rule, i) =>
      rule.scope === b[i].scope && rule.allow === b[i].allow && rule.deny === b[i].deny &&
      rule.target.kind === b[i].target.kind &&
      (rule.target.kind === "everyone" || rule.target.id === (b[i].target as { id?: string }).id)
    );
}

/** The fold rebuilds Role objects; preserve notifications only for actual selected Role content changes. */
function sameRoles(a: readonly Role[], b: readonly Role[]): boolean {
  return a === b ||
    (a.length === b.length && a.every((role, index) => JSON.stringify(role) === JSON.stringify(b[index])));
}

/**
 * Derive the community's public reads. Nothing subscribes here: each read stays cold until an app observes it.
 *
 * @param sources The state, transport and lifecycle streams.
 * @returns The derived reads.
 */
export function buildCommunityProjections<C>(sources: CommunityProjectionSources<C>): CommunityProjections<C> {
  const { state$, disposed$ } = sources;
  const dissolved$ = state$.pipe(
    map((s) => s.dissolved),
    distinctUntilChanged(),
  );
  // Membership-only updates reuse the selected Control slices.
  const slice = <T>(select: (s: CommunityState) => T): Observable<T> =>
    state$.pipe(map(select), distinctUntilChanged());
  // CHAN-06: key delivery alone can change accessibility without a Control edit.
  const channelViews$ = sources.view$
    .pipe(
      map(({ state, material }) =>
        channelViews(sortChannels(state.channels), (c) =>
          (!state.everyone ||
            ((communityChannelPermissions(state, c.channel_id, sources.pubkey) ?? 0n) & PERM.VIEW_CHANNEL) !== 0n) &&
          (!c.private || hasChannelKey(material, c.channel_id)))
      ),
      distinctUntilChanged(sameChannelViews),
      takeUntil(disposed$),
    );
  const categories$ = state$.pipe(
    map((s) => s.categories ?? NO_CATEGORIES),
    distinctUntilChanged(sameCategories),
  );
  // The epoch covers a Refounding's new relay set; material$ covers other material writes.
  const relays$ = combineLatest([sources.extraRelays$, sources.epoch$, sources.material$]).pipe(
    map(() => sources.transport()),
    distinctUntilChanged(sameRelaySet),
    takeUntil(disposed$),
    shareReplay({ bufferSize: 1, refCount: true }),
  );
  // Only committed material changes the community's own set; extras and migration overlap never reach it.
  const communityRelays$ = sources.material$.pipe(
    map(() => sources.communityRelays()),
    distinctUntilChanged(sameRelaySet),
    takeUntil(disposed$),
    shareReplay({ bufferSize: 1, refCount: true }),
  );
  const connected$ = relays$.pipe(
    switchMap((relays) => connectedRelays$(sources.pool, relays)),
    takeUntil(disposed$),
  );
  return {
    dissolved$,
    metadata$: slice((s) => s.metadata),
    mediaServers$: state$.pipe(
      map((s) => getCommunityMediaServers(s.metadata)),
      distinctUntilChanged<string[]>(sameMediaServers),
    ),
    channelViews$,
    channels$: channelViews$.pipe(
      map((channels) => channels.map((channel) => sources.channel(channel.channel_id))),
      distinctUntilChanged((a, b) => a.length === b.length && a.every((channel, i) => channel === b[i])),
    ),
    categories$,
    // CORD-03 §4: a Category shows only while the viewer can see one of its Channels.
    arrangement$: combineLatest([channelViews$, categories$]).pipe(
      map(([views, categories]) => arrangeChannels(views.filter((view) => view.accessible), categories)),
    ),
    channelOverwrites$: state$.pipe(
      map((s) => s.channelOverwrites ?? NO_OVERWRITES),
      distinctUntilChanged((a, b) => sameMap(a, b, sameOverwrites)),
    ),
    channelSync$: state$.pipe(
      map((s) => s.channelSync ?? NO_SYNC),
      distinctUntilChanged((a, b) => sameMap(a, b, (x, y) => x === y)),
    ),
    rolesV2$: slice((s) => s.everyone !== undefined),
    channelPermissions$: (channelId, member) =>
      state$.pipe(
        map((s) => communityChannelPermissions(s, channelId, member)),
        distinctUntilChanged(),
        takeUntil(disposed$),
      ),
    roles$: slice((s) => s.roles),
    standingRoles$: state$.pipe(
      map(standingRoles),
      distinctUntilChanged<Role[]>(sameRoles),
      takeUntil(disposed$),
    ),
    grants$: slice((s) => s.grants),
    banlist$: slice((s) => s.banlist),
    inviteLinks$: slice((s) => s.inviteLinks),
    // `members` is rebuilt by every guestbook/presence fold, so compare by content.
    members$: state$.pipe(
      map((s) => s.members),
      distinctUntilChanged((before, after) => sameSet(before, after)),
    ),
    relays$,
    communityRelays$,
    connected$,
    status$: combineLatest({
      phase: sources.phase$,
      epoch: sources.epoch$,
      dissolved: dissolved$,
      connected: connected$,
      error: sources.error$,
    }).pipe(
      map(({ dissolved, ...s }): ConcordCommunityStatus => ({
        ...s,
        phase: dissolved ? "dissolved" : s.phase,
      })),
      distinctUntilChanged(
        (a, b) => a.phase === b.phase && a.epoch === b.epoch && a.connected === b.connected && a.error === b.error,
      ),
      takeUntil(disposed$),
      shareReplay(1),
    ),
  };
}
