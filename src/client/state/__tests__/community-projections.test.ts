import { expect } from "@std/expect";
import { describe, it } from "@std/testing/bdd";
import type { RelayPool } from "applesauce-relay";
import { BehaviorSubject, map, NEVER, of, Subject } from "rxjs";
import { MOD_ROLE, modern } from "@/helpers/__tests__/control-write-fixtures.ts";
import { createLegacyCommunity } from "@/helpers/__tests__/test-utils.ts";
import type { CategoryDocument } from "@/helpers/categories.ts";
import { foldControl } from "@/helpers/control.ts";
import type { ChannelMetadata, CommunityState, EveryoneRole } from "@/types.ts";
import { buildCommunityProjections } from "@/client/state/community-projections.ts";
import type { ConcordCommunityView } from "@/client/state/authority.ts";

const OWNER = "aa".repeat(32);
const id = (n: number): string => n.toString(16).padStart(64, "0");
const channel = (n: number, fields: Partial<ChannelMetadata> = {}): ChannelMetadata => ({
  channel_id: id(n),
  name: `c${n}`,
  private: false,
  ...fields,
});
const category = (n: number, fields: Partial<CategoryDocument> = {}): CategoryDocument => ({
  id: id(0x100 + n),
  name: `k${n}`,
  deleted: false,
  fields: {},
  ...fields,
});

async function harness() {
  const { material } = await createLegacyCommunity({ ownerPubkey: OWNER, name: "Order", relays: [] });
  const state$ = new BehaviorSubject<CommunityState>(foldControl([], material));
  const handles = new Map<string, { id: string }>();
  const disposed$ = new Subject<void>();
  const projections = buildCommunityProjections({
    state$,
    view$: state$.pipe(map((state) => ({ state, material }) as unknown as ConcordCommunityView)),
    pubkey: OWNER,
    channel: (channelId) => {
      if (!handles.has(channelId)) handles.set(channelId, { id: channelId });
      return handles.get(channelId)!;
    },
    extraRelays$: NEVER,
    epoch$: of(0),
    material$: of(material),
    transport: () => [],
    communityRelays: () => [],
    pool: {} as RelayPool, // Only state-derived reads are subscribed here.
    phase$: of("live"),
    error$: of(null),
    disposed$,
  });
  const update = (patch: Partial<CommunityState>) => state$.next({ ...state$.value, ...patch });
  return { projections, update, dispose: () => disposed$.next() };
}

describe("community sidebar projections (CORD-03 §§2, 4)", () => {
  it("standingRoles$ reacts to verification-only gaps without display Role changes and dedupes unrelated state", async () => {
    const { state } = await modern();
    const { projections, update, dispose } = await harness();
    update(state);
    const standing: string[][] = [];
    let displayChanges = 0;
    let completed = false;
    const display = projections.roles$.subscribe(() => displayChanges++);
    const verified = projections.standingRoles$.subscribe({
      next: (roles) => standing.push(roles.map((role) => role.role_id)),
      complete: () => completed = true,
    });
    const ids = state.roles.map((role) => role.role_id);
    const verification = state.controlVerification!;
    update({ members: new Set([OWNER]) });
    expect(standing).toEqual([ids]);
    update({ controlVerification: { ...verification, suspended: new Set([MOD_ROLE]) } });
    expect(displayChanges).toBe(1);
    expect(standing).toEqual([ids, ids.filter((id) => id !== MOD_ROLE)]);
    update({ metadata: { name: "Unrelated metadata", relays: [] } });
    expect(standing).toHaveLength(2);
    update({ controlVerification: verification });
    expect(displayChanges).toBe(1);
    expect(standing).toEqual([ids, ids.filter((id) => id !== MOD_ROLE), ids]);
    // A refold can rebuild equal Role objects; content equality must still keep this read quiet.
    update({ roles: state.roles.map((role) => ({ ...role })) });
    expect(standing).toHaveLength(3);
    update({ roles: state.roles.map((role) => role.role_id === MOD_ROLE ? { ...role, name: "Changed" } : role) });
    expect(standing).toHaveLength(4);
    dispose();
    expect(completed).toBe(true);
    display.unsubscribe();
    verified.unsubscribe();
  });

  it("emits channels in sidebar order and re-emits on reorder", async () => {
    const { projections, update } = await harness();
    update({ channels: [channel(1, { position: "M" }), channel(2, { position: "B" }), channel(3)] });
    const orders: string[][] = [];
    const sub = projections.channelViews$.subscribe((views) => orders.push(views.map((v) => v.channel_id)));
    update({ channels: [channel(1, { position: "A" }), channel(2, { position: "B" }), channel(3)] });
    sub.unsubscribe();
    expect(orders).toEqual([[id(2), id(1), id(3)], [id(1), id(2), id(3)]]);
  });

  it("arranges accessible channels and hides categories with nothing visible", async () => {
    const { projections, update } = await harness();
    const staff = category(1, { position: "B" });
    const secret = category(2, { position: "C" });
    const empty = category(3, { position: "D" });
    update({
      categories: [staff, secret, empty],
      channels: [
        channel(1),
        channel(2, { category: staff.id }),
        // A private channel without a held key is not accessible, so its Category stays hidden.
        channel(3, { category: secret.id, private: true }),
      ],
    });
    let groups: { category?: string; channels: string[] }[] = [];
    const sub = projections.arrangement$.subscribe((value) =>
      groups = value.map((g) => ({ category: g.category?.id, channels: g.channels.map((c) => c.channel_id) }))
    );
    expect(groups).toEqual([{ category: undefined, channels: [id(1)] }, { category: staff.id, channels: [id(2)] }]);
    sub.unsubscribe();
  });

  it("keeps channel handles stable across rename, re-file and reorder", async () => {
    const { projections, update } = await harness();
    const staff = category(1);
    update({ categories: [staff], channels: [channel(1), channel(2)] });
    const emissions: { id: string }[][] = [];
    const sub = projections.channels$.subscribe((handles) => emissions.push(handles as { id: string }[]));
    update({ channels: [channel(1, { name: "renamed", category: staff.id }), channel(2, { position: "A" })] });
    sub.unsubscribe();
    const first = new Set(emissions[0]);
    expect(emissions.at(-1)!.every((handle) => first.has(handle))).toBe(true);
  });

  it("emits categories, overwrites, sync and Roles v2 only on their own changes", async () => {
    const { projections, update } = await harness();
    const counts = { categories: 0, overwrites: 0, sync: 0, v2: 0 };
    const subs = [
      projections.categories$.subscribe(() => counts.categories++),
      projections.channelOverwrites$.subscribe(() => counts.overwrites++),
      projections.channelSync$.subscribe(() => counts.sync++),
      projections.rolesV2$.subscribe(() => counts.v2++),
    ];
    expect(counts).toEqual({ categories: 1, overwrites: 1, sync: 1, v2: 1 });
    // A membership fold and a Control refold that rebuilds identical slices emit nothing.
    update({ members: new Set([OWNER]) });
    update({
      categories: [category(1)],
      channelSync: new Map([[id(1), category(1).id]]),
      channelOverwrites: new Map([[id(1), [{
        scope: id(1),
        target: { kind: "everyone" },
        allow: 0n,
        deny: 1n << 14n,
      }]]]),
    });
    expect(counts).toEqual({ categories: 2, overwrites: 2, sync: 2, v2: 1 });
    update({
      categories: [category(1)],
      channelSync: new Map([[id(1), category(1).id]]),
      channelOverwrites: new Map([[id(1), [{
        scope: id(1),
        target: { kind: "everyone" },
        allow: 0n,
        deny: 1n << 14n,
      }]]]),
      members: new Set(),
    });
    expect(counts).toEqual({ categories: 2, overwrites: 2, sync: 2, v2: 1 });
    update({ everyone: {} as EveryoneRole });
    expect(counts).toEqual({ categories: 2, overwrites: 2, sync: 2, v2: 2 });
    for (const sub of subs) sub.unsubscribe();
  });
});
