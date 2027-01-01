import { expect } from "@std/expect";
import type { ConcordChannelMessage } from "@applesauce/concord/client";
import { BehaviorSubject, of, Subject } from "rxjs";
import type { WatchEvent, WatchMessageEvent, WatchParams } from "../../../rpc/types.ts";
import type { SessionAccess } from "../../session.ts";
import { setCatchUpLimit, watchHandlers } from "../watch.ts";

const me = "a".repeat(64);
const bob = "b".repeat(64);
const msg = (id: string, at: number, pubkey = bob, content = id, tags: string[][] = []): ConcordChannelMessage => ({
  rumor: { id, kind: 9, pubkey, created_at: at, content, tags },
  content,
});

/** A one-community, one-channel client double; `live` pushes newest-first rows as `messages$` would. */
function fake(backlog: ConcordChannelMessage[]) {
  const live = new Subject<ConcordChannelMessage[]>();
  const channel = {
    id: "ch",
    messages$: live,
    // Like the library: newest first, only rows at or after `since`.
    messageWindow$: (
      { since = 0, limit = 1_000, before }: { since?: number; limit?: number; before?: { ms: number } } = {},
    ) => {
      const rows = backlog.filter((m) =>
        m.rumor.created_at >= since && (!before || m.rumor.created_at * 1000 < before.ms)
      );
      const page = rows.slice(0, limit);
      const last = page.at(-1);
      const complete = rows.length <= limit;
      return of({
        rows: page,
        provisional: false,
        complete,
        next: complete || !last ? undefined : { ms: last.rumor.created_at * 1000, id: last.rumor.id },
      });
    },
    timelineWindow$: (filters: { kinds?: number[]; authors?: string[] }[]) =>
      of({
        rows: backlog.map((m) => m.rumor).filter((r) =>
          filters.some((f) => (!f.kinds || f.kinds.includes(r.kind)) && (!f.authors || f.authors.includes(r.pubkey)))
        ),
        provisional: false,
        complete: true,
      }),
    findRumor: (id: string) => Promise.resolve(backlog.find((m) => m.rumor.id === id)?.rumor),
  };
  const community = {
    communityId: "c".repeat(64),
    state$: new BehaviorSubject({ metadata: { name: "Test" }, banlist: new Set<string>() }),
    channelViews$: new BehaviorSubject([{ channel_id: "ch", name: "general" }]),
    channels$: new BehaviorSubject([channel]),
    grants$: new BehaviorSubject(new Map<string, string[]>()),
    roles$: new BehaviorSubject([]),
    standingRoles$: new BehaviorSubject([]),
    admin: { hasPerm: () => false },
    dissolved$: new BehaviorSubject(false),
    status$: new BehaviorSubject({ phase: "live", epoch: 0, connected: true }),
    material: { owner: bob },
    nickname: (pubkey: string) => pubkey === bob ? "Bob" : pubkey === me ? "Claude" : undefined,
  };
  const client = {
    pubkey: me,
    communities$: new BehaviorSubject([{
      material: { community_id: community.communityId },
      metadata: { name: "Test" },
    }]),
    getCommunity: () => community,
  };
  const session = {
    client: () => Promise.resolve(client),
    directory: () => Promise.reject(new Error("none")),
  } as unknown as SessionAccess;
  return { live, session, community, client };
}

async function watch(
  backlog: ConcordChannelMessage[],
  params: WatchParams,
  push?: (live: Subject<ConcordChannelMessage[]>) => void,
  setup?: (community: ReturnType<typeof fake>["community"]) => void,
) {
  const { live, session, community } = fake(backlog);
  setup?.(community);
  const events: WatchEvent[] = [];
  const abort = new AbortController();
  const ready = Promise.withResolvers<void>();
  const run = watchHandlers(session)["watch"]!(params, {
    emit: (event) => {
      events.push(event as WatchEvent);
      if ((event as WatchEvent).type === "ready") ready.resolve();
    },
    signal: abort.signal,
    warn: () => {},
    progress: () => {},
  });
  void Promise.resolve(run).catch((error) => ready.reject(error));
  await ready.promise;
  push?.(live);
  await new Promise((resolve) => setTimeout(resolve, 10));
  abort.abort();
  await run;
  return Object.assign(events.filter((e): e is WatchMessageEvent => e.type === "message"), { all: events });
}

Deno.test("watch replays the backlog from the cursor, oldest first, minus skipped ids and my own", async () => {
  const backlog = [msg("new2", 120), msg("mine", 115, me), msg("new1", 110), msg("seen", 105), msg("old", 90)];
  const events = await watch(backlog, { community: "Test", since: 100, skip: ["seen"] });
  expect(events.map((e) => e.message.id)).toEqual(["new1", "new2"]);
  expect(events[0]).toMatchObject({ communityName: "Test", channelName: "general", reasons: [] });
  expect(events[0].message.authorName).toBe("Bob");
});

Deno.test("watch delivers live arrivals once, including late stragglers dated before them", async () => {
  const events = await watch([], { since: 100 }, (live) => {
    live.next([msg("b", 130)]);
    live.next([msg("b", 130), msg("late", 120)]);
    live.next([msg("b", 130), msg("late", 120), msg("ancient", 50)]);
  });
  expect(events.map((e) => e.message.id)).toEqual(["b", "late"]);
});

Deno.test("watch --for-me keeps only messages that concern me", async () => {
  const backlog = [
    msg("reply", 130, bob, "agreed", [["q", "mine"]]),
    msg("ping", 120, bob, "hey @Claude"),
    msg("chatter", 115),
    msg("mine", 110, me),
  ];
  const events = await watch(backlog, { community: "Test", since: 100, forMe: true });
  expect(events.map((e) => [e.message.id, e.reasons])).toEqual([["ping", ["mention"]], ["reply", ["reply"]]]);
  // The judged-out message is reported for the cursor, so a resume after I join its thread won't surface it late.
  expect(events.all.filter((e) => e.type === "seen")).toEqual([{ type: "seen", id: "chatter", createdAt: 115 }]);
});

const reply = (id: string, at: number, pubkey: string, root: string, rootAuthor = bob): ConcordChannelMessage => ({
  rumor: { id, kind: 1111, pubkey, created_at: at, content: id, tags: [["E", root], ["e", root], ["P", rootAuthor]] },
  content: id,
});

Deno.test("watch --for-me --threads joined knows threads I replied in long before the cursor", async () => {
  const backlog = [reply("theirs", 200, bob, "old-root"), reply("mine", 10, me, "old-root")];
  const events = await watch(backlog, { community: "Test", since: 100, forMe: true, threads: "joined" });
  expect(events.map((e) => [e.message.id, e.reasons])).toEqual([["theirs", ["thread"]]]);
});

Deno.test("watch --for-me wakes on replies only in threads I own: started, or whose owner line mentions me", async () => {
  const backlog = [
    reply("in-joined", 240, bob, "joined-root"),
    reply("in-named", 230, bob, "named-root"),
    reply("in-started", 220, bob, "my-root"),
    reply("forged-p", 210, bob, "joined-root", me),
    reply("lost-root", 205, bob, "missing-root", me),
    reply("mine", 150, me, "joined-root"),
    reply("in-context", 245, bob, "context-root"),
    msg("named-root", 50, bob, "Owner: @Claude, please take this"),
    msg("joined-root", 40, bob, "Owner: someone else"),
    msg("my-root", 20, me, "My question"),
    msg("context-root", 30, bob, "Owner: someone else\nBackground: @Claude fixed the old one"),
  ];
  const events = await watch(backlog, { community: "Test", since: 100, forMe: true });
  // Replying in a thread no longer subscribes me to it; a reply to my own message would still wake me (reason reply).
  // A sender-written P naming me proves nothing: ownership comes from the root as held, and an unfound root owns none.
  expect(events.map((e) => [e.message.id, e.reasons])).toEqual([
    ["in-started", ["reply", "thread"]],
    ["in-named", ["thread"]],
  ]);
});

Deno.test("watch --for-me judges role mentions with the library's CORD-04 §8 rule", async () => {
  const role = (id: string, name: string, mentionable: boolean) => ({
    role_id: id.repeat(64),
    name,
    rank: "V",
    permissions: "0",
    color: 0,
    display: false,
    mentionable,
    deleted: false,
  });
  const backlog = [
    msg("open", 130, bob, "hi @Agents", [["role", "1".repeat(64)]]),
    msg("closed", 120, bob, "hi @Mods", [["role", "2".repeat(64)]]),
    msg("untagged", 110, bob, "hi @Agents"),
  ];
  const events = await watch(backlog, { community: "Test", since: 100, forMe: true }, undefined, (community) => {
    community.standingRoles$.next([role("1", "Agents", true), role("2", "Mods", false)] as never);
    community.grants$.next(new Map([[me, ["1".repeat(64), "2".repeat(64)]]]));
  });
  // Mods is not mentionable and Bob lacks MENTION_EVERYONE; an untagged @Agents is plain text.
  expect(events.map((e) => [e.message.id, e.reasons])).toEqual([["open", ["role"]]]);
});

Deno.test("watch reports a failed catch-up and continues live delivery", async () => {
  const events = await watch([], { since: 100 }, (live) => live.next([msg("new", 120)]), (community) => {
    community.channels$.value[0].messageWindow$ = () => {
      throw Error("read failed");
    };
  });
  expect(events.all.find((e) => e.type === "gap")).toMatchObject({ reason: "failed", since: 100 });
  expect(events.map((event) => event.message.id)).toEqual(["new"]);
});

Deno.test("watch reports a gap when catch-up hits its limit before the cursor", async () => {
  setCatchUpLimit(2);
  try {
    const backlog = [msg("c", 130), msg("b", 120), msg("a", 110)];
    const events = await watch(backlog, { community: "Test", since: 100 });
    expect(events.map((e) => e.message.id)).toEqual(["b", "c"]);
    expect(events.all.find((e) => e.type === "gap")).toMatchObject({
      type: "gap",
      reason: "limit",
      since: 100,
      oldest: 120,
      channel: "ch",
    });
  } finally {
    setCatchUpLimit(2_000);
  }
});

/** Several fake communities behind one client whose joined list the test can change. */
function joined(names: string[]) {
  const all = new Map(names.map((name, i) => {
    const { community, live } = fake([]);
    const id = String(i + 1).repeat(64);
    Object.assign(community, {
      communityId: id,
      state$: new BehaviorSubject({ metadata: { name }, banlist: new Set<string>() }),
    });
    return [name, { id, community, live }] as const;
  }));
  const communities$ = new BehaviorSubject<{ material: { community_id: string }; metadata: { name: string } }[]>([]);
  const show = (...names: string[]) =>
    communities$.next(names.map((name) => ({ material: { community_id: all.get(name)!.id }, metadata: { name } })));
  const client = {
    pubkey: me,
    communities$,
    getCommunity: (id: string) =>
      [...all.values()].find((c) => c.id === id && communities$.value.some((s) => s.material.community_id === id))
        ?.community,
  };
  const session = {
    client: () => Promise.resolve(client),
    directory: () => Promise.reject(new Error("none")),
  } as unknown as SessionAccess;
  return { all, show, session };
}

/** Start a watch; returns its events and a stop function. */
async function start(session: SessionAccess, params: WatchParams) {
  const events: WatchEvent[] = [];
  const abort = new AbortController();
  const ready = Promise.withResolvers<void>();
  const run = watchHandlers(session)["watch"]!(params, {
    emit: (event) => {
      events.push(event as WatchEvent);
      if ((event as WatchEvent).type === "ready") ready.resolve();
    },
    signal: abort.signal,
    warn: () => {},
    progress: () => {},
  });
  void Promise.resolve(run).catch((error) => ready.reject(error));
  await ready.promise;
  const settle = () => new Promise((resolve) => setTimeout(resolve, 0));
  return {
    events,
    settle,
    done: run,
    kinds: () =>
      events.filter((e) => e.type !== "ready" && e.type !== "seen").map((e) =>
        e.type === "message"
          ? `message ${e.communityName} ${e.message.id}`
          : `${e.type} ${"communityName" in e ? e.communityName : ""} ${"reason" in e ? e.reason : ""}`.trim()
      ),
    stop: async () => {
      abort.abort();
      await run;
    },
  };
}

Deno.test("watch with no community picks up a community joined or created later and watches it", async () => {
  const w = joined(["Alpha", "Beta", "Mine"]);
  w.all.get("Mine")!.community.material.owner = me;
  w.show("Alpha");
  const s = await start(w.session, { since: 100 });
  w.show("Alpha", "Beta", "Mine");
  await s.settle();
  w.all.get("Beta")!.live.next([msg("b1", 150)]);
  await s.settle();
  expect(s.kinds()).toEqual([
    "community-added Beta joined",
    "community-added Mine created",
    "message Beta b1",
  ]);
  await s.stop();
});

Deno.test("watch drops a community that is left or dissolved, and says so once", async () => {
  const w = joined(["Alpha", "Beta"]);
  w.show("Alpha", "Beta");
  const s = await start(w.session, { since: 100 });
  w.all.get("Beta")!.community.dissolved$.next(true);
  w.show("Alpha");
  await s.settle();
  // Nothing more is delivered from either removed community.
  w.all.get("Alpha")!.live.next([msg("a1", 150)]);
  w.all.get("Beta")!.live.next([msg("b1", 150)]);
  await s.settle();
  w.show();
  w.all.get("Alpha")!.live.next([msg("a2", 160)]);
  await s.settle();
  expect(s.kinds()).toEqual([
    "community-removed Beta dissolved",
    "message Alpha a1",
    "community-removed Alpha left",
  ]);
  await s.stop();
});

Deno.test("watch reports a community a Refounding excluded us from as removed, not left", async () => {
  const w = joined(["Alpha", "Beta"]);
  w.show("Alpha", "Beta");
  const s = await start(w.session, { since: 100 });
  // The phase turns "removed" first; the client drops the membership afterwards.
  w.all.get("Beta")!.community.status$.next({ phase: "removed", epoch: 1, connected: true });
  w.show("Alpha");
  await s.settle();
  expect(s.kinds()).toEqual(["community-removed Beta removed"]);
  await s.stop();
});

Deno.test("watch communities: an explicit set never grows, and reports leaving one of them", async () => {
  const w = joined(["Alpha", "Beta", "Gamma"]);
  w.show("Alpha", "Beta");
  const s = await start(w.session, { since: 100, communities: ["Alpha", "Beta"] });
  w.show("Alpha", "Beta", "Gamma");
  await s.settle();
  w.all.get("Gamma")!.live.next([msg("g1", 150)]);
  w.show("Alpha", "Gamma");
  await s.settle();
  expect(s.kinds()).toEqual(["community-removed Beta left"]);
  await s.stop();
});

Deno.test("watch refuses community together with communities, and channel filters across several", async () => {
  const w = joined(["Alpha", "Beta"]);
  w.show("Alpha", "Beta");
  await expect(start(w.session, { community: "Alpha", communities: ["Beta"] })).rejects.toThrow("not both");
  await expect(start(w.session, { communities: ["Alpha", "Beta"], channels: ["general"] })).rejects.toThrow(
    "needs a single community",
  );
});

/** A session double whose client the test swaps in-process, the way a config reload or signer change does. */
function replaceable(initial: ReturnType<typeof fake>) {
  const replaced = new Subject<unknown>();
  let client: unknown = initial.client;
  const session = {
    client: () => Promise.resolve(client),
    directory: () => Promise.reject(new Error("none")),
    replaced$: replaced,
  } as unknown as SessionAccess;
  return {
    session,
    /** Install the client a reload or signer change built, and tell the session's watchers. */
    swap: (next: unknown) => {
      client = next;
      replaced.next(next);
    },
  };
}

Deno.test("watch ends when a config reload replaces the client, and a later call resumes on the replacement", async () => {
  const a = fake([msg("m1", 110)]);
  const b = fake([msg("m1", 110), msg("m2", 120)]);
  const { session, swap } = replaceable(a);
  const s = await start(session, { since: 100, skip: ["m1"] });
  swap(b.client); // a config.set reloaded the same identity onto a fresh client
  await s.done; // the stream ended instead of silently watching the disposed client
  // Cleanup: late arrivals on the disposed client reach nobody.
  a.live.next([msg("late", 130)]);
  await s.settle();
  expect(s.kinds()).toEqual([]);
  // The caller reconnects: the new stream watches the replacement and resumes without repeats.
  const t = await start(session, { since: 100, skip: ["m1"] });
  expect(t.kinds()).toEqual(["message Test m2"]);
  await t.stop();
});

Deno.test("watch ends when the signer changes identity, and refuses to resume another identity's cursor", async () => {
  const other = "d".repeat(64);
  const a = fake([msg("m1", 110)]);
  const b = fake([msg("theirs", 115)]);
  b.client.pubkey = other; // the daemon now signs as someone else
  const { session, swap } = replaceable(a);
  const s = await start(session, { since: 100, signer: me });
  swap(b.client);
  await s.done;
  // Reconnecting with the old identity's cursor is refused: no backlog, no ready, no resume. (A plain call, since
  // `start` waits for a ready that a refused stream never emits.)
  const refusedEvents: WatchEvent[] = [];
  const abort = new AbortController();
  const refused = watchHandlers(session)["watch"]!({ since: 100, skip: ["m1"], signer: me }, {
    emit: (event) => refusedEvents.push(event as WatchEvent),
    signal: abort.signal,
    warn: () => {},
    progress: () => {},
  });
  expect(await refused).toBe(null);
  expect(refusedEvents).toEqual([]);
  // The new identity's own watch runs normally.
  const t = await start(session, { since: 100, signer: other });
  expect(t.kinds()).toEqual(["message Test theirs"]);
  await t.stop();
});
