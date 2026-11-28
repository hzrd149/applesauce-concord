# Architecture remediation plan

Branch `refactor/community-envelope-architecture` (based on `master`). This file is the handoff for resuming the review
and fix work on any machine. It is a planning artifact: keep it out of `CHANGELOG.md`, and it is not published (the
`deno.json` publish include list does not cover `.planning/`).

## Goal

The maintainer's review criteria for the storage/database migration and rewrite:

- clean code organisation and boundaries between subsystems;
- no overloaded classes;
- no large context objects passed around;
- no classes receiving more dependencies than they use;
- reactive streams for reactive properties;
- streams instead of event emitters, callbacks or imperative "notify/refresh" pokes where streams are simpler.

`CLAUDE.md` (a symlink to `AGENTS.md`) is authoritative for layer rules, gates, CHANGELOG rules, docs rules,
JSDoc/isolatedDeclarations and the streaming/relay-resilience rules.

## How the work is run

A manager session delegates each task to one implementer agent (isolated git worktree under `.claude/worktrees/`), then
to a separate reviewer agent that did not write the code. Reviewer verdicts are APPROVE or CHANGES REQUESTED; blocking
items go back to the implementer, then the same reviewer re-checks. Approved branches are rebased onto the branch tip and
fast-forward merged by the manager. A fresh set of independent reviewers, given only the criteria above, reviews the
whole branch at the end of each round.

### Rules for every implementer

- Work only on the assigned task; report neighbouring problems instead of fixing them.
- Behaviour-preserving refactors unless the task says otherwise. Protocol semantics, authority checks, fencing, durable
  ordering and relay-resilience guarantees must not weaken. If a finding is wrong or unsafe, stop and report.
- Prefer RxJS value streams (`runtime/value-stream.ts`) over callbacks for notifications; keep awaited commit/veto hooks
  as callbacks/ports. One writer per piece of state. Pass narrow dependencies with `pick()` (`runtime/pick.ts`); never
  spread whole context or runtime bags into constructors.
- Time-bounded checks use the community clock (`runtime/clock.ts` `CommunityClock`, `foldAt()`), not `Date.now()`.
- Gates before each commit, always with explicit paths while agent worktrees exist: `deno task check`,
  `deno task lint src/ e2e/`, `deno fmt --check` (format only touched files), `deno task test src/ e2e/` (focused first,
  full suite before the final report), `git diff --check`. Public API changes also need `deno publish --dry-run` (never
  `--allow-slow-types`) and a conscious update of `src/__tests__/index.test.ts`.
- Consumer-visible changes since the last release (v0.2.0) get one sentence in `CHANGELOG.md` under `## Unreleased` and
  the matching `docs/` page (`deno task docs:build`). Never-released API (for example the envelope store) needs no
  deprecation shims and no Fixed entries.
- Conformance ledger digests include file paths: when a mutated site moves, re-sweep it and re-stamp `sweptAt` with a
  commit that exists on the branch being handed back.
- In a worktree: confirm `git status` is clean, `git reset --hard refactor/community-envelope-architecture`,
  `deno install`, and `git submodule update --init refs/concord` when CORD specs are needed.
- Small logical commits staging only task files, each ending with
  `Co-Authored-By: Claude Opus 5.5 <noreply@anthropic.com>`. Never push; never merge into the refactor branch.
- Final report of at most 250 words: commits, what changed, gate results, deferrals, findings judged invalid.

### Do not regress

Authority `view$` + AuthorityStateStream; MaterialLedger as the single material writer; Publisher; DutyScope;
DiagnosticsSink; CommunityRuntime `Pick` slices; CommunityLifecycle teardown order and `abandon()`; `runtime/clock.ts`;
`PrivateEraRetention`; `helpers/control-write.ts`; `MembershipTransactions`; digest-keyed key memos (never raw secrets
in caches); the envelope view's settled hydration (`provisional` + `covers`, cleared by any non-additive change); store
`afterWrites`; `channelAccessPort` through the store scheduler.

## Progress so far

Starting point d5beca1. Round 1 ended at f4e154d (145 commits). Round 2 ended at b222841 (56 more commits). At b222841
`deno task release:check` passes in a clean checkout: 888 tests, docs build, publish dry run. Nothing is pushed or
published.

### Round 1 (d5beca1..f4e154d)

- One `ValueStream` pattern; public subjects read-only; `AbortSignal` cancellation; notification callbacks became
  streams; `sync/` no longer imports `administration/`; `helpers/` stays pure of client state.
- `sync.ts` 1,466 -> 142 lines; private channel facade 2,650 -> ~1,150; `CommunityWriters` (1,548) dissolved into typed
  parts; `CurrentSyncOptions` 23 -> 15 members.
- Bugs fixed: pin upkeep fencing, two diverging cleanup policies, timeline starvation under sustained traffic, the
  `streaming-writer-takeback` flake (repeated ECDH derivation; suite ~191 s -> ~127 s).

### Round 2 (f4e154d..b222841)

- R1: private-to-public conversion keeps private-era history; retention lives in `PrivateEraRetention`, not media.
- R2: public-to-private conversion proceeds past a silent relay (needs at least one completed relay read; CORD-03 §2).
- R3: failed community construction releases everything, including the envelope database; writer backstop records
  erased on leave; `foldControl` takes `{ nowMs }` and every caller folds at one community clock; private channel opens
  past 64 queue instead of dropping; `readRotation` retries bounded; docs note plaintext roots in `localStorage`.
- R5: `PrivateWriterReads` and `ChannelAccess` split into focused units (`ChannelHeldRepair`, `CoalescedJobPool`, ...).
- R6: membership transactions out of `ConcordClient` (`community-list/membership-transactions.ts`); Control write
  checks pure in `helpers/control-write.ts`; `runStream` -> `StreamRun` + `StreamAdmissions`; `authenticatePending`
  split into named steps.
- R7: `PrivateChannelScope` and `WriterContext` as type vocabulary, wired with `pick()`.
- R8: read-only streams on `ConcordInviteManager` and `CurrentSync`; runtime import cycles removed; deprecated envelope
  view aliases deleted; `ExtraRelays` moved from `helpers/` to `client/runtime/`.
- RH: authority no longer flaps during the community's own writes (settled hydration); refounding proof accepts two
  identical complete reads; `ChannelAccess` reads go through the store scheduler (`afterWrites`).
- R4: root rotation and writer take-back driven by streams; constructor 973 -> 654 lines with `lateBound` only for real
  cycles.
- RF: docs and CHANGELOG pass. Six Fixed entries were dropped because those APIs did not exist in v0.2.0 (commit
  8e0fc03; revert it if the maintainer wants them). `ConcordPrivateChannelOptions.now` stays public with an Added entry.

## Open decisions for the maintainer

- Apply the proposed `CLAUDE.md` update in `.planning/claude-md-proposal.diff` (`git apply --check` passes against
  `AGENTS.md`).
- `deno task release:check` fails in a checkout that has an untracked `.claude/` directory (the publish dry run sees a
  dirty tree). Either add `.claude/` to `.gitignore` or run the check from a clean worktree.

## Round 3 backlog

Findings from the fresh four-reviewer review at b222841. Line numbers were valid at b222841 and may drift. Recommended
order: all correctness items first (each with a failing test before the fix), then the organisation items with the
`community.ts` extractions first.

### Correctness

| ID | Finding | Suggested fix |
|---|---|---|
| C9 | `community.ts` ~2627-2633: `route()` at 256 in-flight writes only calls `report?.("unclassified")` and returns; `LiveReceive` passes no `report` (~749), so `sync/live-receive.ts` ~256-260 marks the wrap done. Live arrivals are dropped with no gap and no replay. The cap is reachable (scheduler 4 lanes x 64 pending plus live lanes). | Return a distinct "closed/overloaded" result so `LiveReceive` reports a data gap and the wrap stays replayable. |
| C10 | `storage/envelopes/store.ts` ~100-108: when the database `changes$` errors, only `views.fail()` runs; the store's `changes` never errors, and later refreshes or new views return to `ready` with no invalidations (`view-cache.ts` ~475-481, ~543). | A failed flag that errors `changes$`, keeps hydration at `error` and refuses new views. |
| C11 | Plaintext drafts survive leaving a community or losing a channel: no drafts cleanup surface (`storage/cleanup-coordinator.ts` ~37), `ConcordDraftStore` has no scope drop (`storage/drafts/types.ts` ~37-44); draft keys are built outside `keys.ts` with raw ids (`storage/drafts/key-value.ts` ~35, ~166-170). | Scope `drop` on the draft store, a drafts cleanup surface, hashed keys in `storage/key-value/keys.ts`. |
| C12 | `community.ts` ~761 builds its own `createAccountCleanup` when `host.cleanup` is missing; two standalone engines for one account can overwrite the cleanup journal (no compare-and-swap, `cleanup-coordinator.ts` ~243, ~530-545) and lose erasure intents. | Require an injected coordinator, or share one per (storage, account). |
| C13 | `community.ts` ~2036: `dispose()` never closes the envelope database (only `drain()` ~2126 does); a standalone engine disposed without draining keeps IndexedDB open. | Teardown step closing the database after accepted mutations settle. |
| C14 | `channels/private-channel.ts` ~308-312: `error$`, `historyError$`, `historySyncing$` are public writable `BehaviorSubject`s on the exported `ConcordPrivateChannel`; `historyError$` (~1214) is never cleared by a later successful run (`walk()` ~923 clears only `error$`). | Private subjects exposed via `asValueStream`; clear `historyError$` when a history run starts. Breaking for 0.2.0 consumers if those existed then: check, CHANGELOG. |
| C15 | `channels/channel-take-back-worker.ts` ~115-123, ~241: a same-revision `refresh()` marks a running job dirty without aborting; the old run then sets `clean[key]`, so `pending()` is false while a re-run is owed. | Refresh sequence number; only set `clean` if no refresh arrived after the run started. |
| C16 | `channels/private/writer-queue.ts` ~56-63 with `writer-transport.ts` ~66-71, ~105: under sustained overflow each `resync()` aborts and restarts the relay re-read, which may never complete. | Keep the gap until the resync batch settles, or mark it dirty instead of restarting. |
| C17 | `storage/key-value/writer-backstop-attempts.ts` ~26-29, ~126: module-global `erasures` and `lanes` maps are never pruned and are shared across storage instances. | Per-storage state (WeakMap keyed by storage); prune idle entries. |

Unreviewed by the correctness pass (cover in round 3 review): `membership-transactions.ts` beyond
`recordJoin`/`persistMaterialChange`, `sync/sync-stream.ts`, `administration/pending-refounding-store.ts`,
`channels/channel-visibility-reader.ts`, `channels/private/archive-read.ts`, `channels/private/read-keys.ts`,
`client.ts`. Also unverified: the `currentSync.events$` subscription near `community.ts` ~704 has no `takeUntil` and
relies on `CurrentSync.dispose()` completing `events$`.

### Organisation

| ID | Finding | Suggested fix |
|---|---|---|
| O17 | `community.ts` is still ~3,500 lines, constructor ~654-770 lines, ~90 fields, 76 private methods, and holds ingress and material logic. | Extract an `IngressRouter` (`route`, `admitChannelEnvelope`, `evidenceSources`, ~2618-2870) and a `MaterialCoordinator` (`proposeMaterial`, `commitMaterial`, `adoptRefounding`); move pure `reconcileMaterial` (~3146) to `helpers/local-material.ts`; keep a single `projections` field. |
| O18 | `CurrentSync` takes 17 options including five startup hooks (`prepare`, `opened`, `keys`, `adopted`, `settled`), `onEpoch`, `forwardHistory`, `migration.adopt`, and two routing callbacks (`ingress`, `routeIncoming`) differing only by a flag (`buildCurrentSync`, `community.ts` ~1422-1471). `RootRotation` takes ~25 closures; `LiveReceive` takes 7 positional args. | Emit phase and epoch changes on `events$` and let subscribers react; merge the routing callbacks; named options. |
| O19 | Remaining imperative pokes: `CurrentSync.refresh()` from ~9 sites with `#refreshing`/`#refreshRequested` flags; `Authority.refresh()` poked by `state/control-floors.ts` ~207; `ChannelTakeBackWorker.refresh()` from 7 sites; `writerBackstop.notifyWriterBackstop()` from 5 sites with JSON dedupe (`writer-backstop-service.ts` ~92-115); root rotation's internal `notify()` (~8 sites). | Input observables with `switchMap`; `floors$` into Authority's `combineLatest`; `policy$(channelId)`; per-channel `snapshot$` with `distinctUntilChanged`; one `evidence$`/`retry$` merge. |
| O20 | Community-to-client callbacks: `onInviteCreated`/`onInviteRevoked` (`community.ts` ~266-270, `client.ts` ~994-995), `host.materialInstalled` duplicated by `materialInstalls.next()`, `onRefounded`, deprecated `onDiagnostic`/`onRemoved`; the client lends `inviteLinks` back through `CommunityHost`. `client.giftWrapReceiver` changes after `start()` with no stream. `community.ts` ~660 reads material `.value` from the ledger but emits from `materialInstalls`. | `inviteChanges$`, `refounded$`, `material$` from one source; client subscribes; keep `onMaterialChange` as an awaited callback. |
| O21 | `invites/invite-manager.ts` ~576-581 calls `.next()` on entries, live and revoked in sequence (intermediate glitch); `#dirty` has 7 writers. `community-list-document.ts` `changed$` and `private-channel-host.ts` `#changes` are `Subject<void>` triggers over mutable fields. | Derive `live$`/`revoked$` from `entries$`; emit snapshots from one `scan`/state subject. |
| O22 | `helpers/` is not pure: `helpers/keys.ts` ~54-55 imports `operations/gift-wrap` and `factories/guestbook`; async signer functions `buildRefounding` (~826) and `wrapForTarget` (~659); `createCommunity` (`helpers/community.ts` ~129) depends on factories; cycles `helpers/rekey.ts`<->`operations/rekey.ts` and `helpers/community-list.ts`<->`helpers/community-list-wire.ts`. | Move signer/async and factory-dependent code to `operations/` or `client/administration/`; break the cycles. Public `/helpers` exports need CHANGELOG entries. |
| O23 | Material coordinate helpers are in `sync/` and duplicated: `sameMaterialCoordinate` (`sync/root-coordinate.ts` ~4), `explicitAncestors` (`sync/historical.ts` ~58), `sameActionCoordinate` (`runtime/community-runtime.ts` ~76), partial copies in `sync/history-proof.ts` ~58 and `community-list/membership-transactions.ts` ~450. | One `helpers/material.ts`. |
| O24 | About 3,600 lines of `writer-*` files live among 41 files in `channels/`; `runtime` is passed as the whole `CommunityRuntime`. | Move to `client/writers/` (update the CLAUDE.md subsystem list) with explicit ports. |
| O25 | `ConcordCommunityAdmin` receives `editionOptions`, `controlPorts` and `parts` (`community.ts` ~1167-1170) and, when `parts` is set, uses the options only for a pubkey check (`administration/admin.ts` ~738-747). `ChannelHandleContext` has 17 members including `owner: ConcordCommunity` (`channels/channel.ts` ~51); `channelMedia`, `channelEphemerals`, `channelProjection` are public `@internal` methods. `PrivateChannelHost` gets the whole `MaterialLedger` (uses `current`, `committed$`, `propose`). | `{editions, control, actions}` plus a standalone factory; private methods; narrow context; `Pick` of the ledger. |
| O26 | Folder leaks: `state/community-projections.ts` ~14 imports a runtime value from `channels/channel-view.ts` while `channels/` imports `state/`; the `Media` barrel re-exports `client/media/`; `runtime/environment.ts` depends on media types; `storage/media/memory.ts` sits at the folder root against the "own subfolder" rule. | Move `channel-view` into `state/`; list `media/` as a subsystem (see the CLAUDE.md proposal) or split the barrel; move the memory backend. |
| O27 | Storage: `community.ts` ~1710 calls `envelopeDatabase.communityState()` directly (a write transaction); `channels/channel-access-scope.ts` ~26-52 adapts the store back into a database-shaped port; `account-storage.ts` `report`/`onSettled` callbacks re-wrap the coordinator's `errors$`/`settled$` (duplicated in `community.ts` `ownCleanup` ~1735); `guestbook-retention.ts` uses a `report` callback and a hand-rolled dirty loop, and is community policy sitting in `storage/`; `BufferedNotices` is a custom single-subscriber replay buffer; partition-name literals in `community.ts` ~1988, ~2878, `writer-services.ts` ~89, `history-evidence.ts` ~47; dead keys `writerChatSourcesKey`, `writerChatFenceKey`, `writerMintKey` (`keys.ts` ~49-66); `ScheduledEnvelopeReader` also writes; `ConcordEnvelopePartition` re-declares ~15 store methods; `scheduler.ts` ~367 has a bottom-of-file import. | Expose `store.generation`; depend on the store/partition type; streams instead of callbacks; `ReplaySubject`; constants in `partitions.ts`; delete dead keys; rename to `ScheduledEnvelopeExecutor`. |
| O28 | Remaining all-relay barrier: `sync/sync-batch.ts` ~161-166 `forkJoin({events: toArray(), status})` is used without `until` by the exported `syncChannelEpochs` (`sync/channel-sync.ts` ~186) and `syncEpoch(s)` (`sync/epoch-walk.ts` ~136, ~288; `sync/epoch-selection.ts` ~384, ~489), so each epoch step waits for the slowest relay. | Streaming batch with an `until`/coverage result, or document them as complete-snapshot reads. |
| O29 | Small follow-ups: `AccountCleanupCoordinator` phased handle (removes three hand-built deferreds in `materialRemovalHooks`); a curried `pickFor<Target>()` that rejects keys the target does not declare. | Optional. |

### End of round 3

Docs and CHANGELOG pass, `deno task release:check` in a clean checkout, and a fresh independent review against the
criteria above.
