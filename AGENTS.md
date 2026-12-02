# Repository instructions

## Workflow and change tracking

- Commit after significant changes or features, staging only task-owned files; preserve unrelated user work.
- Record only consumer-facing breaking changes (major), new features (minor), and fixes (patch) in `CHANGELOG.md` under
  `## Unreleased`; move them to a version section only when cutting that version. Describe the impact on library
  consumers. Exclude internal maintenance, agent instructions, planning artifacts, and development workflow changes
  unless they change the library's public API or consumer-visible behavior.
- Write `CHANGELOG.md` for downstream developers and agents building encrypted chat apps on this library. Keep each
  entry to at most one long sentence in plain language: state what was fixed, changed, or added and which API or
  behavior it touches so readers know where to look next. Skip bug mechanics, root causes, and protocol jargon.
- Current configs and source beat stale README text, docs, and planning history.
- Keep `docs/` concise: task-focused prose and pseudocode explaining what apps can do. No type dumps, signatures,
  retry/diagnostic minutiae or appended caveat piles; exact API lives in JSDoc and the JSR docs.

## Toolchain and verification

- `deno.json` is authoritative for `@applesauce/concord`: Deno-native TypeScript published directly to JSR. Do not
  introduce an npm/tsc build, `package.json`, or `dist/`.
- Use `deno install` for the configured manual `nodeModulesDir`. Resolve dependency versions through `deno.json`; do not
  assume sibling checkout links exist. Keep external source imports bare and relative imports suffixed `.ts`. Test code
  (`src/**/__tests__/`, `e2e/`, `conformance/`) imports library modules through the `@/` alias for `src/`
  (`@/client/community.ts`); same-folder imports stay `./`. Library source keeps relative imports.
- Library gates: `deno task check` (checks `src/`, `e2e/` and `conformance/`), `deno task lint`, `deno fmt --check`, and
  `deno task test`. Format only intended files with `deno fmt <paths>`; use `git diff --check` before committing.
- Focus tests with `deno task test src/helpers/__tests__/invite-bundle.test.ts`, optionally `--filter "text"`. Tests use
  `@std/testing`/`@std/expect`; keep op/resource sanitizers enabled.
- Put suites in `__tests__/` beside the tested module and name them `<module>.test.ts` or `<module>.<scenario>.test.ts`;
  tests of shared test utilities stay beside those utilities in `__tests__/`; end-to-end workflows belong in a
  feature-area folder of root `e2e/` (`e2e/<area>/<workflow>.test.ts`, shared fixtures in `e2e/fixtures/`); keep the
  area list in `e2e/README.md` current.
- Root `conformance/` holds the MUST/SHOULD conformance ledger (`ledger.ts`, rules mapped to the `src/`-relative tests
  that prove them), the guard-mutation manifest (`mutations.ts`) and the scratch-clone sweep runner (`sweep.ts`), with
  their guards in `conformance/__tests__/`. When renaming, moving or deleting a cited test, update its ledger row.
- Run module tests with `deno task test:unit`, end-to-end tests with `deno task test:e2e`, conformance guards with
  `deno task test:conformance`, or all of them with `deno task test`.
- `deno task test` preloads `src/__tests__/preload.ts`, which memoizes `groupKey` derivation and wrapped-event signature
  checks (the suite's dominant CPU cost); run focused files through `deno task test <path>` so it applies. Keep tests
  fast: no fixed real-time sleeps (use `settle()`, `waitFor`, `settleFlush()` for the auto-save debounce, `ManualClock`
  or `FakeTime`), shrink datasets through internal knobs such as `setScanBudget`, and split a file that runs past ~10 s,
  because tests run in parallel only across files.
- The test task grants only `--allow-read=src,e2e,conformance --allow-env=DEBUG,TERM`, with no network access. Fix leaks
  and unintended I/O rather than broadening permissions or disabling sanitizers.
- `docs/` is a VitePress workspace (`deno task docs:dev`, `deno task docs:build`). Update the matching guide or
  reference page when public API or behavior changes; the build fails on dead links.

## Layer boundaries and public surface

- `src/helpers/`: pure protocol codecs, key/permission math, and total folds; malformed events must not abort a fold.
  Keep client state and network I/O out. `src/operations/` composes rumor drafts; `src/factories/` builds unsigned
  rumors.
- `src/client/state/` composes community state; channel, pin and invite observations live with their client subsystems.
  `src/client/client.ts` manages multiple communities; `src/client/community.ts` wires per-community sync/publish, not
  independent fold or authority logic.
- Client subsystems live in
  `src/client/{runtime,sync,state,community-list,invites,channels,administration,pins,storage}/`, with module tests in
  each subsystem's `__tests__/`; shared client test utilities stay in `src/client/__tests__/`. Keep `client.ts`,
  `community.ts`, and the public `index.ts` at the client root; import subsystem modules directly.
- `src/client/storage/{key-value,envelopes,drafts,media}/` hold storage contracts at the folder root, with each
  database-specific implementation in its own subfolder (`envelopes/indexeddb/`, `drafts/sqlite/`); their `index.ts`
  barrels exist only for the public `KeyValue`/`Envelopes`/`Drafts`/`Media` namespaces, and every `concord:` storage key
  is built in `storage/key-value/keys.ts`. Database plumbing shared across stores (IndexedDB request/transaction/open
  helpers) lives in `storage/helpers/`, never in the public `src/helpers/`.
- Public imports are the six `deno.json` barrels: root, `/helpers`, `/operations`, `/factories`, `/casts`, `/client`. No
  public deep wildcard imports. Update `src/__tests__/index.test.ts` consciously when changing exports.
- Root `src/index.ts` exposes layer namespaces plus types/client/logger. Preserve its `helpers/register.ts` side effect
  (hidden-content encryption kinds 13302/13303) and cast getter registration in `src/casts/index.ts`.
- List getter types are explicit `ConcordCommunityListUser`/`ConcordInviteListUser` interfaces, not ambient
  augmentation.
- Exported signatures need explicit types and JSDoc for `isolatedDeclarations` and JSR slow-types compliance; never use
  `--allow-slow-types`. Publishing dry runs are not required for verification.

## CLI workspace member

- `cli/` is the `@applesauce/concord-cli` package: a cliffy `concord` command plus a per-data-directory daemon
  (`cli/src/daemon/`) that owns the signer, one `ConcordClient` and SQLite storage; commands call it with NDJSON
  JSON-RPC over a Unix socket, and `cli/src/rpc/methods.ts` is the shared method map.
- The CLI imports the library only through its public barrels (`@applesauce/concord`, `/client`, `/helpers`). It has its
  own `compilerOptions` (Deno + DOM libs, no `isolatedDeclarations`, since cliffy builders cannot be annotated) and its
  `main.ts` exports nothing.
- Run it with `deno task cli …` and test it with `deno task test:cli` (temp dirs and Unix sockets need write/net
  access); the library `test` tasks ignore `cli/`. Keep `docs/guide/cli.md` current when commands change.

## Data flow

- Relays only store gift wraps (kind 1059, ephemeral 21059). Every community document is a rumor sealed and wrapped with
  a plane key derived from the community root (`src/helpers/keys.ts`, `gift-wrap.ts`; CORD-02). Relay filters on inner
  kinds match nothing.
- Planes: control (kind 3308 editions, plaintext seals so signatures survive re-wrapping), guestbook (membership), and
  one plane per channel. Rekeys/refoundings advance epochs (`rotation.ts`, `refounding.ts`, `helpers/rekey.ts`).
- Inbound: current and historical sync decode and verify wraps through `client/sync/receive.ts` into scoped envelope
  partitions; Authority folds bounded evidence into a coherent material/state view, while channel handles expose
  timelines and the community exposes derived observables (`metadata$`, `channels$`, `roles$`, `members$`).
- Outbound: feature services build rumors through factories and operations, then use Publisher for guarded seal/wrap
  publication and durable local admission.
- `docs/guide/concepts.md` explains planes, editions, and authority; `docs/agents.md` lists consumer-facing rules.

## Streaming and relay resilience

- Default to RxJS streams for Nostr reads: authenticate and admit arrivals incrementally, update reactive projections,
  and reevaluate decisions as their required evidence becomes available. A slow, silent, or offline relay must not hold
  back usable results already returned by other relays.
- Keep usable-state readiness separate from finite-read completion, per-relay coverage, and historical completeness. Do
  not turn incremental loaders into all-relay readiness barriers with `toArray()`, `forkJoin`, or `lastValueFrom()`;
  finite aggregation belongs only at a boundary that actually requires a complete snapshot.
- Use the installed Applesauce loader/relay completion, liveness, cancellation, and AUTH mechanisms before adding custom
  orchestration. Check their actual semantics: generic completion, timeout, or a skipped relay is not proof of EOSE or
  complete evidence, and an unknown relay is not automatically known unhealthy.
- Advance epochs from verified protocol evidence, not an arbitrary relay quorum or an implicit requirement that all
  configured relays finish. Document any required proof barrier, keep late evidence actionable, and preserve
  dissolution, revocation, source-isolation, and serialized commit checks.
- Keep ingress bounded and cancellation drainable; incremental processing must not hide an unbounded queue or move the
  wait into persistence, signer calls, or observer notification. Separate read projections from irreversible authority
  effects where incomplete evidence requires it.
- Test a healthy relay alongside slow and never-completing peers: content and eligible decisions must progress before
  those peers settle, coverage must remain honest, and late conflicting evidence and disposal must behave correctly.
  Assert public observables and startup behavior, not merely internal event arrival.

## Protocol and release constraints

- Consult CORD specifications and the admin/invite guides before changing semantics: an invite bundle's `expires_at` is
  Unix ms (Invite List entries and API fields stay seconds); grants require the strict target-rank rule. Check current
  `src/` paths when older docs mention `packages/concord`.
- Cite actual CORD sections in protocol code; `src/__tests__/cord-wire-fixtures.ts` supplies the citation guard
  registry.
- The CORD specs (`01.md`–`08.md`) live in the `refs/concord` git submodule (upstream `concord-protocol/concord`); read
  them there. Always follow the latest upstream spec over backwards compatibility with older revisions:
  `git submodule update --remote refs/concord` before protocol work.
- Pin the normative Concord revision when implementing protocol changes (keep `cord-wire-fixtures.ts` matching the
  submodule commit), and compare its wire, authority, and compaction rules with the implementation; a passing legacy
  suite is not evidence of compatibility with a newer revision.
- Verify relay-returned data before retaining it; filters are not proof. Authority requires permission bits and strict
  rank against the owner-rooted chain. Keep rumor signing at the seal/wrap boundary.
- Synchronization starts at accepted current material; authority progression must not depend on bulk message history.
  Serialize verified material commits, preserve required authority/dissolution barriers, and keep optional historical
  reads separate from current-state installation; missing historical epoch keys must not block accepted current reads.
- Publishing is handled manually by the user, not by agents. Agents must not run `deno publish` (including `--dry-run`),
  `deno task publish`, or `deno task release:check` (which includes a publish dry run). Verify changes with the library
  gates and, when relevant, the docs build instead.
