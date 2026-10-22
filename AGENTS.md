# Repository instructions

## Workflow and change tracking

- Start edits through `/gsd-quick` (small fixes/docs), `/gsd-debug` (bugs), or `/gsd-execute-phase` (planned work),
  unless the user explicitly bypasses GSD. Keep its planning artifacts in sync.
- Commit after significant changes or features, staging only task-owned files; preserve unrelated user work.
- Record only consumer-facing breaking changes (major), new features (minor), and fixes (patch) in `CHANGELOG.md` under
  `## Unreleased`; move them to a version section only when cutting that version. Describe the impact on library
  consumers. Exclude internal maintenance, agent instructions, planning artifacts, and development workflow changes
  unless they change the library's public API or consumer-visible behavior.
- Current configs and source beat stale generated snapshots in `.claude/CLAUDE.md`, README, and planning history.

## Toolchain and verification

- `deno.json` is authoritative for `@applesauce/concord`: Deno-native TypeScript published directly to JSR. Do not
  introduce an npm/tsc build or `dist/`; root `package.json` is not the toolchain authority.
- Use `deno install` for the configured manual `nodeModulesDir`. Resolve dependency versions through `deno.json`; do not
  assume sibling checkout links exist. Keep external source imports bare and relative imports suffixed `.ts`.
- Library gates: `deno task check` (checks `src/`), `deno task lint`, `deno fmt --check`, and `deno task test`. Format
  only intended files with `deno fmt <paths>`; use `git diff --check` before committing.
- Focus tests with `deno task test src/helpers/__tests__/invite-bundle.test.ts`, optionally `--filter "text"`. Tests use
  `@std/testing`/`@std/expect`; keep op/resource sanitizers enabled.
- The test task grants only `--allow-read=src --allow-env=DEBUG,TERM`, with no network access. Fix leaks and unintended
  I/O rather than broadening permissions or disabling sanitizers.
- Examples are a separate Deno workspace: `deno task --cwd examples check`; root `deno task check` does not cover them.
  Start with `deno task dev`; preserve the scoped Vite permissions and native config loader in `examples/deno.json`.
- `docs/` is a VitePress workspace (`deno task docs:dev`, `deno task docs:build`). Update the matching guide or
  reference page when public API or behavior changes; the build fails on dead links.

## Layer boundaries and public surface

- `src/helpers/`: pure protocol codecs, key/permission math, and total folds; malformed events must not abort a fold.
  Keep client state and network I/O out. `src/operations/` composes rumor drafts; `src/factories/` builds unsigned
  rumors.
- `src/models/` folds RumorStores reactively. `src/client/client.ts` manages multiple communities;
  `src/client/community.ts` wires per-community sync/publish, not independent fold or authority logic.
- Public imports are the seven `deno.json` barrels: root, `/helpers`, `/operations`, `/factories`, `/casts`, `/models`,
  `/client`. No public deep wildcard imports. Update `src/__tests__/exports.test.ts` consciously when changing exports.
- Root `src/index.ts` exposes layer namespaces plus types/client/logger. Preserve its `helpers/register.ts` side effect
  (hidden-content encryption kinds 13302/13303) and cast getter registration in `src/casts/index.ts`.
- List getter types are explicit `ConcordCommunityListUser`/`ConcordInviteListUser` interfaces, not ambient
  augmentation.
- Exported signatures need explicit types and JSDoc for `isolatedDeclarations` and JSR slow-types compliance. For public
  API changes, also run `deno doc --lint` and `deno publish --dry-run`; never use `--allow-slow-types`.

## Protocol and release constraints

- Consult CORD specifications and the admin/invite guides before changing semantics: `expires_at` uses Unix seconds;
  grants require the strict target-rank rule. Check current `src/` paths when older docs mention `packages/concord`.
- Cite actual CORD sections in protocol code; `src/__tests__/cord-wire-fixtures.ts` supplies the citation guard
  registry.
- Verify relay-returned data before retaining it; filters are not proof. Authority requires permission bits and strict
  rank against the owner-rooted chain. Keep rumor signing at the seal/wrap boundary.
- Sync walks epochs sequentially with a hard per-epoch plane barrier; live subscriptions open only at the tip.
- Do not publish without user authorization. To cut a release, move `Unreleased` changes to a dated version section in
  `CHANGELOG.md`, bump the package version in `deno.json`, run the library gates, commit, and run `deno publish` (or
  `deno task publish`).
