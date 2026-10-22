# Temporary performance improvement plan

Audit date: 2026-10-22. Implement the three high-priority items first; keep protocol validation, authority resolution, and epoch barriers intact. Preserve unrelated work, including the existing deno.lock modification.

## High priority

1. Cache archived base and public-channel key derivations across repeated deriveConcordKeys calls. Cover retained roots, changed channel sets, split control coordinates, and non-enumerable cache behavior. Benchmark warm derivation with 10 public channels and 0/1/5 retained roots (audit baseline: 0.010/23.855/116.741 ms).
2. Eliminate redundant receive verification/decryption without trusting mutable event IDs or SDK verification symbols. Cover changed wire bytes, canonical store substitution, alternate plane keys, and malformed envelopes. Audit baseline: one decode 1.897 ms; live receive crypto sequence 4.701 ms.
3. Replace observed-author full-history rescans with incremental updates that support removals, replacement, asynchronous stores, and subscription teardown. Reuse guestbook decoding and avoid redundant community state notifications when membership is unchanged; retain current authority refolding on control changes.

## Follow-up priorities

4. Reduce live-subscription history replay with overlapping cursors and reconnect catch-up; validate relay timestamp semantics before changing filters.
5. Index control editions/grants and avoid repeated parsing/hash work without caching authority verdicts.
6. Coalesce equivalent scope-wide rotation refreshes across incomplete candidates.
7. Reduce sync batch materialization and batch database writes within each epoch barrier.
8. Consider bounded attachment-upload concurrency with stable ordering and progress reporting.

## Verification and delivery

- Add targeted behavioral/performance regression tests for each high-priority change.
- Run deno task check, deno task lint, deno fmt --check, deno task test, and git diff --check; run public API checks if signatures change.
- Update consumer documentation and Unreleased patch notes for visible improvements.
- Commit significant completed changes, staging only task-owned files.
- Known audit limitations: examples workspace missing; full test suite previously blocked by missing src/__tests__/log-format.ts.

## Implementation progress

- Archived derivations implemented and regression-tested; warm 10-channel derivation measured 0.023 ms with one held root and 0.022 ms with five held roots.
- Operation-scoped receive reuse implemented with exact wire/plane matching, bounded retention, private cached evidence, and mutation/signature-count regressions; local comparison measured 5.462 ms before and 2.758 ms after.
- Incremental observation implemented with replacement/removal handling, claims cleanup, async initialization buffering, and a mixed-event oracle test; community folding reuses decoded guestbook inputs and skips unchanged membership notifications on newer activity.
- Focused community/private-channel/model/receive integration run passed 21 tests and 91 steps; lint, formatting, production entrypoint type-check and documentation build passed.
- Root check and full test discovery remain blocked by existing missing log-format.ts imports; the broader run excluding those three affected files passed 166 tests and 583 steps with normal permissions and sanitizers.
