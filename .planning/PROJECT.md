# Applesauce Concord

## What This Is

`@applesauce/concord` is an existing Deno-native TypeScript library for encrypted Nostr communities, published directly to JSR. It provides protocol helpers, rumor operations and factories, casts, reactive models, and community clients. The first milestone addresses the six confirmed findings from the protocol implementation review.

## Core Value

Library consumers can trust community authority and key transitions to converge safely and interoperate with the pinned Concord protocol.

## Requirements

### Validated

- ✓ Seven public entrypoints and existing helpers/operations/factories/casts/models/client layering — existing implementation and export tests.
- ✓ Legacy stream envelopes, invites, community lists, and channel/root rotation machinery — existing implementation; not a claim of complete current-spec conformance.
- ✓ Deno library baseline — review ran 174 tests (678 steps), type checks, lint, and formatting successfully.

### Active

- [ ] Keep control folds total for malformed input.
- [ ] Resolve equal-version editions only after authority checks and converge independently of delivery order.
- [ ] Verify exact authority citations and remove banned authors' effects.
- [ ] Support separate control read/write keys through creation, invites, persistence, promotion, publishing, and sync.
- [ ] Read and write current base-rekey formats while preserving legacy history.
- [ ] Prove the reviewed behaviors with regression and independent wire fixtures; document consumer changes.

### Out of Scope

- Pin lists, disappearing messages, and full voice/video support — future milestones; additional coverage gaps were not among the six confirmed findings.
- A new application or toolchain rewrite — improve the existing library.
- Publishing a release or contacting upstream — requires explicit user authorization.

## Context

User confirmed: “the review above is the first milestone.” Milestone M1 is **Protocol review remediation**, not a promise to implement every current CORD feature. Package version remains 0.1.0; milestone numbering does not select a release version.

The review compared source against upstream commit `173e97041f0689c9c75e72d7489c5c1d6320478c`. Findings: legacy-only control signing/rekey formats; same-version unauthorized candidate suppression; four-pass roster truncation and order dependence; ignored citation version/hash; null role/grant crashes; banned staff editions still effective. See `research/REVIEW.md` for exact evidence. The upstream specification is evolving; use pinned section links and recheck changes before altering scope.

`UPSTREAM-NOTES.md` records the strict Grant target-rank reading and Unix-seconds invite expiry. Preserve those decisions. Source and `deno.json` are authoritative over stale generated documentation. Existing user documentation changes must be preserved; later phase documentation updates must integrate them.

## Constraints

- **Toolchain:** Deno-native TypeScript and JSR; bare external imports and `.ts` relative imports; no npm build or `dist/`.
- **Architecture:** Pure codecs/folds in helpers, reactive folds in models, orchestration in clients; authority must not be duplicated in community orchestration.
- **Compatibility:** Read legacy control epochs and 72-byte base blobs; new writes/rotations follow the split scheme. Never infer a control signer secret from member access keys.
- **Security:** Verify relay data before retention, enforce permission and strict target-rank rules, preserve signed seal bytes, and retain sequential epoch barriers.
- **Verification:** Existing Deno gates; test permissions and sanitizers unchanged. Public API changes additionally need export checks, documentation lint, and publish dry run.
- **Change tracking:** Task-owned atomic commits; consumer-facing changelog entries only; no release publication.

## Key Decisions

| Decision | Rationale | Outcome |
|----------|-----------|---------|
| M1 contains the six confirmed review issues | User selected the review as the first milestone | Accepted |
| Pin protocol revision 173e970 | Requirements must be reproducible against evolving upstream | Accepted |
| Preserve legacy reads; emit compliant new epochs | CORD explicitly retains legacy history but requires split upgrades | Pending implementation |
| Defer pins, disappearing messages, voice/video expansion | Keep remediation distinct from full protocol coverage | Accepted |
| Automatic workflow, coarse phases, sequential execution, inherited model | User invoked --auto; repository has shared sensitive protocol state | Automatic defaults |

## Evolution

At each phase transition, move verified requirements to Validated, record decisions, and review scope and project accuracy. At milestone close, review the core value, deferred work, and current context. Completion requires implemented, verified, committed changes; initialization alone validates no remediation requirement.

---
*Last updated: 2026-10-08 after initialization*
