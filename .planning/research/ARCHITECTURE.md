# Architecture Research

## Existing boundaries

- src/helpers: pure runtime decoders, key derivation, edition/citation resolution, permissions, and total folds.
- src/operations and src/factories: unsigned rumor composition. Sign only at seal/wrap boundaries.
- src/models: reactive folds over RumorStores; preserve historical input needed for citations and chains.
- src/client: sync/publish/key-lifecycle orchestration; consume helpers and models for authority verdicts.
- src/casts and src/types: explicit consumer surfaces and encrypted membership/list representation.

## Required flow

Untrusted wrap → verified stream/seal and bound rumor → validated document/citation → owner-rooted current state → permission/rank verdict → reactive consumer view or parked action. Authority filtering precedes same-version tie elimination. Banned contributions must not survive in current authoritative state or exposed rendering.

Split control flow: community_root supplies only read conversation key; control_pk supplies subscription/signature coordinate; optional control_root supplies staff signer. Promotion delivers epoch plus control_root pairwise and adoption checks the derived pk. Invitation/list codecs must keep staff secrets out of public join bundles while retaining them on staff devices. Current root rekeys carry new root and control_pk, plus control_root only for staff. Compaction preserves seal bytes and publishes with the winner's control signer after confirmed base rotation.

## Build order

First make malformed inputs harmless. Then establish deterministic authority/citation/ban resolution. Then implement complete split key lifecycle across API/codec/client. Then rotate into split epochs and follow compliant peers while retaining historical reads. Finish with independent signed fixtures and consumer documentation/API gates. Each phase delivers behavior through the existing exposed API; do not build disconnected technical layers.

## Open questions for phase research

Roster revocation/cyclic dependency termination and banlist authority feedback must be proven, not replaced by another arbitrary pass count. Tracking-client gap enforcement differs from fresh-joiner compaction bootstrap. Pending citation retention must not make arbitrary unsynced inputs appear enforced. Find a safe explicit legacy marker from wire material rather than guessing from decrypted data. Preserve paused/removed sync outcomes and stream-auth scope separation.

## Sources

[CORD-04 §§1–5](https://github.com/concord-protocol/concord/blob/173e97041f0689c9c75e72d7489c5c1d6320478c/04.md), [CORD-02 §§5,8](https://github.com/concord-protocol/concord/blob/173e97041f0689c9c75e72d7489c5c1d6320478c/02.md), [CORD-06 §§1–3](https://github.com/concord-protocol/concord/blob/173e97041f0689c9c75e72d7489c5c1d6320478c/06.md), src/helpers/control.ts, src/helpers/keys.ts, src/helpers/rekey.ts, src/models/control.ts, src/client/sync.ts, src/client/community.ts.
