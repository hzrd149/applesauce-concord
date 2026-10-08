---
status: issues_found
review_date: 2026-10-08
scope: existing library protocol implementation
upstream_revision: 173e97041f0689c9c75e72d7489c5c1d6320478c
findings:
  critical: 0
  warning: 6
  info: 0
  total: 6
---

# Protocol implementation review — M1 input

The user adopted this review as milestone one. High-priority findings are individually testable; broad protocol completeness is deferred.

1. **Legacy-only control plane and base rotations.** `src/helpers/keys.ts:159` derives signer/read key together from community_root; `src/helpers/rekey.ts:59` rejects every width except 72. CORD-02 §5 requires a control_root signer separate from the read key; CORD-06 §1 defines 104/136-byte member/staff base blobs. Current compliant peers cannot be followed.
2. **Authority after same-version elimination.** `src/helpers/control.ts:86` keeps only the lowest rumor id before authority filtering. A rogue same-version lower-id metadata candidate caused valid metadata to become undefined. CORD-04 §1 requires authority before id ties.
3. **Roster order dependence.** `src/helpers/control.ts:302` permits only four passes. Seven ordered delegations produced seven Grants; reversing the same inputs produced four. CORD-04 §1/§2 require owner-rooted convergence.
4. **Incomplete citation verification.** `src/helpers/permissions.ts:110` checks the Grant coordinate and present permission, ignoring version/hash. A fabricated version 999999 and zero hash returned true. Control editions ignore vac entirely. CORD-04 §5 requires exact hash/version synchronization before enforcement.
5. **Non-total malformed folds.** `src/helpers/control.ts:316,353` accesses role/grant JSON null outside parsing catches. Both probes threw TypeError. Malformed events must be skipped, never abort the fold.
6. **Banned staff authority survives.** Banlist is folded after other entities without excluding their authors. A banned staff member's metadata remained current in the probe. CORD-04 §4 drops every event from a banned author, including authority actions.

## Baseline and evidence

Review baseline: `deno task test` passed 174 tests / 678 steps; `deno task check`, `deno task lint`, `deno fmt --check`, and `git diff --check` passed. These checks did not cover the confirmed failures. Targeted probes exercised pure helpers with synthetic DecodedEvents, matching existing fold tests; signed end-to-end fixtures are required before milestone completion. Temporary probe files under /tmp are not durable project dependencies.

## Deferred coverage gaps

Pin lists (CORD-04 §7), disappearing messages (CORD-08), and complete voice/video (CORD-07) are deferred. Staff promotion control_wrap delivery is included in finding 1's split-key lifecycle.

## Sources

- [CORD-02 §5](https://github.com/concord-protocol/concord/blob/173e97041f0689c9c75e72d7489c5c1d6320478c/02.md)
- [CORD-04 §§1–5](https://github.com/concord-protocol/concord/blob/173e97041f0689c9c75e72d7489c5c1d6320478c/04.md)
- [CORD-06 §§1–3](https://github.com/concord-protocol/concord/blob/173e97041f0689c9c75e72d7489c5c1d6320478c/06.md)
