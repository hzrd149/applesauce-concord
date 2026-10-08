# Roadmap: Applesauce Concord

## Overview

M1 — **Protocol review remediation** — closes the six confirmed issues from research/REVIEW.md against CORD revision 173e970. Each phase delivers observable library behavior through existing entrypoints. Package release version is decided separately; no full-current-CORD coverage claim is implied.

## Milestones

- [ ] **M1: Protocol review remediation** — Phases 1–5

## Phases

- [ ] **Phase 1: Resilient Control Folds** — Malformed control documents and edition fields cannot crash consumers or confer authority.
- [ ] **Phase 2: Deterministic Current Authority** — Every consumer converges on owner-rooted current authority and honors only synchronized, non-banned actions.
- [ ] **Phase 3: Split Control Lifecycle** — Members read control traffic while only staff receive control signing capabilities across creation, joining, promotion and devices.
- [ ] **Phase 4: Compatible Key Transitions** — Consumers follow compliant peer rotations and upgrade legacy communities without losing readable history.
- [ ] **Phase 5: Interoperability and Consumer Validation** — The reviewed behaviors are proven across exposed APIs and accurately documented for library consumers.

## Phase Details

### Phase 1: Resilient Control Folds
**Goal:** Malformed control documents and edition fields cannot crash consumers or confer authority.
**Mode:** mvp
**Depends on:** Nothing (first phase)
**Requirements:** FOLD-01, FOLD-02
**Canonical refs:** .planning/research/REVIEW.md, .planning/research/ARCHITECTURE.md, AGENTS.md, UPSTREAM-NOTES.md
**Success Criteria:**
1. A malformed Role or Grant alongside valid genesis input is skipped without an exception; valid metadata and channels remain available.
2. Null, primitives, arrays, missing fields, malformed tags and extreme versions are covered by focused regressions.
3. The public fold signature and existing valid-input behavior remain usable through the helper/model entrypoints.
**Plans:** TBD


### Phase 2: Deterministic Current Authority
**Goal:** Every consumer converges on owner-rooted current authority and honors only synchronized, non-banned actions.
**Mode:** mvp
**Depends on:** Phase 1
**Requirements:** AUTH-01, AUTH-02, AUTH-03, AUTH-04, AUTH-05, AUTH-06
**Canonical refs:** .planning/research/REVIEW.md, .planning/research/ARCHITECTURE.md, AGENTS.md, UPSTREAM-NOTES.md
**Success Criteria:**
1. Unauthorized same-version candidates cannot erase authorized state, and authorized ties resolve consistently.
2. Deep delegations and shuffled deliveries converge, including revocation and cycle cases.
3. Missing or mismatched exact vac pins remain parked; later matching history unblocks only actors still authorized.
4. Banned actors cannot affect authoritative state or exposed chat behavior.
5. Tracking-client gaps fail closed while fresh-joiner compaction bootstrap stays usable.
**Plans:** TBD


### Phase 3: Split Control Lifecycle
**Goal:** Members read control traffic while only staff receive control signing capabilities across creation, joining, promotion and devices.
**Mode:** mvp
**Depends on:** Phase 2
**Requirements:** KEYS-01, KEYS-02, KEYS-03, KEYS-04, KEYS-05
**Canonical refs:** .planning/research/REVIEW.md, .planning/research/ARCHITECTURE.md, AGENTS.md, UPSTREAM-NOTES.md
**Success Criteria:**
1. New community control wraps use a control_root signer and community_root read key.
2. An ordinary invite recipient reads control state using control_pk but has no control signing secret.
3. Staff/community list round trips retain only the capabilities their holder possesses.
4. Promotion control_wrap adoption is epoch-bound and rejects a signer-pubkey mismatch.
5. Sync and publish use correct split coordinates and verify received wraps before retention.
**Plans:** TBD


### Phase 4: Compatible Key Transitions
**Goal:** Consumers follow compliant peer rotations and upgrade legacy communities without losing readable history.
**Mode:** mvp
**Depends on:** Phase 3
**Requirements:** REKEY-01, REKEY-02, REKEY-03, REKEY-04, REKEY-05
**Canonical refs:** .planning/research/REVIEW.md, .planning/research/ARCHITECTURE.md, AGENTS.md, UPSTREAM-NOTES.md
**Success Criteria:**
1. Literal 104-byte member and 136-byte staff base blobs are accepted only with valid scope/epoch and signer-key agreement.
2. New refoundings deliver staff-only secrets to authorized staff and emit no new legacy-only base blobs.
3. Legacy control epochs and 72-byte historical base blobs remain readable and upgrade on the next new refounding.
4. Channel rotations keep the 72-byte format and their independent epoch.
5. Winning root/control pairs remain together; epoch barriers and verbatim compaction signatures survive competing rotations.
**Plans:** TBD


### Phase 5: Interoperability and Consumer Validation
**Goal:** The reviewed behaviors are proven across exposed APIs and accurately documented for library consumers.
**Mode:** mvp
**Depends on:** Phase 4
**Requirements:** CONF-01, CONF-02, CONF-03
**Canonical refs:** .planning/research/REVIEW.md, .planning/research/ARCHITECTURE.md, AGENTS.md, UPSTREAM-NOTES.md
**Success Criteria:**
1. Independent signed wire fixtures demonstrate all six remediations across helpers/models/client.
2. Consumer guides, export tests, explicit public types and changelog match delivered behavior and deferred coverage.
3. Library check/lint/fmt/test, examples check, docs build, and applicable deno doc lint/publish dry run pass.
4. No package release is published as part of milestone verification.
**Plans:** TBD


## Progress

| Phase | Plans Complete | Status | Completed |
|-------|----------------|--------|-----------|
| 1. Resilient Control Folds | 0/TBD | Not started | - |
| 2. Deterministic Current Authority | 0/TBD | Not started | - |
| 3. Split Control Lifecycle | 0/TBD | Not started | - |
| 4. Compatible Key Transitions | 0/TBD | Not started | - |
| 5. Interoperability and Consumer Validation | 0/TBD | Not started | - |

**Coverage:** All 21 M1 requirements map to exactly one phase.
