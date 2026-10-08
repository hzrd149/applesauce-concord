# Requirements: Applesauce Concord

**Defined:** 2026-10-08
**Core Value:** Trustworthy, convergent authority and interoperable community key transitions.

## v1 Requirements

Milestone M1: Protocol review remediation. This planning label does not select a package release version.

### Fold resilience

- [ ] **FOLD-01**: Consumers can fold null, primitive, array, or malformed Role/Grant documents without exceptions or loss of otherwise valid state.
- [ ] **FOLD-02**: Consumers can fold malformed edition tags/content without exceptions; invalid inputs confer no authority.

### Current authority

- [ ] **AUTH-01**: Consumers retain a valid same-version edition when an unauthorized lower-ID competitor is present; authorized ties converge by rumor ID.
- [ ] **AUTH-02**: Consumers obtain the same owner-rooted roster for all delivery orders and valid delegation depths, with deterministic termination.
- [ ] **AUTH-03**: Consumers park non-owner authority actions until the exact Grant coordinate, version, and edition hash resolve.
- [ ] **AUTH-04**: Consumers enforce actions against current permission and strict target rank, so demoted actors cannot retain authority through old citations.
- [ ] **AUTH-05**: Consumers exclude banned authors from authoritative folds and exposed chat behavior without resurrecting their prior contributions.
- [ ] **AUTH-06**: Tracking consumers fail closed for unresolved edition-chain gaps while fresh joiners can bootstrap authorized compacted heads.

### Split control capabilities

- [ ] **KEYS-01**: New communities separate control_root-derived signing from community_root-derived read encryption.
- [ ] **KEYS-02**: Ordinary invite recipients can subscribe and decrypt using control_pk without receiving or deriving a control signing secret.
- [ ] **KEYS-03**: Staff devices persist their control_root and ordinary devices persist control_pk through community-list round trips.
- [ ] **KEYS-04**: Promoted staff receive an epoch-bound pairwise control_wrap and adopt its secret only when it derives to the held control_pk.
- [ ] **KEYS-05**: Client control sync and publishing use the proper separate coordinate/read key/signer and verify received wraps before retention.

### Key transitions

- [ ] **REKEY-01**: Members accept valid 104-byte base blobs and staff accept valid 136-byte base blobs, verifying scope, epoch, and staff signer/key agreement.
- [ ] **REKEY-02**: New refoundings emit compliant split base blobs and deliver control secrets only to current authorized staff recipients.
- [ ] **REKEY-03**: Consumers continue reading legacy control epochs and 72-byte legacy base blobs; the next new base rotation upgrades to split control keys.
- [ ] **REKEY-04**: Channel rotations retain the 72-byte scoped form and independent channel epochs.
- [ ] **REKEY-05**: Consumers converge on the winning root/control key pair and preserve the sequential epoch barrier and signature-preserving compaction.

### Consumer conformance

- [ ] **CONF-01**: Consumers have independent signed wire fixtures covering all six review findings and compliant/legacy peer key transitions.
- [ ] **CONF-02**: Public exports, explicit types/JSDoc, guides and changelog accurately describe the delivered behavior and compatibility boundaries.
- [ ] **CONF-03**: The library passes required Deno gates, examples checks and docs build, plus declaration/publication dry-run checks for public changes.

## v2 Requirements

- **PINS-01**: Consumers can curate and verify CORD-04 pin lists.
- **EXPIRE-01**: Consumers can send, refuse, hide, and purge disappearing messages under CORD-08.
- **MEDIA-01**: Consumers can use complete CORD-07 media session behavior.

## Out of Scope

| Feature | Reason |
|---------|--------|
| New app or npm build | Existing Deno library is the product |
| Real publication or upstream issue filing | Requires explicit user authorization |
| Full current-CORD conformance claim | Deferred pins/expiry/media remain outside M1 |

## Traceability

| Requirement | Phase | Status |
|-------------|-------|--------|
| FOLD-01 | Phase 1 | Pending |
| FOLD-02 | Phase 1 | Pending |
| AUTH-01 | Phase 2 | Pending |
| AUTH-02 | Phase 2 | Pending |
| AUTH-03 | Phase 2 | Pending |
| AUTH-04 | Phase 2 | Pending |
| AUTH-05 | Phase 2 | Pending |
| AUTH-06 | Phase 2 | Pending |
| KEYS-01 | Phase 3 | Pending |
| KEYS-02 | Phase 3 | Pending |
| KEYS-03 | Phase 3 | Pending |
| KEYS-04 | Phase 3 | Pending |
| KEYS-05 | Phase 3 | Pending |
| REKEY-01 | Phase 4 | Pending |
| REKEY-02 | Phase 4 | Pending |
| REKEY-03 | Phase 4 | Pending |
| REKEY-04 | Phase 4 | Pending |
| REKEY-05 | Phase 4 | Pending |
| CONF-01 | Phase 5 | Pending |
| CONF-02 | Phase 5 | Pending |
| CONF-03 | Phase 5 | Pending |

**Coverage:** 21 requirements; 21 mapped; 0 unmapped.

## Review Finding Coverage

| Finding | Requirements |
|---------|--------------|
| 1. Legacy control/rekey scheme | KEYS-01–05, REKEY-01–05 |
| 2. Unauthorized same-version suppression | AUTH-01 |
| 3. Four-pass order dependence | AUTH-02 |
| 4. Incomplete citations | AUTH-03–04 |
| 5. Malformed fold crashes | FOLD-01–02 |
| 6. Banned staff authority | AUTH-05 |

---
*Last updated: 2026-10-08 after initial definition*
