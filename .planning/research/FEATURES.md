# Feature Research

## M1 table stakes

| Capability | Complexity | Dependency |
|---|---|---|
| Total malformed-input control folds | Low/medium | Runtime schema checks |
| Authorized same-version winners and delivery-order convergence | High | Total parsing, owner-rooted roster |
| Exact vac pins and current-authority verdict | High | Version history, convergent fold |
| Ban suppression for authority and exposed content | High | Stable ban/roster policy, reactive views |
| Separate control read/write capability | High | Explicit key types, legacy discriminator |
| Member-safe invites and staff promotion delivery | High | Split capability codecs |
| 104/136-byte base rotations, 72-byte channel/legacy reads | High | Split lifecycle and exact authority |
| Cross-layer regression fixtures and consumer docs | Medium | All remediation behaviors |

## Deferred

Pins, disappearing messages, and full media sessions are defined upstream but were identified as coverage gaps rather than the six confirmed issues. They belong to later milestones. Staff promotion control_wrap is part of split-key remediation, not a separate optional feature.

## Anti-features

Do not grandfather demoted authority through historical vac; do not treat possession of control_root as authority; do not mint new legacy-only base rotations; do not silently accept malformed blob widths; do not add public wildcard deep imports.

## Sources and confidence

High confidence: [CORD-02 §§2,5,7,8](https://github.com/concord-protocol/concord/blob/173e97041f0689c9c75e72d7489c5c1d6320478c/02.md), [CORD-04 §§1–5](https://github.com/concord-protocol/concord/blob/173e97041f0689c9c75e72d7489c5c1d6320478c/04.md), [CORD-06 §§1–3](https://github.com/concord-protocol/concord/blob/173e97041f0689c9c75e72d7489c5c1d6320478c/06.md), local research/REVIEW.md and UPSTREAM-NOTES.md. All current upstream features are not automatically M1 scope: user selected the review as milestone one.
