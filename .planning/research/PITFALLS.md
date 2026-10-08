# Pitfalls Research

| Pitfall | Warning sign | Prevention | Phase |
|---|---|---|---|
| JSON.parse treated as shape validation | null/primitives reach property access | Decode unknown; guard objects and required fields before use | 1 |
| ID winner before authority | Rogue same-version edition hides owner state | Keep candidates until authority settled | 2 |
| Hard-coded fixed-point passes | Reversed delegation input loses staff | Convergent owner-rooted resolution with deterministic termination proof | 2 |
| Citation checked only by coordinate | Arbitrary version/hash honored | Resolve exact eid/version/hash; park unresolved input; apply current standing | 2 |
| Banlist folded as display metadata | Banned staff still edits state | Exclude banned authority contributions and provide consumer suppression path | 2 |
| Split type fields added without lifecycle wiring | New member still derives signer or staff loses write access | Cover invites, lists, promotion, publishing, verification, and persistence | 3 |
| Base/channel blob formats conflated | Current 104/136-byte blob rejected or emitted as 72 | Scope-aware width codec, staff pk verification, legacy-read-only branch | 4 |
| Serializer tests itself | Round trips pass while peers cannot decode | Literal independently derived signed wire fixtures | 5 |
| Broad conformance claim | Pins/expiry/media absent but README says current CORD complete | State exact scope and deferred protocol coverage | 5 |

Do not broaden test permissions or disable sanitizers to fix failures. Preserve unknown metadata on legitimate edits. Preserve exact seal bytes on rewrap. Use current-authority verdicts after citation synchronization, never historical-authority admission.

Sources: [CORD-04 §§1–5](https://github.com/concord-protocol/concord/blob/173e97041f0689c9c75e72d7489c5c1d6320478c/04.md), [CORD-02 §5](https://github.com/concord-protocol/concord/blob/173e97041f0689c9c75e72d7489c5c1d6320478c/02.md), [CORD-06 §§1–3](https://github.com/concord-protocol/concord/blob/173e97041f0689c9c75e72d7489c5c1d6320478c/06.md), AGENTS.md, UPSTREAM-NOTES.md, research/REVIEW.md. Confidence high for reproduced paths and protocol requirements; algorithmic choices remain phase research decisions.
