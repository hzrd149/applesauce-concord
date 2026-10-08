# Upstream Notes

Open spec ambiguities in [concord-protocol/concord](https://github.com/concord-protocol/concord) that affect
`@applesauce/concord`. Each entry records the conflicting spec text, the reading this package implements, and the
clarification we would like upstream. None of these have been filed as GitHub issues yet.

## CORD-04 §2 vs §3: does a Grant's target-rank rule apply to revokes and demotions?

**The ambiguity:**

- CORD-04 §2 states the Grant rule only in terms of the roles handed out: the actor must **outrank every Role it hands
  out**. For a revoke (a Grant with empty `role_ids`) this check is vacuously true, so read alone, §2 lets any
  `MANAGE_ROLES` holder revoke or demote a more senior member.
- CORD-04 §3 states the general rule for authority actions: the actor must hold the required permission bit **and
  strictly outrank its target**. §5's "Authorizing an Action" procedure repeats this, and §1 says every authority action
  is a Control Plane edition, which includes Grants.
- The two readings disagree when a Grant revokes or demotes a senior member. Under §2 alone, a junior `MANAGE_ROLES`
  holder can strip every admin above them; only the owner is protected, by position 0. Under §3/§5, the revoke is
  rejected unless the actor strictly outranks the target's current standing.

**What this package implements:** the strict reading. A Grant that targets another member folds only when the signer
strictly outranks that member's current standing. This check is in addition to the §2 rule that the signer outranks
every role handed out. Two cases skip the target-rank check because the target has no senior standing to protect:

- self-targeting Grants, such as a member leaving by revoking their own role
- Grants to a member who has never been granted a role

See the Grant fold in `src/helpers/control.ts` and its tests in `src/helpers/__tests__/control.test.ts`.

**Request:** make §2 cross-reference the §3/§5 target-rank rule for Grants so that revokes and demotions are covered
explicitly.

## CORD-05 §1 vs §4: is `expires_at` in Unix milliseconds or seconds?

**The ambiguity:**

- CORD-05 §1 annotates the `CommunityInvite` bundle field as
  `expires_at, // optional, unix ms: past it, the preview still renders, joining refuses`.
- CORD-05 §4's Invite List (kind 13303) example uses `"expires_at": 1722400000`. That is a 10-digit value: in seconds it
  is a 2024 date, matching the adjacent `created_at`; in milliseconds it falls in January 1970. §4 does not state the
  unit anywhere else.
- Elsewhere the spec writes millisecond fields at full magnitude with an explicit comment, for example CORD-02 §8's
  `"added_at": 1719800000000, // ms`. §4's `expires_at` does not follow that convention.
- The readings differ by a factor of 1000, so peers that pick different units cannot interoperate on invite expiry.
- It is also unclear whether the bundle-level `expires_at` (§1, kind 33301) and the Invite List entry `expires_at` (§4,
  kind 13303) are meant to be the same field. CORD-02 §8 says link fields ("expiry and attribution") are never copied
  into Community List join material, which suggests the two could have independent lifecycles.

**What this package implements:** Unix **seconds** everywhere `expires_at` is written or compared. This follows §4's
example magnitude. Affected code: `src/types.ts`, `src/helpers/invite-bundle.ts`, `src/client/invite-manager.ts`,
`src/client/community.ts`, the join-time expiry check in `src/client/client.ts`, and `expired()` in
`src/casts/direct-invite.ts`. The `expires_at` round-trip test in `src/helpers/__tests__/invite-bundle.test.ts` covers
this behavior.

**Request:** resolve the conflict between §1 and §4. Either:

- change §1's annotation to "unix seconds" if the two `expires_at` fields are the same field, or
- state in both §1 and §4 that the bundle and Invite List `expires_at` fields are distinct and give the unit of each.
