# Event kinds

Every Concord event kind this library exports as a constant, with where it travels on the wire. All constants come from
`@applesauce/concord/helpers`.

## Kind constants

| Constant                   | Kind  | Where it lives                                                                     | CORD section     |
| -------------------------- | ----- | ---------------------------------------------------------------------------------- | ---------------- |
| `GIFT_WRAP_KIND`           | 1059  | Outer durable wrap, signed by a plane's derived stream key                         | CORD-01          |
| `EPHEMERAL_GIFT_WRAP_KIND` | 21059 | Outer ephemeral wrap (relays do not store it); live subscriptions only             | CORD-01          |
| `ENCRYPTED_SEAL_KIND`      | 20013 | Seal inside a wrap; rumor NIP-44-encrypted under the plane `convKey`               | CORD-01          |
| `PLAINTEXT_SEAL_KIND`      | 20014 | Seal inside a wrap; rumor JSON verbatim, so it survives a re-wrap (compaction)     | CORD-01, CORD-06 |
| `EDIT_KIND`                | 3302  | Rumor, Chat Plane (message edit)                                                   | CORD-03 §3       |
| `REKEY_KIND`               | 3303  | Rumor at a rekey address (base or channel), chunked blobs                          | CORD-06 §1       |
| `JOIN_LEAVE_KIND`          | 3306  | Rumor, Guestbook Plane (self-signed join/leave)                                    | CORD-02 §5       |
| `CONTROL_KIND`             | 3308  | Rumor, Control Plane edition (sub-kinded by `vsk`); also the dissolution tombstone | CORD-04          |
| `KICK_KIND`                | 3309  | Rumor, Guestbook Plane (authorized kick)                                           | CORD-02 §5       |
| `WEBXDC_KIND`              | 3310  | Rumor, Chat Plane (webxdc application message)                                     | CORD-03          |
| `SNAPSHOT_KIND`            | 3312  | Rumor, Guestbook Plane (refounder memberlist snapshot, chunked)                    | CORD-02 §5       |
| `DIRECT_INVITE_KIND`       | 3313  | Rumor inside a standard NIP-59 gift wrap (seal kind 13), person to person          | CORD-05 §6       |
| `TYPING_KIND`              | 23311 | Rumor, Chat Plane, ephemeral (typing indicator)                                    | CORD-03          |
| `VOICE_PRESENCE_KIND`      | 23313 | Rumor, Chat Plane, ephemeral (voice channel presence)                              | CORD-07 §4       |
| `COMMUNITY_LIST_KIND`      | 13302 | Outside the wrap: user's replaceable, self-encrypted Community List                | CORD-02 §8       |
| `INVITE_LIST_KIND`         | 13303 | Outside the wrap: user's replaceable, self-encrypted Invite List                   | CORD-05 §4       |
| `INVITE_BUNDLE_KIND`       | 33301 | Outside the wrap: addressable invite bundle, authored by a throwaway `link_signer` | CORD-05 §1       |

Notes:

- `TYPING_KIND`, `VOICE_PRESENCE_KIND` and `WEBXDC_KIND` are exported as constants only. The client has no send or read
  API for them. Voice key derivation is in [helpers](./helpers#keys-and-derivation) (`voiceKeysFor`, `voiceGroupKey`,
  `voiceMediaKey`, `voiceSenderKey`).
- `ConcordObservedAuthorsModel` ignores ephemeral kinds (20000-29999), so typing or voice traffic never counts as
  membership activity.
- `DIRECT_INVITE_INDEX` is the string `"3313"`, used as the outer wrap's `["k", "3313"]` index tag.
  `directInviteFilter(pubkey)` builds `{ kinds: [1059], "#p": [pubkey], "#k": ["3313"] }`.
- `BACKFILL_KINDS` is `[1059]`. Backfill queries request only durable wraps. Live subscriptions request both 1059 and
  21059.
- The current upstream CORD-02 Appendix B marks 13302 as retired in favor of an addressable Community List fragment
  (kind 33302). This library still implements the single replaceable 13302 document.

## Standard kinds inside the Chat Plane

Chat rumors use ordinary Nostr kinds wrapped in the Concord envelope and bound to a channel with `["channel", id]`,
`["epoch", n]` and `["ms", remainder]` tags (see `bindToChannel` in [operations](./operations-factories)). The client
builds them with applesauce-common factories:

| Kind | Use                         |
| ---- | --------------------------- |
| 9    | Chat message                |
| 7    | Reaction                    |
| 5    | Deletion request            |
| 11   | Forum thread                |
| 1111 | Comment / threaded reply    |
| 3302 | Edit (Concord, `EDIT_KIND`) |

## Seals per plane

| Plane                   | Wrap address (`wrap.pubkey`)                    | Seal              |
| ----------------------- | ----------------------------------------------- | ----------------- |
| Control                 | `keys.control.pk`                               | plaintext (20014) |
| Dissolved               | `keys.dissolved.pk`                             | plaintext (20014) |
| Guestbook               | `keys.guestbook.pk`                             | encrypted (20013) |
| Channel (chat)          | `keys.channels.get(id).pk`                      | encrypted (20013) |
| Rekey (base or channel) | `keys.nextBaseRekey.key.pk`, channel rekey keys | encrypted (20013) |

Control editions use plaintext seals so a Refounding can re-wrap the signed edition into the next epoch (`rewrapSeal`).

## Control Plane `vsk` values

Every control edition is kind 3308. The `vsk` tag says which entity it versions. `VSK` is exported from the root
`@applesauce/concord`.

| `VSK` key         | Value | Entity                                                               |
| ----------------- | ----- | -------------------------------------------------------------------- |
| `METADATA`        | 0     | Community metadata (`eid` = `community_id`)                          |
| `ROLE`            | 1     | Role (`eid` = `role_id`)                                             |
| `CHANNEL`         | 2     | Channel (`eid` = `channel_id`)                                       |
| `GRANT`           | 3     | A member's role grant (`eid` = `grantLocator(community_id, member)`) |
| `BANLIST`         | 4     | Banlist (`eid` = `banlistLocator(community_id)`)                     |
| `INVITE_REGISTRY` | 8     | A creator's invite-link registry (`eid` = `inviteLinksLocator(...)`) |
| `DISSOLVED`       | 10    | Dissolution tombstone, published at the dissolved address            |

The gaps are reserved upstream. Do not renumber.

## Invite bundle `vsk` values

| Constant                    | Value | Meaning                                                           |
| --------------------------- | ----- | ----------------------------------------------------------------- |
| `INVITE_BUNDLE_VSK_LIVE`    | 6     | Live, joinable bundle (an absent `vsk` also reads as live)        |
| `INVITE_BUNDLE_VSK_REVOKED` | 9     | Revocation tombstone (an unparseable `vsk` also reads as revoked) |

See [the concepts guide](../guide/concepts) for how planes, epochs and stream keys fit together.
