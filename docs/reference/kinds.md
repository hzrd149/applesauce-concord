# Event kinds

Every Concord event kind this library exports as a constant, with where it travels on the wire. All constants come from
`@applesauce/concord/helpers`.

This is the library's supported kind surface, pinned to CORD revision `f84d55523593688c70c1b1a1b765992103157f1b`.

## Kind constants

- **1059** `GIFT_WRAP_KIND`: outer durable wrap, signed by a plane's derived stream key. CORD-01.
- **21059** `EPHEMERAL_GIFT_WRAP_KIND`: outer ephemeral wrap (relays do not store it); live subscriptions only. CORD-01.
- **20013** `ENCRYPTED_SEAL_KIND`: seal inside a wrap; rumor NIP-44-encrypted under the plane `convKey`. CORD-01.
- **20014** `PLAINTEXT_SEAL_KIND`: seal inside a wrap; rumor JSON verbatim, so it survives a re-wrap (compaction).
  CORD-01, CORD-06.
- **3302** `EDIT_KIND`: rumor, Chat Plane (message edit). CORD-03 §3.
- **3303** `REKEY_KIND`: rumor at a rekey address (base or channel), chunked blobs. CORD-06 §1.
- **3306** `JOIN_LEAVE_KIND`: rumor, Guestbook Plane (self-signed join/leave). CORD-02 §5.
- **3308** `CONTROL_KIND`: rumor, Control Plane edition (sub-kinded by `vsk`); also the dissolution tombstone. CORD-04.
- **3309** `KICK_KIND`: rumor, Guestbook Plane (authorized kick). CORD-02 §5.
- **3310** `WEBXDC_KIND`: rumor, Chat Plane (webxdc application message). CORD-03.
- **3312** `SNAPSHOT_KIND`: rumor, Guestbook Plane (refounder memberlist snapshot, chunked). CORD-02 §5.
- **3313** `DIRECT_INVITE_KIND`: rumor inside a standard NIP-59 gift wrap (seal kind 13), person to person. CORD-05 §6,
  CORD-02 Appendix B.
- **23311** `TYPING_KIND`: rumor, Chat Plane, ephemeral (typing indicator). CORD-03.
- **23313** `VOICE_PRESENCE_KIND`: rumor, Chat Plane, ephemeral (voice channel presence). CORD-07 §4.
- **13302** `COMMUNITY_LIST_KIND`: retired self-encrypted Community List; accepted for migration reads. CORD-02 §8.
- **33302** `COMMUNITY_LIST_FRAGMENT_KIND`: self-encrypted addressable membership fragment, indexed by decimal `d`.
  CORD-02 §8.
- **1740** `TIMER_NOTICE_KIND`: permanent Chat timer notice, displayed only with current metadata authority. CORD-08 §4.
- **13303** `INVITE_LIST_KIND`: outside the wrap; the user's replaceable, self-encrypted Invite List. CORD-05 §4.
- **33301** `INVITE_BUNDLE_KIND`: outside the wrap; addressable invite bundle, authored by a throwaway `link_signer`.
  CORD-05 §1.

Notes:

- `TYPING_KIND`, `VOICE_PRESENCE_KIND` and `WEBXDC_KIND` have no typed API. Send them with `sendEvent` (presence and
  typing with `{ ephemeral: true }`) and read received rumors from the channel store. Voice key derivation is in
  [helpers](./helpers#keys-and-derivation) (`voiceKeysFor`, `voiceGroupKey`, `voiceMediaKey`, `voiceSenderKey`); see
  [Audio and video](../guide/audio-video) for what the library does and does not provide.
- `ConcordObservedAuthorsModel` ignores ephemeral kinds (20000-29999), so typing or voice traffic never counts as
  membership activity.
- `DIRECT_INVITE_INDEX` is the string `"3313"`, used as the outer wrap's `["k", "3313"]` index tag.
  `directInviteFilter(pubkey)` builds `{ kinds: [1059], "#p": [pubkey], "#k": ["3313"] }`.
- `BACKFILL_KINDS` is `[1059]`. Backfill queries request only durable wraps. Live subscriptions request both 1059 and
  21059.
- The current upstream CORD-02 Appendix B marks 13302 as retired in favor of an addressable Community List fragment
  (kind 33302). The client reads legacy 13302 documents and writes addressable 33302 fragments.

## Standard kinds inside the Chat Plane

Chat rumors use ordinary Nostr kinds wrapped in the Concord envelope and bound to a channel with `["channel", id]`,
`["epoch", n]` and `["ms", remainder]` tags (see `bindToChannel` in [operations](./operations-factories)). The client
builds them with applesauce-common factories:

- **9**: chat message; with a `subject` tag (at most 256 UTF-8 bytes) it is a titled forum post (CORD-03 §3)
- **7**: reaction
- **5**: deletion request
- **11**: legacy forum thread root (read-only; older clients sent it and this library no longer does)
- **1111**: comment / threaded reply
- **3302**: edit (Concord, `EDIT_KIND`)

## Seals per plane

- **Control**: wrap address `keys.control.pk`, plaintext seal (20014).
- **Dissolved**: wrap address `keys.dissolved.pk`, plaintext seal (20014).
- **Guestbook**: wrap address `keys.guestbook.pk`, encrypted seal (20013).
- **Channel (chat)**: wrap address `keys.channels.get(id).pk`, encrypted seal (20013).
- **Rekey (base or channel)**: wrap address `keys.nextBaseRekey.key.pk` (`baseRekeyGroupKey`) or a channel's `nextRekey`
  entries from `deriveChannelKeys` (`channelRekeyGroupKey`), encrypted seal (20013).

The wrap address is the wrap's `wrap.pubkey`. Control editions use plaintext seals so a Refounding can re-wrap the
signed edition into the next epoch (`rewrapSeal`).

For split epochs, `control_pk` supplies that read coordinate while only holders of `control_root` can derive its wrap
signer. Fresh base rekeys deliver the split 104/136-byte forms; the 72-byte legacy base form is retained for historical
reads and authentic saved retries. Independent private-channel rekeys still use 72-byte scoped records. Rumor drafts
remain unsigned until the author's seal and the stream wrap are built; a retry preserves both signed envelopes.

## Control Plane `vsk` values

Every control edition is kind 3308. The `vsk` tag says which entity it versions. `VSK` is exported from the root
`@applesauce/concord`.

- **0** `METADATA`: community metadata (`eid` = `community_id`).
- **1** `ROLE`: role (`eid` = `role_id`).
- **2** `CHANNEL`: channel (`eid` = `channel_id`).
- **3** `GRANT`: a member's role grant (`eid` = `grantLocator(community_id, member)`).
- **4** `BANLIST`: banlist (`eid` = `banlistLocator(community_id)`).
- **8** `INVITE_REGISTRY`: a creator's invite-link registry (`eid` = `inviteLinksLocator(...)`).
- **10** `DISSOLVED`: dissolution tombstone, published at the dissolved address.

The gaps are reserved upstream. Do not renumber.

## Invite bundle `vsk` values

- **6** `INVITE_BUNDLE_VSK_LIVE`: live, joinable bundle (an absent `vsk` also reads as live).
- **9** `INVITE_BUNDLE_VSK_REVOKED`: revocation tombstone (an unparseable `vsk` also reads as revoked).

See [the concepts guide](../guide/concepts) for how planes, epochs and stream keys fit together.
