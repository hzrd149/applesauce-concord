# Event kinds

Every Concord event kind this library exports as a constant, and where it travels. All kind constants come from
`@applesauce/concord/helpers`.

## The envelope

Relays only ever see the outer wrap. Filtering a relay on any inner kind matches nothing.

- **1059** `GIFT_WRAP_KIND`: durable outer wrap, signed by a plane's derived stream key.
- **21059** `EPHEMERAL_GIFT_WRAP_KIND`: ephemeral outer wrap that relays do not store; live subscriptions only.
- **20013** `ENCRYPTED_SEAL_KIND`: seal with an encrypted rumor, used on the guestbook, channel and rekey planes.
- **20014** `PLAINTEXT_SEAL_KIND`: seal with a plaintext rumor, used on the control and dissolved planes so a Refounding
  can carry signed editions into the next epoch.

`BACKFILL_KINDS` is `[1059]`: backfill fetches only durable wraps, while live subscriptions take both 1059 and 21059.

## Rumors inside the wrap

- **3308** `CONTROL_KIND`: a Control Plane edition, sub-kinded by its `vsk` tag; also the dissolution marker.
- **3306** `JOIN_LEAVE_KIND`: guestbook join or leave, signed by the member.
- **3309** `KICK_KIND`: guestbook kick.
- **3312** `SNAPSHOT_KIND`: guestbook member snapshot published by a Refounding.
- **3303** `REKEY_KIND`: key delivery at a rekey address (community root or private channel).
- **3302** `EDIT_KIND`: message edit.
- **1740** `TIMER_NOTICE_KIND`: notice that a channel's disappearing-message timer changed.
- **3310** `WEBXDC_KIND`: webxdc application message.
- **23311** `TYPING_KIND`: typing indicator (ephemeral).
- **23313** `VOICE_PRESENCE_KIND`: voice channel presence (ephemeral); see [audio and video](../guide/audio-video).

Typing, voice presence and webxdc have no typed API: send them with `sendEvent` and read them from the channel store.

Chat also carries ordinary Nostr kinds, bound to a channel with `channel`, `epoch` and `ms` tags:

- **9**: chat message; with a `subject` tag it is a titled forum post
- **7**: reaction
- **5**: deletion request
- **1111**: threaded reply
- **11**: legacy forum thread root, read only

## Documents outside the wrap

- **33301** `INVITE_BUNDLE_KIND`: an invite link's bundle, signed by a throwaway link key.
- **13303** `INVITE_LIST_KIND`: the user's self-encrypted Invite List.
- **33302** `COMMUNITY_LIST_FRAGMENT_KIND`: one fragment of the user's self-encrypted Community List.
- **13302** `COMMUNITY_LIST_KIND`: the legacy single-event Community List, read only to import old lists.
- **3313** `DIRECT_INVITE_KIND`: a Direct Invite rumor inside a standard NIP-59 gift wrap. `directInviteFilter(pubkey)`
  builds the relay filter for incoming ones.

## Control Plane `vsk` values

`VSK` is exported from the root `@applesauce/concord`. The gaps are reserved; do not renumber.

- **0** `METADATA`: community metadata
- **1** `ROLE`: a role
- **2** `CHANNEL`: a channel
- **3** `GRANT`: a member's role set
- **4** `BANLIST`: the banlist
- **8** `INVITE_REGISTRY`: one creator's invite-link registry
- **10** `DISSOLVED`: the dissolution marker
- **11** `PINS`: a channel's Pin List
- **12** `SIGNALS`: community signals such as a pause

Invite bundles use their own `vsk`: **6** `INVITE_BUNDLE_VSK_LIVE` and **9** `INVITE_BUNDLE_VSK_REVOKED`.

See [concepts](../guide/concepts) for how planes, epochs and stream keys fit together.
