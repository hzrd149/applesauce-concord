# Invites

There are two ways to bring someone into a community: an **invite link**, a shareable URL that opens an encrypted bundle
on a relay, and a **Direct Invite**, the same bundle gift-wrapped to a known pubkey. This page shows how to create,
list, revoke and accept both, and how to hand private-channel keys to a member.

See [Client](./client) for constructing and starting a `ConcordClient`.

## Recommended flow

- **Create and share a link:** `client.invites.create(communityId, { base, ... })`, then share `invite.url`.
- **Accept a link:** `client.joinByLink(url)`.
- **Accept a Direct Invite:** read `client.directInvites$`, then `client.joinByBundle(invite.bundle)`.
- **Revoke a link:** `client.invites.revoke(tokenOrLink)`, which also works after you have left the community.
- **Hand private-channel keys to a member:** `community.admin.grantChannelAccess(channelIds, pubkey)`.

Only previewing a link before joining and sending a plain Direct Invite need the lower-level helpers; both are shown
below.

## What an invite carries

Both kinds of invite carry an invite bundle: the community's identity, the current root key, the relays, a name and icon
for previews, an optional label and expiry, and keys for any private channels the invite grants. It never carries older
history or staff secrets.

Anyone holding the bundle can read the community from its current epoch onward, so treat invite URLs and Direct Invites
as secrets.

## Create an invite link

```ts
import { PERM } from "@applesauce/concord";
import { unixNow } from "applesauce-core/helpers";

if (!community.canDo(PERM.CREATE_INVITE)) throw new Error("you cannot invite to this community");

const invite = await client.invites.create(community.communityId, {
  base: "https://chat.example.com", // the link is built on this URL
  label: "Conference attendees", // your note, also visible to joiners
  expiresAt: unixNow() + 7 * 24 * 60 * 60, // Unix SECONDS, one week
  channels: [secretChannelId], // optional: also hand over these private channel keys
});

share(invite.url);
```

Good to know:

- Creating a link needs `CREATE_INVITE` (or ownership). Gate your UI with `community.canDo(PERM.CREATE_INVITE)` or the
  reactive `community.can$(PERM.CREATE_INVITE)`.
- `channels` must name private channels whose keys you hold. People who join through the link also get those channels'
  earlier keys, so they can read their history.
- The link's `#fragment` holds the unlock token and never reaches a web server. Your app only needs to route
  `/invite/<anything>` to a page that calls `joinByLink`.
- `community.admin.createInvite(options)` does the same for one community and still records the link in `client.invites`
  when the community belongs to a client.

## List your links

Links you create are saved in your own encrypted Invite List, which syncs across your devices. `client.invites` exposes
it:

```
client.inviteList$.subscribe(list => { if (list && !list.unlocked) client.invites.unlock() })  // unless autoUnlock

client.invites.live$.subscribe(links => render(links))          // not revoked (expired ones included)
client.invites.forCommunity(communityId)                       // all links for one community, revoked included
community.inviteLinks$.subscribe(links => showPublic(links.size > 0))  // every member's live links
```

What the manager offers:

- `entries$`, `live$` and `revoked$`: all links, links not revoked, and revoked links. These and `event$`/`dirty$` are
  read-only `ValueStream`s: subscribe, or read `.value`.
- `get(token)` and `forCommunity(communityId)`: lookups.
- `create(communityId, options)` and `revoke(tokenOrLink)`.
- `unlock()` and `refresh()`: decrypt the list, or fetch it again from relays.
- `dirty$`: true while local changes are not yet saved to a relay; call `save()` to try again.

Each link has `url`, `label`, `channels`, `communityId`, `createdAt`, `expiresAt` and `revoked`. Its optional `epoch`
records the community epoch when it was minted, stays unchanged on refresh, and defaults to 0 for older links. Its
`token` and `signerSk` are secrets; never publish them.

## Revoke a link

```
try:
  await client.invites.revoke(tokenOrLink)
catch InviteRevocationPublishError:
  // no relay accepted the revocation; the link still works, so retry later
```

Revoking kills the bundle on relays, removes the link from the community's invite registry while you are still a member,
and marks it revoked in your Invite List. A revoked link can never come back, and you can still revoke old links after
leaving a community. `community.admin.revokeInvite(link)` does the same for a link object you already hold.

## Expiry

The bundle's `expires_at` is always in **Unix milliseconds**, even for small values. Everything else is in **Unix
seconds**: the `expiresAt` option and field, Invite List entries and the Direct Invite fields. `client.invites.create`
converts for you. When reading a bundle yourself, use `getInviteBundleExpiry(bundle)` (returns seconds) or
`isInviteBundleExpired(bundle, unixNow())`.

- Joining an expired invite fails with `"invite expired"`. A preview can still be shown.
- Nothing revokes an expired link for you: it stays on relays and in `live$`. Revoke it if you want it gone.
- `client.directInvites$` leaves expired Direct Invites out of `invites`, and `invite.expired()` checks one.

## Refresh bundles

A bundle contains the community root, so it goes stale when the community is refounded (see [Admin](./admin)). The
client refreshes eligible links after an ordinary Refounding, so shared URLs keep working.

A Severing Refounding, including every `banMembers` call with `refound: true`, permanently blocks refresh of links
minted before that epoch and attempts to revoke your older links, including after restart or a late Invite List unlock.
Links minted at that epoch or later stay valid, so you can deliberately reopen the community by creating a new invite.

Fresh bundle or Direct Invite recovery, and upgraded saved memberships without private retirement history,
conservatively retire links older than the acquired root epoch and keep that floor through later ordinary refoundings;
create a new link to reopen sharing after recovery.

A private-channel rotation does not refresh links. If a link grants a channel you rotated, refresh it yourself:

```
live = client.invites.forCommunity(community.communityId).filter(link => !link.revoked)
await community.refreshInviteBundles(live)
```

## Join with a link

```
community = await client.joinByLink(inviteUrl)
```

`joinByLink` authenticates the link signer's latest bundle or revocation, checks that the bundle really belongs to the
community's owner and current root, that it has not expired and that the link has not been revoked, and only then joins.
Nothing is recorded if a check fails, so you can retry.

Fetching allows time for your signer to approve relay authentication separately from the bounded network wait.

Good to know:

- If you are already a member, it adds any channel keys you lack and returns the existing community; calling it again
  finishes a join that failed halfway.
- A bundle for a different root than the one you hold throws `HeldCommunityMismatchError` and changes nothing.
- If the community's relays cannot be reached to confirm the root, it throws `CommunityRootUnverifiedError`; retry
  later.

## Preview a link before joining

There is no client method for previews. Use the helpers `joinByLink` uses to show the name and icon first:

```
{ linkSigner, token, bootstrapRelays } = parseInviteLink(url)
events = await pool.request(bootstrapRelays or fallbackRelays,
  [{ kinds: [INVITE_BUNDLE_KIND], authors: [linkSigner], "#d": [""] }])
verified = cloned events passing signature verification, kind 33301, from linkSigner with an empty d tag
newest = latest verified event (lowest id breaks equal-timestamp ties), including revocations
if !newest or isInviteBundleRevoked(newest): show "invite not found or revoked"
bundle = validateInviteBundle(getInviteBundle(newest, token))   // undefined if it fails the owner check
show bundle.name, bundle.icon, bundle.expires_at
```

Then call `client.joinByLink(url)`; it fetches and checks the bundle again. The icon is encrypted (`url`, `key`,
`nonce`, `hash`), so fetch and decrypt it like an attachment (see [Messaging](./messaging)).

## Direct Invites

A Direct Invite is a gift wrap sent to the invitee's own pubkey. It has no link or token, so there is nothing to revoke:
once sent, the recipient holds the bundle.

### Read and accept

After `start()`, the client watches the user's gift wrap inbox and publishes `client.directInvites$`:

- `pending`: invites still encrypted. Counting them never prompts the signer.
- `invites`: decrypted, valid invites that are neither dismissed nor expired.
- `all`: every decrypted valid invite, including dismissed and expired ones.
- `dismissed`: what the user has dismissed.

```
await client.readPendingDirectInvites()   // prompts the signer once per invite

client.directInvites$.subscribe(({ invites }) => {
  for invite in invites:
    if client.getCommunity(invite.bundle.community_id): continue   // already a member
    if user accepts: await client.joinByBundle(invite.bundle)
    else: await client.dismissDirectInvite(invite)
})
```

Good to know:

- The client never joins a new community on its own. `joinByBundle` runs the same checks as `joinByLink`, except
  revocation.
- When a Direct Invite targets a community you are already in, its channel keys are merged in automatically and those
  private channels start syncing.
- `unlockDirectInvite(wrapOrId)` decrypts one invite; `restoreDirectInvite(target?)` undoes a dismissal (all of them
  when called without a target). Dismissals are stored locally, and nothing is deleted from relays.
- With `autoUnlock: false` (the default), invites and channel grants wait in `pending` until the app calls
  `readPendingDirectInvites()`, for example when the user opens the app or the inbox. With `autoUnlock: true` they are
  decrypted as they arrive.
- `watchDirectInvites: false` stops the client from reading the inbox; call `client.giftWrapReceiver.start()` when you
  want it to.

### Share a gift wrap receiver

If your app already reads the user's gift wrap inbox (for example for DMs), pass that receiver in so invites and
messages share one set of subscriptions and one decryption queue:

```
receiver = new GiftWrapReceiver({ pubkey, signer, pool, eventStore, extraRelays: clientRelays })
client = new ConcordClient({ signer, pool, eventStore, relays: clientRelays, giftWrapReceiver: receiver })
await receiver.start()
```

The receiver must use the client's `eventStore` and the signer's pubkey, and your app owns its lifecycle and its
`autoUnlock` setting. Include the client's `relays` in its `extraRelays` so channel grants from other members arrive.
Without a shared receiver, `giftWrapReceiverOptions` configures the client's own.

### Send a plain Direct Invite

There is no client method to invite a pubkey without granting channels. Build one from the factories:

```
bundle = buildInviteBundle(community.material, {
  name, icon, creator_npub: community.pubkey,
  expires_at: inviteBundleExpiryFromSeconds(unixNow() + 3 days),   // the bundle field is Unix ms
})
wrap = await DirectInviteFactory.create(bundle, recipient, community.signer,
  { expiration: getInviteBundleExpiry(bundle) })                    // optional relay hint, in seconds
await pool.publish(recipientInboxRelays, wrap)
```

## Grant private-channel access

To give one member keys to private channels, send them a Direct Invite holding only those channels:

```
await community.admin.grantChannelAccess([channelId], memberPubkey)   // or channel.grantAccess(memberPubkey)
```

Good to know:

- It needs `MANAGE_CHANNELS`, and you must hold the channel keys.
- It is delivered to the member's authenticated inbox relays and the community relays, falling back from their DM relay
  list to their NIP-65 read relays, then to stock relays.
- The recipient's client merges the keys automatically once it decrypts the invite (see `autoUnlock` above). The bundle
  is also a full community invite, so a non-member can `joinByBundle` it.
- It does not rotate anything. To take access away, rotate the channel (see [Admin](./admin)).

## Related

- [Concepts](./concepts): epochs, planes and Refounding.
- [Admin](./admin): permissions, channel rotation and Refounding.
- [Kinds](../reference/kinds) and [Casts](../reference/casts).
- [API reference on JSR](https://jsr.io/@applesauce/concord/doc) for exact signatures.
