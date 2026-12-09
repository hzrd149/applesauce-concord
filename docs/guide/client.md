# The client

`ConcordClient` runs one signed-in user's Concord session. It keeps the user's Community List and Invite List, shares
one relay pool and event store, and runs one `ConcordCommunity` engine per joined community. This page covers creating
and running the client, managing memberships, and reading and acting on a community.

```ts
import { ConcordClient } from "@applesauce/concord"; // or "@applesauce/concord/client"
```

## Run a session

Create one client per signed-in user. To switch accounts, dispose the old client and create a new one with the new
signer. See [Getting started](./getting-started) for the full setup.

```ts
const client = new ConcordClient({ signer, relays: ["wss://relay.example.com"] });
await client.start(); // restore memberships, then reconcile the Community List from relays

const community = await client.joinByLink(inviteUrl); // or createNewCommunity / joinByBundle / getCommunity
const sub = community.channels$.subscribe(renderChannelList);

// on sign-out
sub.unsubscribe();
client.dispose();
```

Community synchronization uses NIP-77 negentropy on supporting relays and falls back to paginated reads when needed.
Verified arrivals update the community incrementally while transfer batches wait for local persistence.

## Options

The constructor does no network or storage I/O. Only `signer` is required.

- `signer`: the user's signer. It needs NIP-44 to save the Community List and follow Refoundings.
- `pool` (default: a client-owned `RelayPool`): every subscription and publish goes through it.
- `eventStore` (default: a new `EventStore` wired to the pool): the shared SDK store for the user's lists and relay
  coordination, not a Chat cache.
- `storage` (default `KeyValue.defaultStorage()`): key/value store for memberships and recovery.
- `envelopeDatabaseFactory` (default: in memory): verified signed evidence and Chat history scoped to an account and
  community. Use durable key/value storage with a durable envelope database. See [Storage](./storage).
- `uploader` (default: none): stores the ciphertext of files the library encrypted. Needed for attachments and community
  images. See [Storage](./storage#media-uploads).
- `draftStore` (default: in memory): keeps composer drafts and their attachments across reloads. See
  [Drafts](./messaging#drafts).
- `relays` (default: built-in relays): fallback relays for communities that define none and for the user's lists.
- `extraRelays` (default: none): extra relays added to every request and publish, never written into community state.
  Pass an array or an observable; the client subscribes once and shares it with every community it runs.
- `historySync` (default `"background"`): backfill messages from older held epochs without delaying current readiness.
  Set `"off"` to skip automatic backward message reads; cached history stays readable and required authority reads still
  run. A client can instead pass a selector that returns either policy for each community's material.
- `channelSync`: initial message acquisition defaults for public and private channels; defaults to current catchup, live
  messages and permitted history, with background catchup priority. Set all three booleans to `false` to start without
  eager channel message reads, then enable selected handles. See [Channel sync](./messaging#channel-sync).
- `autoUnlock` (default `false`): decrypt the user's lists and incoming Direct Invites with the signer automatically.
- `autoSaveCommunityList` (default `false`): republish the Community List after sync changes it.
- `watchDirectInvites` (default `true`): start reading the Direct Invite inbox during `start()`.
- `giftWrapReceiver` / `giftWrapReceiverOptions` (default: none): share an app-owned gift wrap receiver, or configure
  the client's own. See [Invites](./invites).
- `pinUpkeep` (default `true`): automatic Pin List upkeep. See [Pins](./pins).
- `networkPolicy` (default `defaultNetworkPolicy`): which hosts untrusted relay and media URLs may reach. See
  [Local network addresses](#local-network-addresses).
- `logger` (default base: `applesauce:concord`): see [Debug logging](#debug-logging).

### Local network addresses

Some addresses come from other people: relays in invite links, invite bundles and community metadata; a Direct Invite
recipient's inbox relays; media URLs in messages and in community icons and banners; and the community's upload servers.
By default the client refuses those on the local machine or a private network (`localhost`, single-label names such as
`nas`, `.local`, `.internal`, `.home.arpa`, `.lan`, `127.x`, `10.x`, `172.16.x`, `192.168.x`, private IPv6 and similar),
whatever the scheme; `ws://`, `http://` and `.onion` hosts are otherwise accepted. Your own `relays` and `extraRelays`,
your own invite links and your own kind 10063 server list are never checked. When the policy refuses every community
upload server, uploads fail with a `ConcordMediaRefused` error rather than falling back to your list. To let a community
on your LAN work, wrap the default:

```ts
import { defaultNetworkPolicy, type NetworkPolicy } from "@applesauce/concord/client";

const networkPolicy: NetworkPolicy = (url, use) => url.hostname === "192.168.1.20" || defaultNetworkPolicy(url, use);
const client = new ConcordClient({ signer, networkPolicy, mediaTransport });
```

`use` is `"relay"`, `"media"` or `"upload"`. Pass the same function to
`createFetchMediaTransport({ allowedOrigins, networkPolicy })`, which applies the default on its own too. A refused
media read reports the reason `"refused"`. The check looks only at the URL's literal host: a public name that resolves
to a private address is not caught. IPv6 literal relays are refused before any policy runs, because applesauce's relay
URL check does not accept them.

### Unlock the user's lists

Decrypting the user's own lists calls the signer, which can mean a browser-extension or bunker prompt. With the default
`autoUnlock: false` the client never calls the signer unless you ask:

```ts
await client.start();
await client.unlockCommunityListFragments(); // Community List; memberships$ reports locked until then
await client.invites.unlock(); // Invite List
await client.readPendingDirectInvites(); // incoming Direct Invites
```

Community messages use keys derived from the community, not the user's signer, so they always decrypt automatically.

Repeated community rekey checks share successful signer decryptions within the session, reducing extension or bunker
prompts while still checking current authority each time. This bounded memory cache is cleared when the client stops; it
does not persist across reloads.

Good to know:

- While a Community List on relays stays locked, `start()` waits a few seconds for it before resolving. Unlock during
  startup to avoid the wait.
- With `autoSaveCommunityList` off, sync changes set `communityListDirty$`; call `client.saveCommunityList()` yourself,
  for example from an "unsaved changes" banner.

Community List fragments are processed as they arrive; saving still waits for a completed read and its accepted
fragments to finish processing.

## Lifecycle

Current authority acquisition dispatches before automatic channel message catchup, without waiting for relay completion.
Channel catchup shares four logical-channel slots across a client, with one separate historical slot; foreground
priority affects current catchup, not live subscriptions or required authority, access and rekey evidence. Healthy
arrivals remain usable while another relay is silent. Foreground priority can cancel one background channel's optional
current reads to make room for the selected channel; admitted writes drain before the foreground starts, and the
background read is requeued using retained data. Required evidence and history are not preemption targets. Each admitted
channel runs at most two message subjobs per lane; additional historical segments can queue behind them. These are
channel limits, not per-relay request limits.

Your own writes keep going out after a failure: each community re-sends your messages, reactions, role and invite
changes and Guestbook entries from the last week, unchanged, to any community relay that has not stored them. It tries
again with backoff, at once when relays reconnect, and on the next start, so a publish that reached no relay or only
some of them still spreads to all of them.

Background progress alone does not repeat unchanged root-rotation reads or signer decryptions; changed proof inputs and
explicit retries still reevaluate the held keys.

- `start()`: restores memberships from the local mirror (so they work offline), reconciles the relay copy of the
  Community List, and starts invites. It resolves once memberships are reconciled; each community keeps syncing in the
  background. Safe to call again, including after it rejects.
- A newer membership restored from the Community List can replace an older community engine; observe `communities$` and
  resolve the current instance with `getCommunity` rather than keeping the old instance.
- `stop()`: pauses. Disposes every community engine and resets the client's observables. A later `start()` rebuilds the
  engines, so fetch them again with `getCommunity`.
- `dispose()`: stops for good and releases everything. Create a new client afterwards.
- `using`: clients, communities and private channels support `Symbol.dispose`, so a `using` declaration disposes them.
- `community.drain(deadline)` and private-channel `drain()`: after `dispose()`, await admitted writes before deleting
  app-managed database partitions.
- `schedulePurge()`: opt-in periodic removal of expired messages on every community. See [Messaging](./messaging).

```ts
{
  using client = new ConcordClient({ signer });
  await client.start();
  // ...
} // disposed here
```

`client.pubkey` is the user's hex pubkey and throws before `start()`.

## Client observables

`communities$`, `phase$`, `restored$`, `communityListDirty$` and `directInvites$` are read-only `ValueStream`s:
subscribe for changes or read `.value` for the latest one. Only the client writes them.

- `communities$`: the folded state of every running community (plain snapshots, not engines).
- `phase$`: `"idle"`, `"starting"` or `"ready"`.
- `restored$`: local memberships and their engines are available, including when the local list is empty; resets to
  `false` on stop, failed startup or disposal.
- `status$`: phase plus aggregated syncing, live and connected flags across all communities.
- `memberships$` / `memberships()`: the user's Community List as one value. Entries carry community keys, so treat them
  as secrets.
- `communityListStatus$`: whether the Community List is known, partial or complete, and whether a save is held.
- `communityListDirty$`: `true` when the local Community List differs from the last published copy.
- `inviteList$`: the user's Invite List. `client.invites` manages it; see [Invites](./invites).
- `directInvites$`: pending, decrypted and dismissed Direct Invites.
- `cleanupStatus$`: account-owned deletion barriers, including communities no longer open.
- `directInviteStatus$` and `invites.status$`: current reception, dismissal and Invite List failures.

Community-scoped consumers can begin when `restored$` becomes true while `start()` continues reconciling relay lists.
Observe startup failures and cancellation while waiting; a failed start need not ever emit true. Membership changes and
a reconciled community listing should still await `start()`. Restoration does not imply channel readiness: chat writes
use the channel's `writeReadiness$`.

To get the engine for a snapshot, look it up by id:

```ts
client.communities$.subscribe((states) => {
  for (const state of states) {
    const community = client.getCommunity(state.material.community_id);
    render(state.metadata?.name, community?.phase$.value);
  }
});
```

## Manage memberships

- `createNewCommunity(name, description, relays)`: creates a community with a `#general` channel and joins it. Pass `[]`
  to use the client's relays; setup stays private until each setup event is locally accepted and acknowledged by at
  least one relay, then membership is saved locally and its engine starts.
- `joinByLink(url)`: joins from an invite link. See [Invites](./invites).
- `joinByBundle(bundle)`: joins from an invite bundle, for example from a Direct Invite.
- `leave(communityId)`: leaves and records the leave for the user's other devices.
- `getCommunity(communityId)`: the running engine, or `undefined`.
- `saveCommunityList()`: publishes changed membership state, rejecting if publication fails or unread remote state
  blocks it.

Call these after `start()` resolves; before that they reject.

Interrupted creation retains its identity and exact publications privately and attempts recovery on the next `start()`,
without blocking other communities. It is not listed as a community until setup completes. Creation errors and the
configured logger identify the community and failed stage; background recovery failures use that logger, not a public
pending-creation observable. Calling `createNewCommunity` again creates another identity, not a retry.

Pending records contain sensitive community keys and setup content and use the configured `ConcordStorage` at-rest
policy, like the membership mirror. Use an encrypting adapter when needed. Recovery across process restarts requires
persistent storage; the memory fallback cannot provide it, and power-loss durability depends on the adapter and
hardware. Creation does not accept a cancellation signal; disconnecting a caller does not cancel a running daemon's
creation.

Creation completion confirms setup, not every relay's replication or settled write authority. Await `authoritative$` or
observe `can$` before administration, and still handle rejected writes; remote list publication has its own status.

Good to know:

- Joins return immediately. The engine is already started; watch `community.phase$` until it is `"live"`.
- Retrying a join is safe and finishes a join that failed part-way, for example when the signer declined.
- Always leave with `client.leave(id)`, not `community.leave()`, so the leave reaches your other devices.
- A dissolved community can also be left: membership and local content are removed without posting to the sealed
  community, while verified dissolution evidence stays on this device to reject stale invitations after restart.
- Leaving drops the community's keys. To keep reading old history, save `community.material` yourself first.
- Membership actions await their required local durable changes and action publications; optional remote Community List
  synchronization can remain pending or failed in `communityListStatus$`, so a successful leave need not be repeated.

## The Community List

The client merges the local mirror and every relay copy of the Community List, and never overwrites one with the other.
A leave on another device removes the community here; a join that has not been published yet survives a restart; fields
written by other Concord clients are kept. `memberships$` is the read surface. The older `communityList$` cast exists
only to import a legacy list.

Relay copies synchronize the oldest and current key snapshots. Intermediate keys stay on the device that learned them;
another device can recover available history from the oldest snapshot without delaying its current reads.

## The community engine

Each joined community runs as a `ConcordCommunity`. The client creates and starts it; you get it from
`createNewCommunity`, the join methods and `getCommunity`.

### Read community state

- `view$`: material, folded state and channel routes from one revision.
- `usable$` and `authoritative$`: current data can be usable before durable authority is settled. Once settled,
  `authoritative$` stays true across your own admin writes, so consecutive `community.admin` calls need no waiting.

- `metadata$`: name, description, relays, icon, banner.
- `channels$`: stable channel objects for the live channels. See [Messaging](./messaging).
- `channelViews$`: channel metadata in sidebar order with an `accessible` flag (`false` for a private channel you hold
  no key for).
- `categories$` and `arrangement$`: live Categories, and the readable channels grouped under them for a sidebar. See
  [Messaging](./messaging).
- `rolesV2$`, `channelOverwrites$`, `channelSync$` and `channelPermissions$(channelId, member?)`: whether Roles v2 is
  active, per-channel permission rules, and a member's resolved channel permissions as a stream.
- `privateChannelStatus$`: a map from channel id to sync phase, epoch, connection and error state for spawned
  private-channel engines; use it for per-channel progress indicators independently of community sync. It starts empty
  until channel metadata and keys spawn engines, not as a complete inventory of held keys. Entries disappear when
  metadata is deleted or removed, or the key is dropped; the stream completes on disposal.
- `roles$`, `grants$`, `members$`, `banlist$`: roles, role assignments, members and banned users.
- `inviteLinks$`: live invite links; non-empty means the community is public.
- `dissolved$`: whether the owner dissolved the community.
- `state$`: the whole folded state. Prefer the streams above, which emit only when their part changes.
- `material`: the current key material. It changes on each Refounding, so read it fresh.
- `communityId`: a stable id that survives Refoundings.
- `getChannel(id)`: a stable handle for a listed channel, with bounded message windows and live-only signals.

### Status

`phase$`, `epoch$`, `error$` and `syncCoverage$` are read-only `ValueStream`s: subscribe, or read `.value`.

- `phase$`: `"idle"`, `"syncing"`, `"live"`, `"removed"` (a Refounding excluded you) or `"error"`.
- `epoch$`: the current epoch; it goes up with each Refounding.
- `error$`: the last sync error.
- `connected$`: whether any relay for this community has an open connection.
- `status$`: all of the above in one value; its phase becomes `"dissolved"` after dissolution.
- `syncCoverage$`: finite data-read outcomes keyed by the outer plane author, with epoch, current/history lane,
  ingestion counts and per-relay outcomes. It is separate from lifecycle and connection status.
- `removed$`: emits once when a Refounding excluded you and the engine has shut itself down.
- `ingestionStatus$` and `materialStatus$`: current admission and material-persistence failures, separate from relay
  coverage.
- `expirationStatus$`, `pinMaintenanceStatus$`, `banlistStatus$` and `inviteRefreshStatus$`: current maintenance
  failures on their owning resources.
- `relayMigrationStatus$`: relay-set adoption and Control-history copying failures.
- `removalStatus$`: removal notification/handoff completion, including a failed legacy removal callback; it settles
  after removal work even though the community facade has already disposed.

The client does not retry an engine in `"error"`. Show `error$` and offer a retry that calls `community.start()`.

For Control or Dissolution sends without a required relay acknowledgment, a local echo failure can occur after dispatch.
`PublishedLocalEchoError` specifically means a relay accepted the event but the local echo failed.

### Relay authentication

Community and channel reads answer relay AUTH with the stream signing capabilities this account holds, including
eligible delivered writer capabilities before its first post. Personal-account authentication does not substitute for a
stream key. Live reads separate addresses with signing capabilities from read-only addresses so a refusal of the latter
does not interrupt the former.

Community and Community List synchronization retain author filters when downloading missing events so relays can apply
author-based authentication to those requests.

Some relays require authentication as every requested stream author. Such relays cannot serve read-only Control, writer,
or archived-history addresses when this account holds only their decryption capability; another compatible community
relay is needed for those reads. Failed reads remain incomplete in synchronization coverage.

### Handle operation failures

Await actions and show their rejection beside the action. For background work, observe the relevant owner above:
repeated failures replace current state, and matching successful recovery clears it. A connected relay or an unrelated
successful operation does not establish recovery. `cleanupStatus$` belongs to the account and survives community
removal; its retry is `retryStorageCleanup()`, which does not retry message ingestion.

The former `diagnostics$`, rotation diagnostic stream and diagnostic callbacks have been removed. Developer tracing uses
the existing logger. Message publication failures carry `ConcordPublicationError` with rumor and wrap identity:
`dispatched: false` means no send occurred; a dispatched send-first echo failure also exposes `completion` for the
independently settling relay result.

### Act

Each action is covered on its own page:

- **Messaging:** use a channel handle to send, reply, react, edit, and delete messages, or `community.messaging` to act
  by channel ID. See [Messaging](./messaging).
- **Pins:** use the channel handle to read, observe, or replace a Pin List. See [Pins](./pins).
- **Leaving a private channel:** use `channel.leave()` to drop this device's access without leaving the community.
- **Administration:** `community.admin` holds every action that needs authority: metadata, channels, roles, kick, ban,
  rekeys, Refounding and dissolution. See [Administration](./admin).
- **Invites:** use `community.admin` to create or revoke links and `channel.grantAccess(member)` to deliver a private
  channel key. See [Invites](./invites).
- **Keys:** `receiveChannelKeys(keys)` merges private-channel keys delivered out of band.

If you used the older flat API, get the handle once with `community.getChannel(channelId)` and call
`channel.getPins(options)`, `channel.observePins(options)`, `channel.pinList()`, `channel.setPins(entries)` or
`channel.leave()` in place of the corresponding community methods. `community.channelTimeline(channelId, filters)` is
still supported for custom message projections.

### Check authority

Use the snapshot forms in event handlers and the reactive forms for rendering:

- `standingOf(member)` / `standing$(member)`: owner flag, position, permissions and roles.
- `canDo(perm, targetPosition)` / `can$(perm, targetPosition)`: do I hold `perm` and outrank the target?
- `canModerate$(member, perm)`: can I act on this member? Includes the rank and self checks.

```ts
import { PERM } from "@applesauce/concord";

community.canModerate$(memberPubkey, PERM.KICK).subscribe((allowed) => kickButton.disabled = !allowed);
```

Prefer `canModerate$` over combining `canDo` and `standingOf` yourself.

## How sync works

- **Start from accepted current keys.** Older held keys need not form an unbroken chain to the current epoch; a missing
  intermediate epoch does not prevent reading the current one or other held history.
- **Render current reads as they arrive.** Metadata, channels, guestbook and public messages can update during startup.
  Required older Control evidence is fetched as missing citations become known, so eligible metadata and channels need
  not wait for a silent current relay; changing other missing citations does not interrupt a read that is still needed.
  This does not settle authority or make coverage complete. A verified owner successor can advance the epoch without
  waiting for an unresponsive relay.
- **Keep messages ahead of bulk membership catch-up.** Guestbook catch-up uses background capacity so it cannot occupy
  the foreground channel-read slots; live membership updates continue during catch-up.
- **Treat readiness as readiness, not completeness.** `community.start()` and `"live"` signal that current reads are
  usable, not that every relay has answered or that administrative actions are available. Use `can$` for permissions
  while authority is still being checked. `client.start()` does not wait for every community to become live.
- **Recover history concurrently, or opt out.** The default `historySync: "background"` starts recovery from the
  Community List's `seed` alongside current synchronization, retaining recovered keys in account-local storage. `"off"`
  skips optional historical requests while preserving cached history and required transition verification. Standalone
  `ConcordCommunity` instances can pass `seed` separately from their current `material`.
- **Remember historical attempts across restarts.** With a durable envelope database, finished optional historical reads
  are not automatically repeated, including partial attempts and attempts where every relay failed. Interrupted reads
  resume; newly discovered streams and changed read bounds remain eligible. Call `await community.retryHistory()` to
  schedule another pass without deleting cached messages, including when automatic history was disabled. This enables
  historical reads for the open instance; the call schedules work rather than waiting for all relays. Required authority
  and membership reads remain independent.
- **Recover accessible segments, not an assumed continuous chain.** An old exclusion stops that historical continuation;
  a later reinvitation remains usable independently, without fetching keys for excluded epochs. Recovered historical
  keys never replace current membership material or get appended to the published Community List.
- **Discover historical public chat separately.** Background sync can read older channel definitions using held roots,
  including when today's channel is private or no longer listed. This finds message streams without changing the current
  channel list or permissions. Missing older keys or definitions can leave gaps without blocking current reads.
- **Keep the accepted enrollment during fork recovery.** A correction at an older epoch is staged until its verified
  continuation reaches the current epoch, then installed together; incomplete or ambiguous evidence leaves current
  access intact.
- **Render partial results.** Verified messages reach their owning stores incrementally. `syncCoverage$` reports each
  attempted community data-plane read, including current guestbook, not a complete inventory of keys or all planes; a
  missing entry is not proof of completion. Terminal outcomes wait for admitted storage writes, and partial successes
  survive relay or write failures. Check both the outcome and relay details: an error can retain messages, and an empty
  successful relay does not establish coverage of failed peers. `"complete"` describes that finite attempt, not all
  possible history. If a saturated timestamp cannot be exhausted within the bounded read, coverage stays incomplete
  while already retained messages remain available.
- **Allow channels to progress independently.** Finite multi-relay reads share a bounded budget that prevents one silent
  peer from occupying every current-data slot, even when background catch-up starts first; incomplete coverage remains
  distinct from transport failure.
- **Count confirmed retention separately.** Use coverage `ingestion` to distinguish confirmed channel retention,
  rejected inputs, duplicate wraps and failed routing; these count attempts, not unique messages. The legacy `retained`
  field counts resolved routing calls, including rejected inputs.
- **Handle live pressure separately.** Live ingestion bounds pending work and replays overflow from the shared signed
  event store, including locally retained ephemeral wraps. The default in-memory store does not provide crash-durable
  replay, and this spool does not bound total event-store growth.
- **Track private channels independently.** Their current synchronization starts without waiting for community history.
  A private engine's `historySyncing$` and `historyError$` describe message backfill separately from its lifecycle;
  `historySyncing$: false` is not proof of completeness. `privateChannelStatus$` remains a lifecycle/connection summary,
  not message coverage.
- **Distinguish fatal startup errors.** Required current authority failures can put an engine in `"error"`; optional
  message/history failures do not by themselves make a live engine unusable.

Relays that require NIP-42 authentication are answered with the community's own keys, never the user's key.

## Debug logging

The library logs under the `applesauce:concord` namespace. Enable it with `localStorage.debug = "applesauce:concord*"`
in a browser or `DEBUG=applesauce:concord*` in Deno or Node. Each client has a unique `client.id` and logs under
`:client:<id>`. Its communities append `:community:<full community id>`, followed by subsystem names such as `:sync` or
`:publish`. Standalone communities use the same full-ID suffix directly under the base logger.

Use `client.log` or `community.log` to keep application logs in the same scope, or extend them for an app subsystem. The
optional `logger` sets the base namespace; instance suffixes are added automatically:

```ts
import { ConcordClient, logger } from "@applesauce/concord";

const client = new ConcordClient({ signer, logger: logger.extend("alice") });
const appLog = client.log.extend("ui");
appLog("client view opened");
```

Library traces use concise text with relevant IDs, counts, decision reasons and error messages rather than object dumps.

For startup timing only, enable `DEBUG=applesauce:concord*:startup` (or the same browser debug pattern). These bounded,
internal records distinguish local restore/replay, capability and AUTH-handler work, relay outcomes, dependencies,
durable drainage, material preflight/commit, and usable versus authoritative milestones without recording keys, relay
URLs, event content or error payloads. A finished local span is not proof of relay coverage or successful AUTH;
readiness and authority rules are unchanged.
