# Audio and video

[CORD-07](https://github.com/concord-protocol/concord/blob/f84d55523593688c70c1b1a1b765992103157f1b/07.md) lets any
Channel host a voice or video call. This library ships the **key and transport primitives only**. A working call also
needs a broker client, an SFU and a media-encryption layer, and your app provides all three. Nothing in the library
joins a call, sends media or tracks who is in one.

This page has three lists: what the library provides, what it does not provide, and what your app must do. The four key
derivations are proven by offline tests that recompute them independently.

## What the library provides

- `voiceKeysFor(material, channel)` returns `VoiceKeys`, an object with `room` and `mediaKey`, or `null`. A public
  channel derives from the community root at the root epoch. A private channel derives from the key you hold for it at
  that key's epoch, and returns `null` when you hold no key. Both values roll whenever the channel's chat key rolls, by
  a channel rekey or a Refounding. There is no per-channel "voice" setting: every channel is callable (CORD-07 §1).
- `voiceGroupKey(secret, channelId, epoch)` derives the room keypair. `room.pk` is the SFU room name and `room.sk` signs
  broker grants. The room name is never a stream address.
- `voiceMediaKey(secret, channelId, epoch)` derives the 32-byte root of media encryption. It never feeds a cipher
  directly.
- `voiceSenderKey(mediaKey, identity)` derives one publisher's frame-key material from the identity the SFU presents for
  their track. The identity is hashed and the epoch is omitted, because the media key already carries it (CORD-07 §3).
- `VOICE_PRESENCE_KIND` (`23313`) is the kind of the presence rumor (CORD-07 §4). It is exported from
  `@applesauce/concord/helpers`, with the four functions above.
- `parseVoicePresence(rumor)` reads one presence rumor into a `VoicePresence` (`status`, primary `identity`, every
  announced `identities` including Armada's screen-share publisher, `broker`, Armada's raised `hand`, `ms`), and
  `activeVoiceParticipants(rumors, nowMs?)` keeps each author's latest presence and drops `left` and stale `joined`
  entries (older than `VOICE_STALE_MS`, 90 seconds). Re-send `joined` every `VOICE_HEARTBEAT_MS` (30 seconds).
- Transport for presence: `community.sendEvent(channelId, template, { ephemeral: true })` seals and wraps the rumor in a
  kind 21059 wrap with the channel, epoch and `ms` binding, and relays do not store it. Presence rumors that other
  members send arrive in the channel store once they pass the channel binding check; read them with
  `community.channelTimeline(channelId, [{ kinds: [VOICE_PRESENCE_KIND] }])`. Ephemeral sends are not echoed locally,
  and presence never counts as member activity.

```ts
import { VOICE_PRESENCE_KIND, voiceKeysFor } from "@applesauce/concord/helpers";

// Read the key material fresh each time: a Refounding replaces it.
const keys = voiceKeysFor(community.material, channel);
if (keys) {
  // keys.room.pk is the SFU room name, keys.mediaKey is the media root.
}

// Your app builds the presence payload; the library only carries it.
await community.sendEvent(
  channelId,
  {
    kind: VOICE_PRESENCE_KIND,
    content: "joined",
    tags: [["identity", sfuIdentity], ["broker", brokerOrigin]],
    created_at: Math.floor(Date.now() / 1000),
  },
  { ephemeral: true },
);
```

## What the library does not provide

- Broker client (CORD-07 §2): no calls to the capability endpoint or to `/.well-known/concord/av/<room>`, no kind
  `27235` grant builder for the `Authorization: Concord` header, and no handling of the token, URL and identity the
  broker returns.
- TLS (CORD-07 §2): the library makes no broker connection, so it cannot enforce TLS for you.
- SFU and WebRTC (CORD-07 §1, §6): no connection to a media server, no tracks, and nothing for video or screenshare,
  which use the same keys and presence as audio.
- Frame encryption (CORD-07 §3): no AES-256-GCM, no IV or counter management and no SFrame or insertable-streams
  integration. Only the per-sender key material exists.
- Presence logic (CORD-07 §4): no heartbeat publisher, no staleness rule, no latest-per-author fold and no
  contested-identity handling. The kind and transport exist, but the `joined` and `left` payload is yours to build and
  read.
- Rendezvous (CORD-07 §5): no canonical broker-origin validation, no room tie-break, no empty-room wait and no
  capability probe.
- Call moderation (CORD-07 §7): no local silence and no hiding of unverified tracks.

## What your app must do

- Reach the broker and its capability endpoint over TLS only. Treat the grant as a bearer credential: send it only in
  the `Authorization` header and never publish it to a relay.
- Run or choose an SFU, and use one frame-encryption layer that every client in the room shares, or frames will not
  decode. If the layer is SFrame-style, feed it a fixed, deterministic derivation of the `voiceSenderKey` material.
- Never repeat an IV under one derived frame key. A per-sender monotonic counter is enough. Per-sender keys only
  partition the nonce space; they do not remove the need for unique IVs.
- Pass `voiceSenderKey` the identity the SFU presents for the track. That identity is assigned by the broker and has at
  least 128 bits of entropy. Never use a self-chosen identity.
- Own the presence timers: publish `joined` on join and every 30 seconds, publish a best-effort `left` on exit, and
  treat a `joined` older than 90 seconds as absent.
- Apply the contested-identity rule: an identity is verified only when exactly one author's fresh presence claims it.
  Refuse to render tracks whose identity fails that check.
- Run the rendezvous steps and rejoin the new room when the channel's epoch rolls.

## Costs and limits

- The broker and the SFU can see IP addresses and connection timing. Members who need those hidden should use an
  anonymizing transport.
- The room name is stable for a whole epoch, so one broker can link a long-lived channel's calls under a single label.
- A removed member can still derive both keys until a rekey lands. To remove someone from calls, kick or ban them and
  then rotate: [rotate the channel key](./admin#rotating-a-channel-key) for a private channel, or run a Refounding for a
  public one.
