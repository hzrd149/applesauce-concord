# Audio and video

Any channel can host a voice or video call. This library gives you the call keys and a way to send and read presence; a
working call also needs a broker client, an SFU and a media-encryption layer, which your app provides. Nothing in the
library joins a call or sends media.

## Get the call keys

`voiceKeysFor(material, channel)` returns `{ room, mediaKey }`, or `null` when you hold no key for a private channel.

- `room.pk` is the SFU room name; `room.sk` signs broker grants.
- `mediaKey` is the root of media encryption. Derive each publisher's frame key from it with
  `voiceSenderKey(mediaKey, identity)`, using the identity the SFU presents for their track.
- Every channel is callable; there is no separate voice setting.

```ts
import { voiceKeysFor, voiceSenderKey } from "@applesauce/concord/helpers";

// Read the keys fresh each time: a rekey or Refounding replaces them.
const keys = voiceKeysFor(community.material, channel);
if (keys) {
  joinSfuRoom(keys.room.pk);
  frameKey = voiceSenderKey(keys.mediaKey, trackIdentity);
}
```

The keys change whenever the channel's key changes. When that happens, rejoin the new room.

The lower-level derivations `voiceGroupKey` and `voiceMediaKey` are also exported from `/helpers`.

## Announce presence

Presence is a kind `VOICE_PRESENCE_KIND` rumor with content `joined` or `left`. Send it as an ephemeral channel event,
which relays do not store.

```ts
import { VOICE_PRESENCE_KIND } from "@applesauce/concord/helpers";

await community.messaging.sendEvent(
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

- Re-send `joined` every `VOICE_HEARTBEAT_MS` (30 seconds) while in the call, and send a best-effort `left` on exit. The
  library does not run this timer for you.
- Your own ephemeral sends are not echoed into the local store.
- Presence does not count as member activity.

## See who is in a call

Read presence rumors from the channel's live-only `ephemeral$`. Keep each member's latest signal in your app and pass
that bounded set to `activeVoiceParticipants`. Recompute on a timer so quiet rooms also drop stale participants after
`VOICE_STALE_MS` (90 seconds).

```ts
import { activeVoiceParticipants, VOICE_PRESENCE_KIND } from "@applesauce/concord/helpers";

community.getChannel(channelId)?.ephemeral$.subscribe((rumor) => {
  if (rumor.kind === VOICE_PRESENCE_KIND) {
    latestPresence.set(rumor.pubkey, rumor);
    render(activeVoiceParticipants([...latestPresence.values()]));
  }
});
```

Each participant has an `author`, their `identity` and `identities`, an optional `broker` and a raised `hand` flag.
`parseVoicePresence(rumor)` reads a single presence rumor.

## What your app must do

- Talk to the broker over TLS only. Treat its grant as a bearer credential and never publish it to a relay.
- Run or choose an SFU, and use one frame-encryption layer that every client in the room shares.
- Never reuse an IV under one frame key; a per-sender counter is enough.
- Only trust identities the broker assigned, never a self-chosen one.
- Treat an identity as verified only when exactly one member's fresh presence claims it, and do not render tracks that
  fail this check. `activeVoiceParticipants` does not do this for you.
- Pick a room and broker when members disagree, and rejoin when the channel's key changes.

## Limits

- The broker and SFU can see IP addresses and connection timing.
- The room name stays the same for a whole epoch, so a broker can link a channel's calls over that time.
- A removed member can still derive the call keys until the key changes. To remove someone from calls, kick or ban them
  and then rotate the channel key or run a Refounding; see [Administration](./admin).
