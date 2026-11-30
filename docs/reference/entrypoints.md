# Entrypoints

`@applesauce/concord` publishes six import paths, one per layer. This page says what each one is for. Every type and
signature is listed in the [JSR API docs](https://jsr.io/@applesauce/concord/doc).

## The six barrels

Each layer builds on the ones above it; lower layers never import higher ones.

- **`@applesauce/concord`** (root): everything from `/client`, the shared protocol types and constants (`PERM`,
  `ADMIN_PERMS`, `VSK`, `CommunityState`, `JoinMaterial`, ...), the `logger`, and the lower layers as namespaces
  (`Helpers`, `Operations`, `Factories`, `Casts`). The shared types and constants are exported only from here.
- **`/helpers`**: pure protocol code. Key derivation, the wrap and seal codecs, permission and rank math, the Control
  and Guestbook folds, invite codecs and kind constants. No I/O and no state.
- **`/operations`**: small steps that fill in one draft's content and tags, plus the seal/wrap envelope (`giftWrap`).
- **`/factories`**: builders that chain operations into a complete Concord rumor or document (`EditionFactory`,
  `KickFactory`, `InviteListFactory`, ...).
- **`/casts`**: accessors for the documents outside the envelope: lists, invite bundles, Direct Invites. See
  [casts](./casts).
- **`/client`**: the engine. `ConcordClient` and `ConcordCommunity` sync epochs from relays, verify and decode wraps,
  expose reactive state, enforce authority before writing, and persist key material. Start with
  [the client guide](../guide/client).

When to use which:

- **Building an app:** use `ConcordClient` from the root or `/client`. It covers joining, messaging, admin, invites and
  key rotation. Use `community.getChannel(id)` for channel actions such as [pins](../guide/pins) or leaving a private
  channel, and `community.admin` for community-wide administration.
- **Persisting a standalone private channel:** pass a scoped partition from an `Envelopes.ConcordEnvelopeStore`; see
  [standalone private-channel storage](../guide/storage#standalone-private-channels).
- **Bots, tests or protocol tooling:** use `/factories` and `/operations` to build rumors and `/helpers` to derive keys
  and decode. You then own sync order, authority checks and persistence yourself.

The root and `/client` also load `applesauce-signers` and `applesauce-loaders`, and the client needs an
`applesauce-relay` pool. The four lower barrels never touch the network. Importing types with `import type` from the
root costs nothing at runtime.

## Build a rumor by hand

For custom synchronization, `syncEpoch()` and `syncEpochs()` deliver channel messages to your route as they arrive,
while their promises still wait for the finite walk to finish. `syncAuthors()` returns a collected snapshot.

The client does this for you. If you work below it, the flow is factory, then operation, then wrap, then publish:

```ts
keys = deriveConcordKeys(material, state.channels)                     // /helpers

rumor = await ChatMessageFactory.create("hello")                       // a factory builds the draft
rumor = await bindToChannel(channelId, channelEpochOf(keys, channelId))(rumor)   // an operation adds tags

{ wrap } = await wrapForTarget(keys, { plane: "channel", channelId }, signer, rumor)  // seal + wrap
publish(wrap, material.relays)                                          // relays only ever see the wrap
```

Control editions follow the same path with `EditionFactory.create({ vsk, eid, version, content })` and
`{ plane: "control" }`. Rumors are never signed directly: signing happens only at the seal and wrap.

## No deep imports

Only the six paths above are published. Paths like `@applesauce/concord/helpers/keys.ts` are not public and will not
resolve from JSR.

## Import side effects

Importing the root, `/client`, `/casts`, `/factories` or `/operations` registers NIP-44 hidden-content encryption for
the self-encrypted list kinds 13302 and 13303. The root, `/client` and `/casts` also add the `concordCommunityList$` and
`concordInviteList$` getters to applesauce's `User`; see [casts](./casts). `/helpers` has no side effects.
