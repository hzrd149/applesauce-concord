# Pins

Each channel has a Pin List: messages a curator has pinned, each carried with a proof so every reader can check the
pinned text without holding the chat history. This page shows how to read pins, change the list and control automatic
upkeep.

## Read pins

`community.pins$(channelId, options?)` emits the channel's verified pins, and
`await community.pins(channelId, options?)` reads them once. A channel handle exposes the same list as `channel.pins$`.
Each pin has:

- `text`: what to show, taken from the newest edit by the message's author when there is one;
- `rumor`: the original message, and `edit`: the edit shown, if any (for display only);
- `edited`, and `expiresAt` when the message or its shown edit expires;
- `entry`: the proof exactly as the list carries it. This is what you republish.

```
community.pins$(channelId).subscribe((pins) => renderPinBar(pins.map((pin) => pin.text)))
```

Good to know:

- Pins whose author deleted the message disappear at once.
- Pins by currently banned authors are hidden; pass `{ showBanned: true }` to include them.
- Expired pins are hidden; pass `{ showExpired: true }` to show them with their `expiresAt`.
- An unreadable list reads as empty; `community.pinList(channelId).available` tells the two apart.

## Change the list

`await community.setPins(channelId, entries)` replaces the whole list. Only members with `PIN_MESSAGES`, and the owner,
may pin (see [Admin](./admin)). Build a new entry from a message's original seal with `createPinProof`.

To add, remove or reorder one pin, read the current list with `showBanned: true`, change it and write the `entry` values
back. Never start from a default read: it hides banned authors' pins, so writing it back would drop them for everyone.

```
current = await community.pins(channelId, { showBanned: true })
await community.setPins(channelId, [...current.map((pin) => pin.entry), newEntry])
```

If `setPins` throws `PinListNotReadyError`, the community is not synced yet or the list changed underneath you; wait for
the community to go live, re-read and try again.

## Automatic upkeep

Members who may pin keep lists current in the background: they drop pins whose author deleted the message, refresh
entries to the newest edit and reseal lists after a private channel rotates. Upkeep is on by default; pass
`pinUpkeep: false` to `ConcordClient` (see [Client](./client)) to turn it off. Reading pins works the same either way.
