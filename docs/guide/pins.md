# Pins

Each channel has a Pin List: messages a curator has pinned, each carried with a proof so every reader can check the
pinned text without holding the chat history. This page shows how to read pins, change the list and control automatic
upkeep.

## Read pins

Get a channel handle with `community.getChannel(channelId)` and use `channel.pins$` to follow its verified pins. Use
`channel.getPins()` for a one-time read or `channel.observePins(options)` to follow pins with different visibility. Each
pin has:

- `text`: what to show, taken from the newest edit by the message's author when there is one;
- `rumor`: the original message, and `edit`: the edit shown, if any (for display only);
- `edited`, and `expiresAt` when the message or its shown edit expires;
- `entry`: the proof exactly as the list carries it. This is what you republish.

```
channel.pins$.subscribe((pins) => renderPinBar(pins.map((pin) => pin.text)))
```

Good to know:

- Pins whose author deleted the message disappear at once.
- Pins by currently banned authors are hidden; pass `{ showBanned: true }` to include them.
- Expired pins are hidden; pass `{ showExpired: true }` to show them with their `expiresAt`.
- An unreadable list displays no pins; use `channel.pinList().available` to distinguish it from a readable empty list.

## Change the list

`await channel.setPins(entries)` replaces the whole list. Only members with `PIN_MESSAGES`, and the owner, may pin (see
[Admin](./admin)). Build an entry with `await channel.pinEntry(messageId)`, using the original message or threaded
reply's rumor id. This reads locally visible history without fetching from relays or publishing anything; it rejects
when the message is hidden, deleted, expired or its opening key is unavailable. The entry proves the original message,
without an edit bundle; normal pin display and automatic upkeep still apply newer edits.

To add, remove or reorder one pin, read the current list with `showBanned: true` and `showExpired: true`, change it and
write the `entry` values back. A default read hides banned authors' and expired pins, so writing it back would drop them
for everyone.

```
newEntry = await channel.pinEntry(messageId)
current = await channel.getPins({ showBanned: true, showExpired: true })
await channel.setPins([...current.map((pin) => pin.entry), newEntry])
```

If `setPins` throws `PinListNotReadyError`, the community is not synced yet or the list changed underneath you; wait for
the community to go live, re-read and try again.

This read-then-replace sequence is not atomic: another curator's changes between `getPins` and `setPins` can be lost.
The signing-time head guard does not protect that earlier read; re-read before replacing and check the resulting list.

## Automatic upkeep

Members who may pin keep lists current in the background: they drop pins whose author deleted the message, refresh
entries to the newest edit and reseal lists after a private channel rotates. Upkeep is on by default; pass
`pinUpkeep: false` to `ConcordClient` (see [Client](./client)) to turn it off. Reading pins works the same either way.
