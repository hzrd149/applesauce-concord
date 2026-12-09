---
layout: home

hero:
  name: "@applesauce/concord"
  text: Encrypted communities over Nostr
  tagline: End-to-end encrypted Nostr communities with a reactive client and protocol helpers, built on applesauce.
  actions:
    - theme: brand
      text: Build a chat app
      link: /guide/getting-started
    - theme: alt
      text: Use the CLI
      link: /guide/cli
    - theme: alt
      text: Reference
      link: /reference/entrypoints

features:
  - title: End-to-end encrypted
    details: Every community document travels inside a gift wrap keyed from the community root. Relays only store opaque wraps.
  - title: Reactive client
    details: ConcordClient syncs many communities at once and exposes metadata, channels, members and messages as RxJS observables.
  - title: Layered and pure
    details: Use the protocol helpers, operations, factories and casts on their own, without the network stack.
  - title: Agent friendly
    details: The whole site is also published as plain markdown at /llms.txt and /llms-full.txt.
---
