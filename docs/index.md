---
layout: home

hero:
  name: applesauce-concord
  text: Encrypted communities over Nostr
  tagline: Concord protocol (CORD-01 to CORD-08; CORD-07 key and transport primitives only) helpers, models and a reactive client, built on applesauce.
  actions:
    - theme: brand
      text: Get started
      link: /guide/getting-started
    - theme: alt
      text: Core concepts
      link: /guide/concepts
    - theme: alt
      text: Reference
      link: /reference/entrypoints

features:
  - title: End-to-end encrypted
    details: Every community document travels inside a gift wrap keyed from the community root. Relays only store opaque wraps.
  - title: Reactive client
    details: ConcordClient syncs many communities at once and exposes metadata, channels, members and messages as RxJS observables.
  - title: Layered and pure
    details: Use the protocol helpers, operations, factories, casts and models on their own, without the network stack.
  - title: Agent friendly
    details: The whole site is also published as plain markdown at /llms.txt and /llms-full.txt.
---
