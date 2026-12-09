# End-to-end tests

Workflow tests that drive `ConcordClient`, `ConcordCommunity` and channel handles against fake relay pools and in-memory
storage. Each folder covers one feature area; module-level tests live in `src/**/__tests__/` instead.

Run them all with `deno task test:e2e`, one area with `deno task test e2e/<area>/`, or one file with
`deno task test e2e/<area>/<file>.test.ts --filter "text"`.

## Areas

- `authority/` — Control authority and Roles v2: readiness and durability of authority across re-reads and failed
  writes, signed role snapshots and workflows, streaming writer verdicts and take-back, stale material references, and
  safe material transitions.
- `bans/` — Banlist writes: batch bans, serialized and rate-limited editions, rank checks, and re-healing bans lost to
  concurrent heads across restarts and devices.
- `channels/` — Channel handles: categories and sidebar moves, forum posts and view modes, private channels and their
  status, private history after a channel goes public, community-wide local reply routing, library-encrypted attachments
  on messages and thread replies, typing/voice ephemerals, and pins.
- `client/` — `ConcordClient` as a whole: community management and joins (`client.test.ts`), owned lifecycle and
  disposal, creation recovery beside silent publishing peers, leaving dissolved communities with persistent terminal
  evidence, background diagnostics, and per-account envelope storage and erasure.
- `community/` — the broad `ConcordCommunity` suite: reads, permissions, wire conformance, relay extras, scoped AUTH and
  publish answerability, and upload routing to community media servers.
- `community-list/` — the Community List: offline writes and retries, restart and repack recovery, mirror hydration,
  memberships, and model-based interleaving tests (`sync.model.test.ts`).
- `expiration/` — envelope expiry, purge timers and scheduled purges (CORD-08).
- `invites/` — direct invites, re-invites across epochs and the network policy on joins.
- `protocol/` — wire-level round trips: a full gift-wrap genesis-to-tamper walk and document conformance through the
  client.
- `publishing/` — guarded publication: local admission versus relay acceptance, caller cancellation and committed
  multi-step actions, and stage-labelled required publishes.
- `refounding/` — Refounding: discarding stored records, repairing a losing Refounding on restart, and receive races.
- `relays/` — relay sets: client extra relays, community metadata relay migration, and the community's own relays versus
  the relays it dials after a fresh join or a widened network policy.
- `sync/` — current-first and multi-epoch startup, exact-pin recovery beside stalled peers, deep correction, archive
  retries, independent channel acquisition policies and client-wide catchup admission, community and late-writer reads
  beside unfinished peers, membership replay, privacy-safe startup timing across retained/empty caches and
  healthy/silent/AUTH peers, channel-write readiness before peer completion, cold replay from durable envelopes, and the
  cold Control benchmark (`control-cold.bench.ts`, run with `deno bench`).

`fixtures/` holds shared envelope and plane fixtures; it contains no tests.
