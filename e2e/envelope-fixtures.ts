import type { NostrEvent, Rumor } from "applesauce-core/helpers/event";
import { type Filter, matchFilter } from "applesauce-core/helpers/filter";
import type { RelayPool } from "applesauce-relay";
import type { ISigner } from "applesauce-signers";
import { filter, firstValueFrom, isObservable, merge, Subject } from "rxjs";
import type { ConcordCommunity } from "../src/client/community.ts";
import type {
  ConcordEnvelopeDatabase,
  ConcordEnvelopeDatabaseFactory,
  EnvelopeQuery,
  EnvelopeScope,
  StoredEnvelope,
} from "../src/client/storage/envelopes/database.ts";
import { createMemoryEnvelopeDatabaseFactory } from "../src/client/storage/envelopes/memory/database.ts";
import { deriveConcordKeys, wrapForTarget, type WrapTarget } from "../src/helpers/keys.ts";
import type { JoinMaterial, RumorTemplate } from "../src/types.ts";

const feeds = new WeakMap<RelayPool, (event: NostrEvent) => void>();

/** Fake incoming relay events use the real subscription filters and never masquerade as local echo. */
export function liveFixture(pool: RelayPool): (event: NostrEvent) => void {
  const existing = feeds.get(pool);
  if (existing) return existing;
  const incoming = new Subject<NostrEvent>();
  const original = pool.subscription.bind(pool);
  pool.subscription = (relays, filters, opts) => {
    const source = original(relays, filters, opts);
    if (typeof filters === "function" || isObservable(filters)) return source;
    return merge(source, incoming.pipe(filter((event) => [filters].flat().some((query) => matchFilter(query, event)))));
  };
  const deliver = (event: NostrEvent) => incoming.next(event);
  feeds.set(pool, deliver);
  return deliver;
}

/** Build an authenticated fixture without needing a client publishing API or private implementation state. */
export async function signedPlaneFixture(
  material: JoinMaterial,
  signer: ISigner,
  target: WrapTarget,
  draft: RumorTemplate,
): Promise<{ wrap: NostrEvent; rumorId: string }> {
  return await wrapForTarget(
    deriveConcordKeys(
      material,
      target.plane === "channel"
        ? [{
          channel_id: target.channelId,
          name: "",
          private: material.channels.some(({ id }) => id === target.channelId),
        }]
        : [],
    ),
    target,
    signer,
    draft,
    { plaintext: target.plane === "control" ? true : undefined },
  );
}

/** Fixture-side access to the same durable database scoped by the tested account and community. */
export function testEnvelopes(
  decorate?: (db: ConcordEnvelopeDatabase) => void,
): {
  factory: ConcordEnvelopeDatabaseFactory;
  rows(
    community: Pick<ConcordCommunity, "pubkey" | "communityId">,
    partition: string,
    query?: EnvelopeQuery,
    scope?: Omit<EnvelopeScope, "partition">,
  ): Promise<StoredEnvelope[]>;
} {
  const factory = createMemoryEnvelopeDatabaseFactory();
  return {
    factory: (account, community) => {
      const db = factory(account, community);
      decorate?.(db);
      return db;
    },
    async rows(
      community: Pick<ConcordCommunity, "pubkey" | "communityId">,
      partition: string,
      query: EnvelopeQuery = {},
      scope: Omit<EnvelopeScope, "partition"> = {},
    ) {
      const db = factory(community.pubkey, community.communityId);
      try {
        return (await db.envelopes(query, { ...scope, partition }, { limit: 128 })).rows;
      } finally {
        await db.close();
      }
    },
  };
}

/** Park matching durable writes at the adapter boundary without bypassing authenticated ingress. */
export function beforeEnvelopeWrite(
  db: ConcordEnvelopeDatabase,
  before: (rows: readonly StoredEnvelope["wrap"][], content: readonly string[]) => Promise<void> | void,
): void {
  const put = db.put.bind(db);
  db.put = async (rows, lease) => {
    await before(rows.map(({ wrap }) => wrap), rows.map(({ rumor }) => rumor.content));
    await put(rows, lease);
  };
  const transition = db.transition.bind(db);
  db.transition = async (change, lease, current) => {
    if (change.put?.length) {
      await before(change.put.map(({ wrap }) => wrap), change.put.map(({ rumor }) => rumor.content));
    }
    return await transition(change, lease, current);
  };
}

/** Take a settled channel query after its provisional empty emission. */
export async function channelRumors(
  community: ConcordCommunity,
  channelId: string,
  filters: Filter[] = [{}],
): Promise<Rumor[]> {
  const channel = community.getChannel(channelId);
  if (!channel) return [];
  const page = await firstValueFrom(channel.timelineWindow$(filters).pipe(filter((window) => !window.provisional)), {
    defaultValue: undefined,
  });
  return page?.rows ?? [];
}
