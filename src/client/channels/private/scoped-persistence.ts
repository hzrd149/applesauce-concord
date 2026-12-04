import type { NostrEvent } from "applesauce-core/helpers/event";
import { getSeenRelays } from "applesauce-core/helpers/relays";
import { rumorExpiration } from "../../../helpers/expiration.ts";
import type { PlaneInfo } from "../../../helpers/keys.ts";
import type { DecodedEvent } from "../../../types.ts";
import { envelopeFromDecoded, sourceKey } from "../../storage/envelopes/evidence.ts";
import type { ConcordEnvelopePartition } from "../../storage/envelopes/store.ts";
import { projectSources, sourceAdmission } from "../../storage/envelopes/projection.ts";
import type { PrivateChannelBans } from "./bans.ts";
import { envelopeSources } from "./planes.ts";
import type { PrivateChannelScope } from "./scope.ts";
import type { PrivateChannelState } from "./state.ts";
import { committedRow } from "../../storage/envelopes/committed-row.ts";
import type { StoredEnvelope } from "../../storage/envelopes/database.ts";

/** Persistence outcome and its final committed row, when available without confirmation. */
export interface PrivatePersistenceResult {
  status: "stored" | "duplicate" | false;
  row?: StoredEnvelope | null;
}

/** What {@link PrivateScopedPersistence} stores into and judges holds against. */
export interface PrivateScopedPersistenceOptions extends Pick<PrivateChannelScope, "channelId" | "authority"> {
  /** The generation partition scoped evidence is persisted in. */
  readonly partition: Pick<ConcordEnvelopePartition, "lease" | "add" | "envelopes" | "transition">;
  readonly state: Readonly<Pick<PrivateChannelState, "readable">>;
  /** Plain-channel ban snapshots a held row is judged against before promotion. */
  readonly bans: Pick<PrivateChannelBans, "bans" | "settledBans" | "gated">;
}

/** Builds source-scoped envelopes for one private channel and persists them with a fenced disposition. */
export class PrivateScopedPersistence {
  /** @param options Where evidence is stored and what holds are judged against. */
  constructor(private readonly options: PrivateScopedPersistenceOptions) {}

  /** The scoped envelope for a verified wrap, or undefined when no current source opens it. */
  envelope(
    info: PlaneInfo,
    decoded: DecodedEvent,
    wrap: NostrEvent,
  ): ReturnType<typeof envelopeFromDecoded> | undefined {
    const { channelId, authority, partition } = this.options;
    const sources = envelopeSources(channelId, authority.value, info, wrap);
    if (!sources.length) return;
    const expiration = info.type === "channel" ? rumorExpiration(decoded.rumor) : undefined;
    return envelopeFromDecoded(
      partition.lease.partition,
      wrap,
      decoded,
      {
        ...info,
        channelId,
        readAddress: info.type === "channel" ? info.readAddress ?? wrap.pubkey : undefined,
      },
      sources,
      [...getSeenRelays(wrap) ?? []].map((url) => ({ url, type: "returned" as const })),
      expiration === undefined ? undefined : { expiresAt: expiration },
    );
  }

  /**
   * Persist verified evidence. Without a `disposition` it is stored as authority evidence; otherwise it is admitted as
   * `history` or `held` in a transition fenced on readability, `validate` and the ban snapshot a hold was judged with.
   *
   * @returns `"stored"` for a new admission, `"duplicate"` when already held or admitted, `false` when refused.
   */
  async persist(
    info: PlaneInfo,
    decoded: DecodedEvent,
    wrap: NostrEvent,
    disposition?: "history" | "held",
    silent = false,
    validate: () => boolean = () => true,
  ): Promise<"stored" | "duplicate" | false> {
    return (await this.persistWithRow(info, decoded, wrap, disposition, silent, validate)).status;
  }

  /** Persist and carry final transaction effects to durable-input consumers. */
  async persistWithRow(
    info: PlaneInfo,
    decoded: DecodedEvent,
    wrap: NostrEvent,
    disposition?: "history" | "held",
    silent = false,
    validate: () => boolean = () => true,
  ): Promise<PrivatePersistenceResult> {
    const { partition, state, bans: snapshots } = this.options;
    const envelope = this.envelope(info, decoded, wrap);
    if (!envelope) return { status: false };
    if (!disposition) {
      const result = await partition.add(envelope, { priority: "authority" });
      if (result.status !== "durable") {
        throw new Error(`Private channel envelope persistence ${result.status}: ${result.operationId}`);
      }
      return { status: "stored" };
    }
    const [prior] = (await partition.envelopes({ wrapIds: [wrap.id] }, { limit: 1 })).rows;
    if (!state.readable() || !validate()) return { status: false };
    const bans = snapshots.bans;
    const settledBans = snapshots.settledBans;
    const hold = prior?.projection.disposition === "held" &&
      ((snapshots.gated && !settledBans) || bans.has(decoded.author) || settledBans?.has(decoded.author));
    const admitted = hold ? "held" : disposition;
    const existing = new Set(prior?.sources.map(sourceKey));
    const updates = envelope.sources.flatMap((source) => {
      const old = prior && sourceAdmission(prior, source);
      if (old?.disposition === "history" || old?.disposition === admitted) return [];
      return [{
        sourceKey: sourceKey(source),
        disposition: admitted,
        admittedHistory: admitted === "history" || old?.admittedHistory,
        silent: admitted === "history" && (silent || !!prior),
      }];
    });
    if (!updates.length) {
      const result = await partition.add(envelope);
      if (result.status !== "durable") {
        throw new Error(`Private channel envelope persistence ${result.status}: ${result.operationId}`);
      }
      return { status: "duplicate" };
    }
    const projection = projectSources(prior, updates);
    const expectedSourceRevision = prior
      ? prior.sourceRevision + Number(envelope.sources.some((source) => !existing.has(sourceKey(source))))
      : 0;
    const result = await partition.transition({
      put: [envelope],
      mark: [{
        wrapId: wrap.id,
        expectedRevision: prior?.projection.judgmentRevision ?? 0,
        expectedSourceRevision,
        projection,
      }],
    }, {
      stillCurrent: () =>
        state.readable() && validate() &&
        (prior?.projection.disposition !== "held" || admitted !== "history" ||
          (snapshots.bans === bans && snapshots.settledBans === settledBans)),
    });
    if (
      result.status !== "applied" ||
      result.evicted.some(({ partition: name, wrapId }) => name === partition.lease.partition && wrapId === wrap.id)
    ) return { status: false, row: null };
    return {
      status: prior || admitted === "held" ? "duplicate" : "stored",
      row: committedRow(result, partition.lease, wrap.id),
    };
  }
}
