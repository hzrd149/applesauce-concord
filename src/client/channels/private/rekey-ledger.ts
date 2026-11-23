import { hexToBytes } from "@noble/hashes/utils.js";
import type { NostrEvent } from "applesauce-core/helpers/event";
import { GIFT_WRAP_KIND } from "../../../helpers/gift-wrap.ts";
import type { ChannelRekeyOutcome, PlaneInfo } from "../../../helpers/keys.ts";
import { deriveChannelKeys } from "../../../helpers/keys.ts";
import { checkContinuity, groupRotations, parseRekeyResult } from "../../../helpers/rekey.ts";
import type { ChannelKey, DecodedEvent, JoinMaterial } from "../../../types.ts";
import type { ValueStream } from "../../runtime/value-stream.ts";
import { type EnvelopeSource, StaleEnvelopeCursorError } from "../../storage/envelopes/database.ts";
import { decodedFromEnvelope } from "../../storage/envelopes/evidence.ts";
import type { ConcordEnvelopePartition } from "../../storage/envelopes/store.ts";
import type { PrivateChannelAuthority } from "../private-channel.ts";
import type { PrivateChannelJobs } from "./jobs.ts";
import {
  channelPlane,
  envelopeSources,
  rekeyAuthorityCoordinate,
  rekeyMaterial,
  rekeySources,
  sameRekeySources,
} from "./planes.ts";
import type { PrivateChannelState } from "./state.ts";

/** Resident retained Rekey evidence: at most this many wraps... */
export const PRIVATE_REKEY_LIMIT = 1024;
/** ...and at most this many bytes of them. */
export const PRIVATE_REKEY_BYTES: number = 8 * 1024 * 1024;
/** Verified competing Rekeys awaiting the write queue before admission coverage is declared incomplete. */
const INCOMING_REKEY_LIMIT = 128;
/** Accepted roots one Rekey wrap may be provenance-bound to. */
const REKEY_ROOT_LIMIT = 64;

/** What a {@link PrivateRekeyLedger} reads and reports through. */
export interface PrivateRekeyLedgerOptions {
  readonly channelId: string;
  /** The community authority; `.value` is read at every decision. */
  readonly authority: ValueStream<PrivateChannelAuthority>;
  /** The generation partition durable Rekey evidence is replayed from. */
  readonly partition: Pick<ConcordEnvelopePartition, "envelopes">;
  /** The engine's lifecycle flags and accepted key. */
  readonly state: Readonly<Pick<PrivateChannelState, "disposed" | "historical" | "activeChannelKey" | "channelKey">>;
  /** Tracks replay jobs so drain() awaits them. */
  readonly jobs: Pick<PrivateChannelJobs, "track">;
  /** Retry the rotation decision; retained evidence changed. */
  readonly notify: () => void;
  /** Report a non-fatal background failure. */
  readonly failed: (cause: unknown) => void;
}

/**
 * Retained forward Rekey evidence for one private channel: the bounded resident set, each wrap's accepted-root
 * provenance, verified competing evidence that still fences irreversible actions, and the revision every rotation
 * decision is rechecked against.
 */
export class PrivateRekeyLedger {
  private readonly events = new Map<string, DecodedEvent>();
  private readonly provenance = new Map<string, Set<string>>();
  private readonly sizes = new Map<string, number>();
  private bytes = 0;
  private rekeyRevision = 0;
  private rekeyExhausted = false;
  private pending = 0;
  private readonly incoming = new Map<string, string>();
  private hydration?: { coordinate: string; job: Promise<void> };

  /** @param options What the ledger reads and reports through. */
  constructor(private readonly options: PrivateRekeyLedgerOptions) {}

  /** Bumped on every change to retained or pending evidence. */
  get revision(): number {
    return this.rekeyRevision;
  }

  /** Evidence was lost to a limit or failure, so authority is incomplete until the key moves. */
  get exhausted(): boolean {
    return this.rekeyExhausted;
  }

  /** Irreversible actions must wait: evidence is incomplete or verified competing evidence has not been retained. */
  fenced(): boolean {
    return this.rekeyExhausted || this.incoming.size > 0;
  }

  /** A rotation decision must wait for in-flight persistence, replay or competing evidence. */
  blocked(): boolean {
    return this.rekeyExhausted || this.pending > 0 || this.hydration !== undefined || this.incoming.size > 0;
  }

  /** The accepted root and proven ancestors Rekey authority keys on. */
  material(): JoinMaterial {
    return rekeyMaterial(this.options.authority.value);
  }

  /** The exact accepted authority roots, as one comparable coordinate. */
  coordinate(material: JoinMaterial = this.material()): string {
    return rekeyAuthorityCoordinate(material);
  }

  /** The forward Rekey addresses of `key`. */
  sources(key: ChannelKey, material: JoinMaterial = this.material()): Set<string> {
    return rekeySources(key, material);
  }

  /** Retained evidence on `key`'s forward addresses bound to a currently accepted root. */
  relevant(key: ChannelKey, material: JoinMaterial = this.material()): DecodedEvent[] {
    const sources = this.sources(key, material);
    const authority = new Set<string>(JSON.parse(this.coordinate(material)));
    return [...this.events.values()].filter(({ wrapId, wrapAuthor }) =>
      wrapAuthor && sources.has(wrapAuthor) &&
      [...this.provenance.get(wrapId) ?? []].some((rootId) => authority.has(rootId))
    );
  }

  /** Bind only the selected CORD-06 winner's complete set to the accepted root, never a sibling or a held-only address. */
  winningProof(
    from: ChannelKey,
    winner: Extract<ChannelRekeyOutcome, { kind: "adopt" }>,
  ): { rekeyAuthor: string; chunks: string } | undefined {
    const { nextRekey } = deriveChannelKeys(this.material(), from);
    const rekeyAuthor = nextRekey[0]?.key.pk;
    if (!rekeyAuthor) return;
    const epoch = BigInt(from.epoch);
    const key = hexToBytes(from.key);
    const scoped = this.relevant(from).flatMap((decoded) => {
      if (decoded.author !== winner.rotator || !nextRekey.some(({ key }) => key.pk === decoded.wrapAuthor)) return [];
      const parsed = parseRekeyResult(decoded);
      return parsed.kind === "parsed" && parsed.value.scopeIdHex === from.id.toLowerCase() &&
          parsed.value.newEpoch === BigInt(winner.next.epoch)
        ? [parsed.value]
        : [];
    });
    const set = groupRotations(scoped).find((candidate) =>
      candidate.complete && checkContinuity(candidate, epoch, key).ok
    );
    if (!set) return;
    const chunks = [...set.chunks.values()].map((chunk) => chunk.wrapId).sort();
    if (chunks.some((id) => this.events.get(id)?.wrapAuthor !== rekeyAuthor)) return;
    return { rekeyAuthor, chunks: chunks.join(",") };
  }

  /** Whether `decoded` is a continuous Rekey from the accepted key to its next epoch. */
  boundForward(decoded: DecodedEvent): boolean {
    const active = this.options.state.activeChannelKey;
    if (!active) return false;
    const epoch = BigInt(active.epoch);
    const parsed = parseRekeyResult(decoded);
    return parsed.kind === "parsed" && parsed.value.scopeIdHex === this.options.channelId.toLowerCase() &&
      parsed.value.newEpoch === epoch + 1n &&
      checkContinuity(parsed.value, epoch, hexToBytes(active.key)).ok;
  }

  /** Already-verified competing evidence must fence irreversible actions before it reaches the write queue. */
  noteIncoming(info: PlaneInfo, decoded: DecodedEvent, wrap: NostrEvent): void {
    const { state } = this.options;
    if (
      wrap.kind !== GIFT_WRAP_KIND || info.type !== "rekey" || !decoded.wrapAuthor ||
      state.disposed || state.historical ||
      this.incoming.has(decoded.wrapId) ||
      !this.boundForward(decoded)
    ) return;
    const prior = this.provenance.get(decoded.wrapId);
    if (
      prior &&
      envelopeSources(this.options.channelId, this.options.authority.value, info, wrap).every(({ rootId }) =>
        prior.has(rootId)
      )
    ) return;
    if (this.incoming.size >= INCOMING_REKEY_LIMIT) {
      this.rekeyExhausted = true;
      this.rekeyRevision++;
      this.options.failed(new Error("Private Rekey admission coverage is incomplete"));
      return;
    }
    this.incoming.set(decoded.wrapId, decoded.wrapAuthor);
    this.rekeyRevision++;
  }

  /**
   * Release a competing wrap once it was routed or dropped.
   *
   * @returns Whether it was still fencing.
   */
  releaseIncoming(wrapId: string): boolean {
    return this.incoming.delete(wrapId);
  }

  /** Drop competing evidence on addresses the accepted key no longer listens on. */
  retainIncoming(authors: ReadonlySet<string>): void {
    for (const [id, author] of this.incoming) {
      if (!authors.has(author)) this.incoming.delete(id);
    }
  }

  /**
   * Persist then retain one routed Rekey; a decision waits while it is pending, and a failure marks evidence
   * incomplete.
   *
   * @param decoded The verified Rekey.
   * @param origins The accepted roots it was sent under.
   * @param persist Stores the wrap durably; false skips retention.
   * @param stillRekey Rechecks that its address is still a forward Rekey address after persistence.
   */
  async admit(
    decoded: DecodedEvent,
    origins: readonly EnvelopeSource[],
    persist: () => Promise<unknown>,
    stillRekey: () => boolean,
  ): Promise<void> {
    this.pending++;
    this.rekeyRevision++;
    try {
      if (!await persist()) return;
      if (stillRekey()) this.note(decoded, origins);
    } catch (error) {
      this.rekeyExhausted = true;
      throw error;
    } finally {
      this.pending--;
      this.rekeyRevision++;
      this.options.notify();
    }
  }

  /**
   * Keep only evidence on the newly accepted key's forward addresses, then replay durable evidence for it.
   *
   * @param next The newly installed key.
   * @returns The replay.
   */
  rebase(next: ChannelKey): Promise<void> {
    const sources = this.sources(next);
    for (const [id, row] of this.events) {
      if (!row.wrapAuthor || !sources.has(row.wrapAuthor)) {
        this.events.delete(id);
        this.provenance.delete(id);
        this.bytes -= this.sizes.get(id) ?? 0;
        this.sizes.delete(id);
      }
    }
    this.rekeyExhausted = false;
    return this.restore();
  }

  /** Forget every retained and competing Rekey: forward authority ended. */
  clear(): void {
    this.events.clear();
    this.provenance.clear();
    this.sizes.clear();
    this.bytes = 0;
    this.incoming.clear();
  }

  /** Replay only exact, currently accepted authority sources, within the resident rekey budget. */
  restore(): Promise<void> {
    const { partition, state, channelId, authority } = this.options;
    if (state.historical || state.disposed) return Promise.resolve();
    const key = state.channelKey;
    const sources = this.sources(key);
    const coordinate = this.coordinate();
    const hydration = JSON.stringify([`${key.epoch}:${key.key}`, coordinate, [...sources].sort()]);
    const stillCurrent = () =>
      !state.disposed && !state.historical && key === state.channelKey && coordinate === this.coordinate();
    if (this.hydration) {
      return this.hydration.coordinate === hydration
        ? this.hydration.job
        : this.hydration.job.then(() => this.restore());
    }
    const job = this.options.jobs.track((async () => {
      for (const address of sources) {
        let cursor: string | undefined;
        let restarts = 0;
        for (;;) {
          if (!stillCurrent()) return;
          try {
            const page = await partition.envelopes(
              { wrapAddress: address },
              { limit: 64, cursor },
              { planeType: "rekey" },
              { priority: "authority" },
            );
            cursor = page.cursor;
            for (const row of page.rows) {
              if (!stillCurrent()) return;
              const info = channelPlane(authority.value, state.channelKey, row.wrapAddress);
              if (info?.type !== "rekey") continue;
              const current = envelopeSources(channelId, authority.value, info, row.wrap);
              if (row.sources.some((source) => current.some((allowed) => allowed.rootId === source.rootId))) {
                this.note(decodedFromEnvelope(row), row.sources);
              }
            }
            if (!cursor) break;
          } catch (error) {
            if (!(error instanceof StaleEnvelopeCursorError) || restarts++ >= 3) throw error;
            cursor = undefined;
            continue;
          }
        }
      }
    })());
    this.hydration = { coordinate: hydration, job };
    void job.catch(() => {
      if (stillCurrent()) this.rekeyExhausted = true;
    }).finally(() => {
      if (this.hydration?.job === job) {
        this.hydration = undefined;
        this.options.notify();
      }
    }).catch(() => {});
    return job;
  }

  /** Whether two Rekey address sets are equal. */
  static sameSources(a: ReadonlySet<string>, b: ReadonlySet<string>): boolean {
    return sameRekeySources(a, b);
  }

  private note(decoded: DecodedEvent, sources: readonly EnvelopeSource[]): void {
    const roots = new Set(this.provenance.get(decoded.wrapId));
    const before = roots.size;
    for (const { rootId } of sources) roots.add(rootId);
    if (roots.size === before) return;
    if (roots.size > REKEY_ROOT_LIMIT) {
      this.rekeyExhausted = true;
      this.rekeyRevision++;
      throw new Error("Private Rekey source limit reached; authority incomplete");
    }
    if (!this.events.has(decoded.wrapId)) {
      const size = new TextEncoder().encode(JSON.stringify(decoded)).byteLength;
      if (this.events.size >= PRIVATE_REKEY_LIMIT || size > PRIVATE_REKEY_BYTES - this.bytes) {
        this.rekeyExhausted = true;
        this.rekeyRevision++;
        throw new Error("Private Rekey evidence limit reached; authority incomplete");
      }
      this.sizes.set(decoded.wrapId, size);
      this.bytes += size;
    }
    this.provenance.set(decoded.wrapId, roots);
    this.rekeyRevision++;
    this.events.set(decoded.wrapId, decoded);
    this.options.notify();
  }
}
