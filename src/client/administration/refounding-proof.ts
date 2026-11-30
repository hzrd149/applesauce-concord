import { getEventHash } from "../../helpers/crypto-provider.ts";
import { hexToBytes } from "@noble/hashes/utils.js";
import { editionBinding } from "../../helpers/crypto.ts";
import { readEditionWire } from "../../helpers/edition-wire.ts";
import { GIFT_WRAP_KIND, PLAINTEXT_SEAL_KIND } from "../../helpers/gift-wrap.ts";
import { type ConcordKeys, deriveConcordKeys, type PlaneInfo } from "../../helpers/keys.ts";
import type { CommunityState, DecodedEvent, VerifiedControlHead } from "../../types.ts";
import type { ConcordEnvelopeStore } from "../storage/envelopes/store.ts";
import type {
  EnvelopeChange,
  EnvelopeQuery,
  EnvelopeScope,
  EnvelopeSource,
  StoredEnvelope,
} from "../storage/envelopes/database.ts";
import { StaleEnvelopeCursorError } from "../storage/envelopes/database.ts";
import { sourceKey } from "../storage/envelopes/evidence.ts";
import { explicitAncestors } from "../sync/historical.ts";
import {
  CORRECTION_CONTROL_PARTITION,
  historyEnvelopeSource,
  historyProofPartitions,
} from "../sync/history-evidence.ts";
import { decodeReceivedWrap } from "../sync/receive.ts";

type ProofStore = Pick<ConcordEnvelopeStore, "changes$" | "envelopes">;
const PAGE_ROWS = 24;
const PAGE_BYTES = 512 * 1024;
const CONTROL_ROWS = 2_048;
const CONTROL_BYTES = 16 * 1024 * 1024;
const WINNER_ROWS = 256;
const WINNER_BYTES = 8 * 1024 * 1024;

/** A bounded, operation-owned read lane; guards never query storage or decode candidate history. */
export interface RefoundingProofPort {
  open(signal: AbortSignal): RefoundingProof;
}

/** Reopened original envelopes and their synchronous freshness fence. */
export interface RefoundingProof {
  readonly signal: AbortSignal;
  watchControl(keys: readonly ConcordKeys[], expectedCompaction?: ReadonlySet<string>): Promise<void>;
  allowCompaction(next: ConcordKeys, ids: ReadonlySet<string>): Promise<void>;
  suspendControl(): void;
  revalidateControl(): Promise<void>;
  changedSelection(state: CommunityState): boolean;
  loadControl(keys: ConcordKeys, state: CommunityState): Promise<void>;
  /** Reopen both exact Control coordinates when the installed successor needs its predecessor fold. */
  restoreControl(
    current: ConcordKeys,
    predecessor: ConcordKeys,
    expectedCompaction: ReadonlySet<string>,
  ): Promise<DecodedEvent[]>;
  control(state: CommunityState): DecodedEvent[];
  evidence(): DecodedEvent[];
  winner(prior: ConcordKeys, address: string): Promise<DecodedEvent[]>;
  /** Recheck the durable winner partition after async work, before returning to the sync effect guard. */
  revalidateWinner(): Promise<void>;
  assertCurrent(): void;
  close(): void;
}

const CONTROL_PARTITIONS = ["control", CORRECTION_CONTROL_PARTITION];
type ControlRoute = { address: string; source: EnvelopeSource };
type ControlStamp = { revision: number; rows: Map<string, string> };

/** An incomplete or changed durable read requires retry, not abandonment of the signed pending operation. */
export class RefoundingProofRetryError extends Error {
  constructor(message: string, options?: ErrorOptions) {
    super(message, options);
  }
}

function controlRoute(keys: ConcordKeys): ControlRoute {
  const address = keys.control.pk;
  return { address, source: historyEnvelopeSource(keys, address, keys.planes.get(address)!) };
}

function selectedHeads(state: CommunityState): VerifiedControlHead[] {
  const verification = state.controlVerification;
  if (!verification || verification.communityId !== state.material.community_id) return [];
  if (verification.incomplete || (verification.activation && verification.suspended.size)) {
    throw new Error("refounding aborted: unresolved Control evidence");
  }
  return [...verification.heads.values(), ...verification.compactionSupport ?? []].filter((head) =>
    !verification.suspended.has(head.eid)
  );
}

function identity(head: VerifiedControlHead): string {
  const { eid, vsk, version, hash, prevHash, edition } = head;
  return JSON.stringify([eid, vsk, version, hash, prevHash, edition.author, edition.rumor.id, edition.seal?.id]);
}

function matchesHead(event: DecodedEvent, head: VerifiedControlHead, binding: string): boolean {
  const wire = readEditionWire(event, binding);
  return event.seal !== undefined && event.sealKind === PLAINTEXT_SEAL_KIND && event.author === head.edition.author &&
    event.rumor.id === head.edition.rumor.id && event.rumor.id === getEventHash(event.rumor) &&
    event.rumor.content === head.edition.rumor.content &&
    (!head.edition.seal || event.seal.id === head.edition.seal.id && event.seal.sig === head.edition.seal.sig) &&
    wire?.vsk === head.vsk && wire.eid === head.eid &&
    wire.prevHash === head.prevHash && wire.version === head.version && wire.hash === head.hash;
}

/** CORD-04 §1 and CORD-06 §§2–3: reopen exact Control seals and the accepted predecessor's root candidates. */
export function createRefoundingProofPort(store: ProofStore): RefoundingProofPort {
  return { open: (signal) => new EnvelopeRefoundingProof(store, signal) };
}

class EnvelopeRefoundingProof implements RefoundingProof {
  private readonly scope = new AbortController();
  private readonly subscription;
  private readonly stop;
  private readonly originals = new Map<string, DecodedEvent>();
  private readonly restoredByRumor = new Map<string, DecodedEvent[]>();
  private readonly controlWraps = new Set<string>();
  private readonly controlBudget = { rows: CONTROL_ROWS, bytes: CONTROL_BYTES, pages: CONTROL_ROWS };
  private readingControl = false;
  private controlWatch?: {
    routes: Map<string, ControlRoute>;
    allow: ReadonlySet<string>;
    stamps: Map<string, ControlStamp>;
    validating?: Promise<void>;
  };
  private winnerAddress?: string;
  private winnerSource?: string;
  private winnerRevision?: number;

  get signal(): AbortSignal {
    return this.scope.signal;
  }

  constructor(private readonly store: ProofStore, private readonly ownerSignal: AbortSignal) {
    this.stop = () => this.scope.abort(ownerSignal.reason);
    this.subscription = store.changes$.subscribe({
      next: (change) => this.changed(change),
      error: () => this.invalidate(),
      complete: () => this.invalidate(),
    });
    ownerSignal.addEventListener("abort", this.stop, { once: true });
    if (ownerSignal.aborted) this.stop();
  }

  private invalidate(): void {
    this.scope.abort(new RefoundingProofRetryError("refounding durable evidence changed; retry with current proof"));
  }

  private changed(change: EnvelopeChange): void {
    if (change.evidenceChanged === false) return;
    const { partition, type, wrapIds, wrapAddress, sourceKeys } = change;
    const control = !partition || partition === "control" || partition === CORRECTION_CONTROL_PARTITION;
    const watch = this.controlWatch;
    if (
      watch && control && (!sourceKeys || sourceKeys.some((source) => watch.routes.has(source))) &&
      (!wrapAddress || [...watch.routes.values()].some(({ address }) => address === wrapAddress)) &&
      !(type === "inserted" && wrapIds?.length && wrapIds.every((id) => watch.allow.has(id)))
    ) this.invalidate();
    if (
      control && type !== "inserted" &&
      (type === "reset" || this.readingControl || !wrapIds || wrapIds.some((id) => this.controlWraps.has(id)))
    ) this.invalidate();
    if (
      this.winnerAddress && (!partition || partition === "rekey") &&
      (!wrapAddress || wrapAddress === this.winnerAddress) &&
      (!sourceKeys || !this.winnerSource || sourceKeys.includes(this.winnerSource))
    ) this.invalidate();
  }

  assertCurrent(): void {
    this.scope.signal.throwIfAborted();
  }

  close(): void {
    this.subscription.unsubscribe();
    this.ownerSignal.removeEventListener("abort", this.stop);
    this.scope.abort();
  }

  async watchControl(keys: readonly ConcordKeys[], expectedCompaction: ReadonlySet<string> = new Set()): Promise<void> {
    this.assertCurrent();
    const routes = keys.map(controlRoute);
    this.controlWatch = {
      routes: new Map(routes.map((route) => [sourceKey(route.source), route])),
      allow: expectedCompaction,
      stamps: new Map(),
    };
    await this.revalidateControl();
  }

  async allowCompaction(next: ConcordKeys, ids: ReadonlySet<string>): Promise<void> {
    await this.revalidateControl();
    const watch = this.controlWatch;
    if (!watch) throw new Error("refounding Control proof unavailable");
    const route = controlRoute(next);
    const key = sourceKey(route.source);
    watch.allow = ids;
    if (!watch.routes.has(key)) {
      watch.routes.set(key, route);
      // The signed plan picked this successor before publication. A new exact-scope
      // edition on it is not interchangeable with any of the planned rewraps.
      for (const stamp of watch.stamps.values()) stamp.revision = -1;
      await this.revalidateControl();
    }
  }

  /** Cold verified network repair writes its own exact sources, then acquires a fresh durable fence. */
  suspendControl(): void {
    this.controlWatch = undefined;
    this.originals.clear();
    this.controlWraps.clear();
  }

  private async revision(partition: string): Promise<number> {
    const page = await this.store.envelopes(
      { wrapIds: [] },
      { partition },
      { limit: 1 },
      { priority: "authority", signal: this.scope.signal },
    );
    this.assertCurrent();
    return page.revision;
  }

  async revalidateControl(): Promise<void> {
    this.assertCurrent();
    const watch = this.controlWatch;
    if (!watch) return;
    try {
      // Up to eight publication slots can reach the same preflight concurrently.
      // Share the bounded in-flight probe instead of creating eight scans that
      // compete with each other's newly admitted compaction receipts.
      const validation = watch.validating ??= this.readControlStamps(watch).finally(() => {
        watch.validating = undefined;
      });
      await validation;
      this.assertCurrent();
    } catch (cause) {
      // A suspended or failed adapter read is not proof of changed authority;
      // it leaves the signed pending operation retryable.
      if (!this.scope.signal.aborted) {
        this.scope.abort(
          new RefoundingProofRetryError("refounding durable Control proof unavailable; retry with current proof", {
            cause,
          }),
        );
      }
      this.assertCurrent();
    }
  }

  private async readControlStamps(watch: NonNullable<EnvelopeRefoundingProof["controlWatch"]>): Promise<void> {
    const budget = { rows: CONTROL_ROWS, bytes: CONTROL_BYTES, pages: CONTROL_ROWS };
    const same = (a: Map<string, string>, b: Map<string, string>) =>
      a.size === b.size && [...a].every(([id, value]) => b.get(id) === value);
    partitionLoop: for (const partition of CONTROL_PARTITIONS) {
      let unsettled: Map<string, string> | undefined;
      for (let attempt = 0; attempt < 8; attempt++) {
        const revision = await this.revision(partition);
        const previous = watch.stamps.get(partition);
        if (revision === previous?.revision) continue partitionLoop;
        const rows = new Map<string, string>();
        try {
          for (const route of watch.routes.values()) {
            const exact = sourceKey(route.source);
            for await (const row of this.read({}, { partition, source: route.source }, budget)) {
              if (watch.allow.has(row.wrapId)) continue;
              const source = row.sources.find((source) => sourceKey(source) === exact);
              if (!source || row.wrapAddress !== route.address) this.invalidate();
              this.assertCurrent();
              rows.set(`${exact}:${row.wrapId}`, JSON.stringify(source));
            }
          }
        } catch (cause) {
          if (!(cause instanceof StaleEnvelopeCursorError)) throw cause;
          continue;
        }
        // Retried races might be relay-only observations or the operation's own
        // expected compaction. Compare only exact authority evidence after it settles.
        if (await this.revision(partition) !== revision) {
          // Sustained own compaction or judgment writes can keep moving the revision. Two consecutive complete
          // reads with the same exact evidence still prove it; other inserts and removals abort through changes$.
          // Stamp no revision, so the next validation always reads again.
          if (!unsettled || !same(unsettled, rows)) {
            unsettled = rows;
            continue;
          }
          if (previous && !same(rows, previous.rows)) this.invalidate();
          this.assertCurrent();
          watch.stamps.set(partition, { revision: -1, rows });
          continue partitionLoop;
        }
        if (previous && !same(rows, previous.rows)) this.invalidate();
        this.assertCurrent();
        watch.stamps.set(partition, { revision, rows });
        continue partitionLoop;
      }
      throw new Error("refounding durable Control proof changed during its replay budget");
    }
  }

  changedSelection(state: CommunityState): boolean {
    try {
      return selectedHeads(state).some((head) => !this.originals.has(identity(head)));
    } catch {
      return false;
    }
  }

  private async *read(
    query: EnvelopeQuery,
    scope: EnvelopeScope,
    budget: { rows: number; bytes: number; pages: number },
    observeRevision?: (revision: number) => void,
  ) {
    let cursor: string | undefined;
    do {
      this.assertCurrent();
      if (--budget.pages < 0) throw new Error("refounding durable evidence exceeds its replay budget");
      const page = await this.store.envelopes(
        query,
        scope,
        { limit: PAGE_ROWS, maxBytes: PAGE_BYTES, cursor },
        { priority: "authority", signal: this.scope.signal },
      );
      this.assertCurrent();
      if (page.changed) throw new StaleEnvelopeCursorError();
      observeRevision?.(page.revision);
      budget.rows -= page.rows.length;
      for (const row of page.rows) budget.bytes -= row.size;
      if (budget.rows < 0 || budget.bytes < 0) {
        throw new Error("refounding durable evidence exceeds its replay budget");
      }
      yield* page.rows;
      cursor = page.cursor;
    } while (cursor);
  }

  async loadControl(keys: ConcordKeys, state: CommunityState): Promise<void> {
    this.assertCurrent();
    const heads = selectedHeads(state);
    if (heads.length > CONTROL_ROWS) throw new Error("refounding Control heads exceed their replay budget");
    const routes = [keys.material, ...explicitAncestors(keys.material)].map((material) => {
      const route = material === keys.material ? keys : deriveConcordKeys(material, []);
      const address = route.control.pk;
      const info = route.planes.get(address)!;
      return { address, info, source: historyEnvelopeSource(route, address, info) };
    });
    const binding = editionBinding(hexToBytes(keys.material.community_id));
    this.readingControl = true;
    try {
      headLoop: for (const head of heads) {
        const id = identity(head);
        if (this.originals.has(id)) continue;
        const restored = this.restoredByRumor.get(head.edition.rumor.id)
          ?.find((event) => matchesHead(event, head, binding));
        if (restored) {
          this.controlWraps.add(restored.wrapId);
          this.originals.set(id, restored);
          continue;
        }
        for (const { address, info, source } of routes) {
          const exact = sourceKey(source);
          for (const partition of historyProofPartitions(info)) {
            for await (
              const row of this.read(
                { rumorId: head.edition.rumor.id, wrapAddress: address },
                { partition, planeType: "control", source },
                this.controlBudget,
              )
            ) {
              const original = reopen(row, address, exact, info);
              if (!matchesHead(original, head, binding)) continue;
              this.controlWraps.add(row.wrapId);
              this.originals.set(id, original);
              continue headLoop;
            }
          }
        }
      }
    } finally {
      this.readingControl = false;
    }
  }

  async restoreControl(
    current: ConcordKeys,
    predecessor: ConcordKeys,
    expectedCompaction: ReadonlySet<string>,
  ): Promise<DecodedEvent[]> {
    this.assertCurrent();
    const routes = [predecessor, current].map((keys) => {
      const address = keys.control.pk;
      const info = keys.planes.get(address)!;
      return { address, info, source: historyEnvelopeSource(keys, address, info) };
    });
    await this.watchControl([predecessor, current], expectedCompaction);
    const events: DecodedEvent[] = [];
    const seen = new Set<string>();
    for (const { address, info, source } of routes) {
      const exact = sourceKey(source);
      for (const partition of historyProofPartitions(info)) {
        for await (
          const row of this.read(
            { wrapAddress: address },
            { partition, planeType: "control", source },
            this.controlBudget,
          )
        ) {
          if (seen.has(row.wrapId)) continue;
          const event = reopen(row, address, exact, info);
          if (event.sealKind !== PLAINTEXT_SEAL_KIND) throw new Error("invalid durable Control seal");
          seen.add(row.wrapId);
          events.push(event);
          const prior = this.restoredByRumor.get(event.rumor.id);
          if (prior) prior.push(event);
          else this.restoredByRumor.set(event.rumor.id, [event]);
        }
      }
    }
    this.assertCurrent();
    return events;
  }

  control(state: CommunityState): DecodedEvent[] {
    this.assertCurrent();
    return selectedHeads(state).map((head) => {
      const original = this.originals.get(identity(head));
      if (!original) throw new Error(`refounding aborted: original control seal unavailable for ${head.eid}`);
      return original;
    });
  }

  evidence(): DecodedEvent[] {
    this.assertCurrent();
    return [...this.originals.values(), ...[...this.restoredByRumor.values()].flat()];
  }

  async winner(prior: ConcordKeys, address: string): Promise<DecodedEvent[]> {
    const info = prior.planes.get(address);
    if (info?.type !== "rekey" || prior.nextBaseRekey.key.pk !== address) {
      throw new Error("losing refounding winner route unavailable");
    }
    this.winnerAddress = address;
    const source = historyEnvelopeSource(prior, address, info);
    const exactSource = this.winnerSource = sourceKey(source);
    const events: DecodedEvent[] = [];
    for await (
      const row of this.read(
        { wrapAddress: address },
        { partition: "rekey", planeType: "rekey", source },
        { rows: WINNER_ROWS, bytes: WINNER_BYTES, pages: 32 },
        (revision) => {
          if (this.winnerRevision !== undefined && this.winnerRevision !== revision) this.invalidate();
          this.assertCurrent();
          this.winnerRevision = revision;
        },
      )
    ) {
      events.push(reopen(row, address, exactSource, info));
    }
    this.assertCurrent();
    return events;
  }

  async revalidateWinner(): Promise<void> {
    this.assertCurrent();
    if (this.winnerRevision === undefined) throw new Error("losing refounding winner evidence unavailable");
    // A zero-ID read obtains the adapter revision without walking or decoding its candidate rows.
    const { revision } = await this.store.envelopes(
      { wrapIds: [] },
      { partition: "rekey" },
      { limit: 1 },
      { priority: "authority", signal: this.scope.signal },
    );
    if (revision !== this.winnerRevision) this.invalidate();
    this.assertCurrent();
  }
}

function matchesSource(row: StoredEnvelope, address: string, exactSource: string): boolean {
  return row.wrapKind === GIFT_WRAP_KIND && row.wrap.kind === GIFT_WRAP_KIND && row.wrapAddress === address &&
    row.wrap.pubkey === address && row.wrapId === row.wrap.id &&
    row.sources.some((source) => sourceKey(source) === exactSource);
}

function reopen(row: StoredEnvelope, address: string, exactSource: string, info: PlaneInfo): DecodedEvent {
  if (!matchesSource(row, address, exactSource)) throw new Error("invalid durable Refounding proof provenance");
  const event = decodeReceivedWrap(structuredClone(row.wrap), info);
  if (
    !event?.seal || event.seal.id !== row.seal.id || event.seal.sig !== row.seal.sig ||
    event.rumor.id !== row.rumorId
  ) throw new Error("invalid durable Refounding proof envelope");
  return event;
}
