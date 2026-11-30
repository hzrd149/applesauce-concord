// CORD-02 §§6, 8: verified metadata relay migration and the Control mirror that copies already verified wraps to the
// newly adopted relays. Owned by CurrentSync; overlap relays are session-only.
import { sameRelaySet } from "../../helpers/relays.ts";
import type { DecodedEvent, JoinMaterial } from "../../types.ts";
import type { ValueStream } from "../runtime/value-stream.ts";
import { sameMaterialCoordinate } from "./root-coordinate.ts";
import { BehaviorSubject, type Observable } from "rxjs";

/** Current relay-set adoption and verified Control-copy failures. */
export interface ConcordRelayMigrationStatus {
  readonly adoptionError?: unknown;
  /** Cleared only by a complete successful replay, not a successful unrelated wrap. */
  readonly mirrorError?: unknown;
}

const MAX_MIGRATION_RELAYS = 32;
const MAX_MIRROR_WRAPS = 64;

/** The community side of a relay migration. */
export interface CurrentRelayMigration {
  protocolRelays: () => string[];
  metadataVersion: () => unknown;
  adopt: (
    initial: JoinMaterial,
    relays: string[],
    proofCurrent: () => boolean,
    installed: () => void,
  ) => Promise<boolean>;
  controlEvidence: () => Iterable<DecodedEvent>;
  publish: (event: DecodedEvent, relays: string[]) => Promise<void>;
}

/** What a {@link RelayMigration} reads from its owning current sync. */
export interface RelayMigrationOptions {
  port: CurrentRelayMigration;
  /** Aborted when the owning sync seals. */
  signal: AbortSignal;
  /** Committed material. */
  material$: ValueStream<JoinMaterial>;
  /** Whether accepted-current authority is live. */
  live: () => boolean;
  /** Reopen reads after the protocol relay set changed. */
  refresh: () => void;
  /** A failed adoption or mirror publish. */
  report: (cause: unknown) => void;
}

/** Serial relay-set adoption and Control mirroring: at most one adoption and one mirror pump run at a time. */
export class RelayMigration {
  readonly #status = new BehaviorSubject<ConcordRelayMigrationStatus>({});
  readonly status$: Observable<ConcordRelayMigrationStatus> = this.#status.asObservable();
  readonly #options: RelayMigrationOptions;
  readonly #overlap = new Set<string>();
  readonly #mirrorRelays = new Set<string>();
  readonly #mirrorPending = new Map<string, DecodedEvent>();
  #mirrorReplay = false;
  #mirrorWork?: Promise<void>;
  #migrationWork?: Promise<void>;
  #migrationNext?: { relays: string[]; metadata: unknown; material: JoinMaterial };

  constructor(options: RelayMigrationOptions) {
    this.#options = options;
  }

  /** Previous protocol relays still read during this session. */
  get overlapRelays(): ReadonlySet<string> {
    return this.#overlap;
  }

  /** CORD-02 §6, §8: verified metadata sets the protocol list; overlap is session-only. */
  adopt(relays: string[]): void {
    const { port, signal, live, material$ } = this.#options;
    if (signal.aborted || !live()) return;
    const material = material$.value;
    if (sameRelaySet(relays, material.relays)) return;
    this.#migrationNext = { relays: [...relays], metadata: port.metadataVersion(), material };
    this.#pumpMigration();
  }

  /** CORD-02 §6: mirror an already verified wrap, not a newly signed rumor. */
  mirror(event: DecodedEvent): void {
    if (!this.#mirrorRelays.size || this.#options.signal.aborted) return;
    if (this.#mirrorPending.size < MAX_MIRROR_WRAPS) this.#mirrorPending.set(event.wrapId, event);
    else this.#mirrorReplay = true; // Recover by re-iterating owning evidence, not retaining an extra wrap queue.
    this.#pumpMirror();
  }

  /** Drop queued work on seal; already running work observes the aborted signal. */
  seal(): void {
    this.#migrationNext = undefined;
    this.#mirrorPending.clear();
    this.#mirrorReplay = false;
    this.#status.complete();
  }

  /** Await the running adoption and mirror pumps. */
  async drain(): Promise<void> {
    await Promise.allSettled([this.#migrationWork, this.#mirrorWork]);
  }

  #pumpMigration(): void {
    const { port, signal, material$, live } = this.#options;
    if (this.#migrationWork || !this.#migrationNext || signal.aborted) return;
    const { relays, material, metadata } = this.#migrationNext;
    this.#migrationNext = undefined;
    const previous = port.protocolRelays();
    const stillCurrent = () =>
      !signal.aborted && live() && sameMaterialCoordinate(material, material$.value) &&
      metadata === port.metadataVersion();
    this.#migrationWork = Promise.resolve().then(async () => {
      if (!stillCurrent() || sameRelaySet(relays, material$.value.relays)) return;
      await port.adopt(material, relays, stillCurrent, () => {
        const { adoptionError: _error, ...status } = this.#status.value;
        this.#status.next(status);
        for (const relay of previous) this.#addMigrationRelay(this.#overlap, relay);
        for (const relay of relays) {
          if (!previous.includes(relay)) this.#addMigrationRelay(this.#mirrorRelays, relay);
        }
        this.#mirrorReplay = true;
        this.#pumpMirror();
        this.#options.refresh();
      });
    }).catch((cause) => {
      if (!signal.aborted) {
        this.#status.next({ ...this.#status.value, adoptionError: cause });
        this.#options.report(cause);
      }
    }).finally(() => {
      this.#migrationWork = undefined;
      this.#pumpMigration();
    });
  }

  #addMigrationRelay(relays: Set<string>, url: string): void {
    relays.delete(url);
    relays.add(url);
    if (relays.size > MAX_MIGRATION_RELAYS) relays.delete(relays.values().next().value!);
  }

  #pumpMirror(): void {
    const { port, signal } = this.#options;
    if (this.#mirrorWork || signal.aborted || !this.#mirrorRelays.size) return;
    const run = async () => {
      const send = async (event: DecodedEvent, targets: string[]) => {
        if (signal.aborted) return false;
        try {
          await port.publish(event, targets);
          return true;
        } catch (cause) {
          if (!signal.aborted) {
            this.#status.next({ ...this.#status.value, mirrorError: cause });
            this.#options.report(cause);
          }
          return false;
        }
      };
      while (!signal.aborted && (this.#mirrorReplay || this.#mirrorPending.size)) {
        const targets = [...this.#mirrorRelays];
        if (this.#mirrorReplay) {
          this.#mirrorReplay = false;
          this.#mirrorPending.clear();
          let complete = true;
          for (const event of port.controlEvidence()) {
            if (signal.aborted) return;
            if (!await send(event, targets)) complete = false;
          }
          if (complete && !signal.aborted) {
            const { mirrorError: _error, ...status } = this.#status.value;
            this.#status.next(status);
          }
          continue;
        }
        const entry = this.#mirrorPending.entries().next().value;
        if (!entry) return;
        const [id, event] = entry;
        this.#mirrorPending.delete(id);
        await send(event, targets);
      }
    };
    this.#mirrorWork = Promise.resolve().then(run).catch((cause) => {
      if (!signal.aborted) {
        this.#status.next({ ...this.#status.value, mirrorError: cause });
        this.#options.report(cause);
      }
    }).finally(() => {
      this.#mirrorWork = undefined;
      if (this.#mirrorReplay || this.#mirrorPending.size) this.#pumpMirror();
    });
  }
}
