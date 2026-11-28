// CORD-02 §8: the client's local Community List document — the merged membership union, its mirror, its publication
// bookkeeping and its serialized mutation lane. Internal: not exported from any barrel.

import { BehaviorSubject, debounceTime, filter, Subject, type Subscription } from "rxjs";

import {
  canonicalJson,
  isCommunityLive,
  mergeCommunities,
  mergeCommunityTombstones,
} from "../../helpers/community-list.ts";
import type { CommunityListCommunity, CommunityTombstone } from "../../types.ts";
import type { DiagnosticsSink } from "../runtime/diagnostics.ts";
import { type DutyClock, DutyScope } from "../runtime/lifecycle.ts";
import { asValueStream, type ValueStream, valueStream } from "../runtime/value-stream.ts";
import { CleanupPendingError } from "../storage/cleanup-coordinator.ts";
import type { NormalizedConcordStorage } from "../storage/key-value/storage.ts";
import { documentFingerprint } from "./document.ts";
import { type ConcordMemberships, membershipsSnapshot, membershipsStream } from "./memberships.ts";
import { readMirrorDocument, writeMirrorDocument } from "./mirror.ts";
import type { ConcordCommunityListSync } from "./sync.ts";

/** Debounce window for the opt-in post-sync community-list flush, so a burst of
 *  epoch adoptions (each community catching up as its walk finishes) collapses into
 *  a single save. */
export const COMMUNITY_LIST_FLUSH_DEBOUNCE_MS = 200;

/** A material change saved to the mirror but not yet installed in the document, waiting for its owner's verdict. */
export interface ProvisionalMaterial {
  /** The material transition's operation. */
  operationId: string;
  /** The engine that requested the change. */
  source: object;
  /** Install the staged entries into the document. */
  install(): void;
  /** Restore the mirror to the held entries. */
  restore(): Promise<void>;
}

/** What a {@link CommunityListDocument} needs from the client. */
export interface CommunityListDocumentOptions {
  /** The account-scoped storage holding the mirror. */
  storage: NormalizedConcordStorage;
  /** The fragment sync whose status and lock state the memberships value carries. */
  sync: Pick<ConcordCommunityListSync, "status" | "status$" | "locked" | "locked$">;
  /** Background failures. */
  diagnostics: Pick<DiagnosticsSink, "report" | "reportDuty">;
  /** Current account mirror outcomes, separate from relay-list knowledge. */
  onMirrorRead?: (error?: unknown) => void;
  onMirrorWrite?: (error?: unknown) => void;
}

/**
 * The authoritative membership union (CORD-02 §8): two merged, never-clobbered arrays. Both the local mirror and the
 * relay copy are merged into these through the same primitives, and the client derives its running engine set from
 * them — so a leave on another device reaps the engine instead of the stale engine resurrecting the membership. Every
 * change to {@link entries} or {@link tombstones} happens inside {@link mutate}.
 */
export class CommunityListDocument {
  /** The merged memberships, leave records and round-tripped document fields; replaced only through {@link replace}. */
  private current: {
    entries: CommunityListCommunity[];
    tombstones: CommunityTombstone[];
    extras: Record<string, unknown>;
  } = { entries: [], tombstones: [], extras: {} };
  /** Canonical fingerprint of the list content believed to be on the relay. When a save would
   *  produce identical content we skip the encrypt/sign/publish — a spurious republish (new nonce,
   *  new signature, new created_at) can clobber a newer copy from another device. NIP-44's random
   *  nonce means we must compare plaintext content, not ciphertext. Seeded to the empty-list
   *  fingerprint so a brand-new user (no communities, no remote list) never republishes an empty
   *  document on startup; a genuine local-only membership still differs. */
  published: string | null = documentFingerprint([], []);
  /** The operation whose mirror write failed with an unknown outcome; document mutations wait for its recovery. */
  mirrorOutcomeUnknown?: string;
  /** The material change saved but not yet installed, if any. */
  provisional?: ProvisionalMaterial;
  private observedEdition?: string;
  private reconciledEdition?: { id: string; lifecycle: number };
  /** An explicit or opted-in save deferred by unread remote material, scoped to its lifecycle. */
  deferredSaveLifecycle?: number;
  private dutyScope: DutyScope;
  /** True when the in-memory document has diverged from the copy last saved to nostr. */
  readonly dirty$: ValueStream<boolean>;
  /** The live memberships with the sync's knowledge, lock and pending state; completes on {@link dispose}. */
  readonly memberships$: ValueStream<ConcordMemberships>;

  private readonly dirty = new BehaviorSubject<boolean>(false);
  /** Signals every change to the membership document (D-13); the trigger behind {@link memberships$}. */
  private readonly changed$ = new Subject<void>();
  /** Serializes material refreshes so each persistence snapshot starts from the latest committed list. */
  private tail: Promise<void> = Promise.resolve();
  private documentRevision = 0;
  private mirrorWrite = 0;
  private mirrorRead = 0;
  private disposed = false;
  /** Aborted and replaced on each invalidation, retiring the saves started under it. */
  private publication = new AbortController();
  private signalHydrated?: () => void;
  /** Resolves the first time the Community List cast is decrypted + reconciled (fingerprint seeded). */
  private readonly hydration = new Promise<void>((resolve) => (this.signalHydrated = resolve));
  /** The debounced auto-save subscription over {@link dirty$}. */
  private autoSaveSub?: Subscription;
  /** The subscription to the legacy Community List cast. */
  private castSub?: Subscription;

  /** An empty document; nothing is read until the client restores the mirror. */
  constructor(private readonly options: CommunityListDocumentOptions) {
    this.dutyScope = new DutyScope({ report: (report) => options.diagnostics.reportDuty(report) });
    this.dirty$ = asValueStream(this.dirty);
    const read = () => membershipsSnapshot(this.entries, this.tombstones, options.sync);
    this.memberships$ = valueStream(read, membershipsStream(this.changed$, options.sync, read));
  }

  /** The merged memberships. */
  get entries(): CommunityListCommunity[] {
    return this.current.entries;
  }

  /** The merged leave records. */
  get tombstones(): CommunityTombstone[] {
    return this.current.tombstones;
  }

  /** Last-read document, retained to round-trip unknown fields (CORD-02 §6).
   *  Spread before assigning merged `entries`/`tombstones` so stale arrays cannot win.
   *  Excluded from the dirty fingerprint: these fields already exist on the relay
   *  and should travel on the next save without triggering a publish themselves. */
  get extras(): Record<string, unknown> {
    return this.current.extras;
  }

  /** Replace the given parts of the document. Every change to {@link entries} or {@link tombstones} happens inside
   *  {@link mutate}. */
  replace(next: {
    entries?: CommunityListCommunity[];
    tombstones?: CommunityTombstone[];
    extras?: Record<string, unknown>;
  }): void {
    this.current = { ...this.current, ...next };
  }

  /** Owns the Community List read retry; cancelled by the client's stop, disposed with the client. */
  get duties(): DutyScope {
    return this.dutyScope;
  }

  /** Test seam: dispose the constructor-created duty scope and drive a fresh one from `clock`, before `start()`. */
  useClock(clock: DutyClock): DutyScope {
    this.dutyScope.dispose();
    this.dutyScope = new DutyScope({ clock, report: (report) => this.options.diagnostics.reportDuty(report) });
    return this.dutyScope;
  }

  /** The id of the last kind-13302 edition observed. */
  get observedId(): string | undefined {
    return this.observedEdition;
  }

  /**
   * Record `id` as the observed kind-13302 edition, retiring in-flight saves when it differs from the last one.
   *
   * @param id The edition id, or `undefined` to forget the observed edition at a new start.
   */
  observe(id: string | undefined): void {
    if (id === this.observedEdition) return;
    this.observedEdition = id;
    if (id !== undefined) this.retire();
  }

  /** Only completed document/engine reconciliation authorizes replacing a selected edition. */
  get reconciled(): { id: string; lifecycle: number } | undefined {
    return this.reconciledEdition;
  }

  /** Record that edition `id` completed reconciliation in `lifecycle`. */
  markReconciled(id: string, lifecycle: number): void {
    this.reconciledEdition = { id, lifecycle };
  }

  /** Canonical local memberships. Secret-bearing: never put it in a key, a log line or a diagnostic. */
  fingerprint(): string {
    return documentFingerprint(this.entries, this.tombstones);
  }

  /** The document revision; any change retires an in-flight save. */
  get revision(): number {
    return this.documentRevision;
  }

  /** Aborted by the next {@link retire}: an in-flight save started now is retired when it aborts. */
  retirement(): AbortSignal {
    return this.publication.signal;
  }

  /** Retire signer drafts immediately; their pending awaits may finish harmlessly later. */
  retire(): void {
    this.documentRevision++;
    const retired = this.publication;
    this.publication = new AbortController();
    retired.abort();
  }

  /** Record `fingerprint` as published and clear {@link dirty$}. */
  markPublished(fingerprint: string): void {
    this.published = fingerprint;
    this.dirty.next(false);
  }

  /** Seed {@link published} from a complete remote copy and recompute {@link dirty$} against it. */
  adoptPublished(entries: CommunityListCommunity[], tombstones: CommunityTombstone[]): void {
    this.published = documentFingerprint(mergeCommunities([], entries), mergeCommunityTombstones([], tombstones));
    this.dirty.next(this.fingerprint() !== this.published);
  }

  /** Flag the list as needing a re-publish; each flag resets the auto-save debounce. */
  markDirty(): void {
    this.dirty.next(true);
  }

  /** Clear {@link dirty$}: the client stopped. */
  clearDirty(): void {
    this.dirty.next(false);
  }

  /** D-24: flag the held write, setting {@link dirty$} only on a false-to-true change. */
  flagHeld(): void {
    if (!this.dirty.value) this.dirty.next(true);
  }

  /** Resolves once the document mutation lane is idle. */
  settled(): Promise<void> {
    return this.tail;
  }

  /** Resolves the first time a relay copy has been merged (or its merge failed). */
  hydrated(): Promise<void> {
    return this.hydration;
  }

  /** Release {@link hydrated}. */
  markHydrated(): void {
    this.signalHydrated?.();
  }

  /**
   * CORD-02 §8: every document mutation and mirror write shares one transaction lane. Publication and engine
   * restoration run outside it because their callbacks may enqueue writes.
   *
   * @param work The mutation, run once every earlier one settled.
   * @param trackDirty Whether a changed fingerprint marks the list dirty.
   * @param recoveryOperationId The cleanup operation allowed to run while a mirror outcome is unknown.
   * @returns The work's result.
   */
  mutate<T>(work: () => Promise<T> | T, trackDirty = true, recoveryOperationId?: string): Promise<T> {
    this.retire();
    const transaction = this.tail.then(async () => {
      if (this.mirrorOutcomeUnknown !== undefined && this.mirrorOutcomeUnknown !== recoveryOperationId) {
        throw new CleanupPendingError();
      }
      const before = this.fingerprint();
      const observed = canonicalJson({ entries: this.entries, tombstones: this.tombstones });
      try {
        return await work();
      } finally {
        const after = this.fingerprint();
        if (canonicalJson({ entries: this.entries, tombstones: this.tombstones }) !== observed) this.changed$.next();
        if (trackDirty && after !== before && after !== this.published) this.markDirty();
      }
    });
    this.tail = transaction.then(() => undefined, () => undefined);
    return transaction;
  }

  /**
   * Prune derived-dead entries, never tombstones (CORD-02 §8). Safe to repeat after stale merges: only a newer explicit
   * re-join restores liveness. Does not mark dirty or publish, avoiding a publish loop with stale peers.
   */
  pruneDead(): void {
    // Evaluated against a stable snapshot of the pre-filter array — isCommunityLive
    // maxes added_at across every duplicate community_id in the WHOLE array, so a
    // partially-rebuilt array fed back into it would give a wrong answer mid-filter.
    const snapshot = this.entries;
    this.replace({ entries: snapshot.filter((e) => isCommunityLive(snapshot, this.tombstones, e.community_id)) });
  }

  /**
   * Write `entries` and `tombstones` (the document's own by default) to the account's mirror; rejects on failure.
   *
   * @param account The signed-in account.
   */
  async persist(
    account: string,
    entries: CommunityListCommunity[] = this.entries,
    tombstones: CommunityTombstone[] = this.tombstones,
    extras: Record<string, unknown> = this.extras,
  ): Promise<void> {
    const attempt = ++this.mirrorWrite;
    try {
      await writeMirrorDocument(this.options.storage, account, extras, entries, tombstones);
      if (!this.disposed && attempt === this.mirrorWrite) this.options.onMirrorWrite?.();
    } catch (error) {
      if (!this.disposed && attempt === this.mirrorWrite) this.options.onMirrorWrite?.(error);
      throw error;
    }
  }

  /** Write the mirror while already holding the document lane; failures are reported, never thrown. */
  async writeMirror(account: string): Promise<void> {
    try {
      await this.persist(account);
    } catch (error) {
      this.options.diagnostics.report({ stage: "mirror-write", error });
    }
  }

  /** Write the mirror through the document lane. */
  saveMirror(account: string): Promise<void> {
    return this.mutate(() => this.writeMirror(account));
  }

  /** Read the local mirror and merge it into the document. The mirror holds the same
   *  `{entries, tombstones}` shape the relay copy does, so local and remote state combine through
   *  the identical CORD-02 §8 primitives — a mirror can contribute an unpublished join but can
   *  never clobber a tombstone another device wrote. */
  async restoreMirror(account: string): Promise<void> {
    const attempt = ++this.mirrorRead;
    try {
      await this.mutate(async () => {
        // A restart must read after any accepted obsolete save is compensated.
        const mirror = await readMirrorDocument(this.options.storage, account);
        if (!mirror) return;
        this.replace({
          entries: mergeCommunities(this.entries, mirror.entries),
          tombstones: mergeCommunityTombstones(this.tombstones, mirror.tombstones),
          // Carry the mirror's document snapshot forward too (D-25), existing-first-then-new like the cast reconcile.
          extras: { ...this.extras, ...mirror },
        });
      }, false);
      if (!this.disposed && attempt === this.mirrorRead) this.options.onMirrorRead?.();
    } catch (error) {
      if (!this.disposed && attempt === this.mirrorRead) this.options.onMirrorRead?.(error);
      this.options.diagnostics.report({ stage: "mirror-read", error });
    }
  }

  /**
   * CORD-02 §8: a selected kind-13302 edition not yet reconciled in this lifecycle defers a save until it is.
   *
   * @param selected The selected edition's id, if any.
   * @param lifecycle The client lifecycle asking.
   * @returns Whether the save was deferred.
   */
  deferSave(selected: string | undefined, lifecycle: number): boolean {
    const reconciled = this.reconciled;
    if (!selected || (reconciled?.id === selected && reconciled.lifecycle === lifecycle)) return false;
    this.deferredSaveLifecycle = lifecycle;
    // D-24: an edge only, or auto-save re-runs every debounce. The cast reconcile replays the deferred save after
    // reconciliation, and the lane re-queues a retired save, so no repeated `true` emission is needed.
    this.flagHeld();
    return true;
  }

  /**
   * Stopping preserves completed document knowledge for a new explicit engine-less leave, while pending work loses its
   * lifecycle ownership.
   *
   * @param previous The lifecycle that ended.
   * @param selected Reads the selected edition's id, only when a reconciliation of `previous` stands.
   * @param next The lifecycle that follows.
   */
  carryReconciled(previous: number, selected: () => string | undefined, next: number): void {
    const reconciled = this.reconciledEdition;
    if (reconciled?.lifecycle === previous && selected() === reconciled.id) {
      this.reconciledEdition = { ...reconciled, lifecycle: next };
    }
  }

  /** Hold the subscription that reconciles the legacy Community List cast into this document. */
  watch(subscription: Subscription): void {
    this.castSub = subscription;
  }

  /** Stop reconciling the legacy cast. */
  unwatch(): void {
    this.castSub?.unsubscribe();
  }

  /** Wire the opt-in debounced flush: whenever the list is dirty, `save()` once after the changes
   *  settle. Because {@link dirty$} replays its value, a dirty flag raised before this runs still flushes. */
  startAutoSave(save: () => void): void {
    if (this.autoSaveSub) return;
    this.autoSaveSub = this.dirty$
      .pipe(filter((dirty) => dirty), debounceTime(COMMUNITY_LIST_FLUSH_DEBOUNCE_MS))
      .subscribe(() => {
        if (this.dirty$.value) save();
      });
  }

  /** Stop the debounced flush. */
  stopAutoSave(): void {
    this.autoSaveSub?.unsubscribe();
    this.autoSaveSub = undefined;
  }

  /** Complete {@link memberships$}: the client is disposed (IN-03). */
  dispose(): void {
    this.disposed = true;
    this.changed$.complete();
  }
}
