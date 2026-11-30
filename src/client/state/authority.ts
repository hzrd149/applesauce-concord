import { type CommunityClock, foldAt } from "../runtime/clock.ts";
import {
  BehaviorSubject,
  combineLatest,
  distinctUntilChanged,
  filter,
  map,
  type Observable,
  observeOn,
  queueScheduler,
  shareReplay,
  startWith,
  Subject,
  Subscription,
  switchMap,
} from "rxjs";
import { foldControl } from "../../helpers/control.ts";
import { type ConcordKeys, deriveChannelPlanes } from "../../helpers/keys.ts";
import type { CommunityState, ControlVerification, JoinMaterial } from "../../types.ts";
import type { ConcordCommunityView } from "../runtime/community-runtime.ts";
import type { MaterialSnapshot } from "../runtime/material-ledger.ts";
import type { Envelope } from "../storage/envelopes/database.ts";
import { sourceKey } from "../storage/envelopes/evidence.ts";
import type { ConcordEnvelopeStore, EnvelopeEvidenceView, EnvelopeResidentBudget } from "../storage/envelopes/store.ts";
import { isSettledHydration } from "../storage/envelopes/view-cache.ts";
import { readEnvelopeSource } from "../sync/history-evidence.ts";
import { asValueStream, deriveValueStream, type ValueStream } from "../runtime/value-stream.ts";
import {
  acceptedControlSources,
  controlRecords,
  guestbookRecords,
  observeControlEvidence,
  observeGuestbookEvidence,
  sameEvidenceRows,
} from "./authority-evidence.ts";
import { membershipFold } from "./community.ts";
import type { MembershipAuthority, MembershipProjections, MembershipProjectionView } from "./membership-projections.ts";
import { guestbookPartition } from "../storage/envelopes/partitions.ts";

export type { ConcordCommunityView } from "../runtime/community-runtime.ts";

/** Read-only observable with synchronous access to the same folded state. */
export type AuthorityStateStream = ValueStream<CommunityState>;

/** Evidence invalidation, with the boundary needed by Control-only consumers. */
export interface AuthorityEvidenceChange {
  /** Control changed, material switched, or combined hydration crossed its readiness boundary. */
  control: boolean;
}

/** Bind the committed material ledger and bounded authority models. */
interface AuthorityOptions<S> {
  committed$: Observable<MaterialSnapshot<S>>;
  envelopes: Pick<ConcordEnvelopeStore, "view$">;
  evidenceBudget: EnvelopeResidentBudget;
  membership: MembershipProjections;
  membershipAuthority(state: CommunityState): MembershipAuthority;
  /** Qualify restored checkpoints using only the complete accepted durable Control source view. */
  qualifyControl?(rows: readonly Envelope[]): boolean;
  settledVerification(): ControlVerification | undefined;
  projectState?(state: CommunityState): CommunityState;
  stagedState?(snapshot: MaterialSnapshot<S>): CommunityState | undefined;
  priorKeys?(): ConcordKeys;
  /** The community clock the Control fold judges time-bounded evidence against; the wall clock when omitted. */
  now?: CommunityClock;
  operational$: Observable<boolean>;
}

function initialState(material: JoinMaterial): CommunityState {
  return {
    material,
    channels: [],
    roles: [],
    grants: new Map(),
    banlist: new Set(),
    inviteLinks: new Set(),
    members: new Set(),
    dissolved: false,
  };
}

function sameSet<T>(left: ReadonlySet<T>, right: ReadonlySet<T>): boolean {
  return left.size === right.size && [...left].every((entry) => right.has(entry));
}

/** Own the store-backed projection and the separate, fail-closed authority readiness signal. */
export class Authority {
  private readonly subject: BehaviorSubject<ConcordCommunityView>;
  private readonly storageReady = new BehaviorSubject(false);
  private readonly authorityReady = new BehaviorSubject(false);
  private readonly membershipChanges = new Subject<MembershipProjectionView>();
  private readonly evidenceChanges = new Subject<AuthorityEvidenceChange>();
  private readonly rootControlChanges = new Subject<void>();
  private readonly verificationChanges = new Subject<ControlVerification | undefined>();
  private readonly refreshes = new Subject<void>();
  private readonly work = new Subscription();
  private started = false;
  private stopped = false;
  private operational = false;
  private evidenceReady = false;
  private durableControl: Envelope[] = [];

  /** The latest coherent revision, including a provisional first emission. */
  readonly view$: ValueStream<ConcordCommunityView>;
  readonly state$: AuthorityStateStream;
  readonly hydration$: Observable<boolean> = this.storageReady.asObservable();
  readonly authority$: Observable<boolean> = this.authorityReady.asObservable();
  readonly membership$: Observable<MembershipProjectionView> = this.membershipChanges.asObservable();
  readonly evidence$: Observable<AuthorityEvidenceChange> = this.evidenceChanges.asObservable();
  /** Root-decision inputs changed, excluding coverage-only view replacements at stable readiness. */
  readonly rootControlEvidence$: Observable<void> = this.rootControlChanges.asObservable();
  readonly verification$: Observable<ControlVerification | undefined> = this.verificationChanges.asObservable();

  constructor(initial: MaterialSnapshot<unknown>) {
    const { material, baseKeys } = initial;
    this.subject = new BehaviorSubject({
      revision: 0,
      material,
      baseKeys,
      state: initialState(material),
      planes: deriveChannelPlanes(material, []),
    });
    this.view$ = asValueStream(this.subject);
    this.state$ = deriveValueStream(this.view$, ({ state }) => state);
  }

  get current(): ConcordCommunityView {
    return this.subject.value;
  }

  get hydrated(): boolean {
    return this.storageReady.value;
  }

  get controlEvidenceReady(): boolean {
    return this.evidenceReady;
  }

  /** Last ready union, for read-through by consumers that handle incomplete evidence independently. */
  get controlRows(): readonly Envelope[] {
    return this.durableControl;
  }

  start<S>(options: AuthorityOptions<S>): void {
    if (this.started || this.stopped) return;
    this.started = true;
    const { membership, envelopes, evidenceBudget } = options;
    const committed$ = options.committed$.pipe(shareReplay({ bufferSize: 1, refCount: true }));
    // Keep bounded physical views resident through unrelated material changes. A changed accepted scope
    // cancels the old observer; its pending writes cannot hold back a disjoint accepted query.
    const scopes = new WeakMap<
      JoinMaterial,
      { sources: ReturnType<typeof acceptedControlSources>; key: string; proof: string }
    >();
    const controlScope = (material: JoinMaterial) => {
      const old = scopes.get(material);
      if (old) return old;
      const sources = acceptedControlSources(material);
      const scope = {
        sources,
        key: JSON.stringify(sources.map(sourceKey).sort()),
        // In-memory only: sourceKey intentionally excludes bounds, which still fence root proofs.
        proof: JSON.stringify([
          material.community_id,
          material.owner,
          material.owner_salt,
          material.root_epoch,
          material.community_root,
          material.control_pk,
          material.control_root,
          sources.map((source) => JSON.stringify([sourceKey(source), source.beforeMs ?? null])).sort(),
        ]),
      };
      scopes.set(material, scope);
      return scope;
    };
    const scopedCommits$ = committed$.pipe(
      map((snapshot) => ({ snapshot, scope: controlScope(snapshot.material) })),
      shareReplay({ bufferSize: 1, refCount: true }),
    );
    const control$ = scopedCommits$.pipe(
      map(({ scope }) => scope),
      distinctUntilChanged((a, b) => a.key === b.key),
      switchMap(({ key, sources }) =>
        combineLatest([
          scopedCommits$.pipe(
            filter(({ scope }) => scope.key === key),
            map(({ snapshot }) => snapshot),
          ),
          observeControlEvidence(envelopes, evidenceBudget, sources),
        ])
      ),
    );
    const bookCommits$ = committed$.pipe(
      map((snapshot) => {
        const { material, baseKeys } = snapshot;
        const source = readEnvelopeSource("guestbook", material.root_epoch, baseKeys.guestbook.pk, material.root_epoch);
        return { snapshot, source, key: sourceKey(source) };
      }),
      shareReplay({ bufferSize: 1, refCount: true }),
    );
    const book$ = bookCommits$.pipe(
      distinctUntilChanged((a, b) => a.key === b.key),
      switchMap(({ snapshot: { material }, source, key }) =>
        combineLatest([
          bookCommits$.pipe(
            filter((book) => book.key === key),
            map(({ snapshot }) => snapshot),
          ),
          observeGuestbookEvidence(envelopes, evidenceBudget, guestbookPartition(material.root_epoch), source),
        ])
      ),
    );
    let bound: MaterialSnapshot<S> | undefined;
    let previousControl: EnvelopeEvidenceView | undefined;
    let previousProofScope: string | undefined;
    let previousGuestbook: EnvelopeEvidenceView | undefined;
    let previousMembership: MembershipProjectionView | undefined;
    let projected: CommunityState | undefined;
    let controlFold: CommunityState | undefined;
    let stageActive = false;
    let stagedVerification:
      | { root: string; epoch: number; control: string; verification: ControlVerification }
      | undefined;
    let guestbook: ReturnType<typeof guestbookRecords> = [];
    let foldedMembership: ReturnType<typeof membershipFold> | undefined;
    let checkpointRevision = {};
    const refresh$ = this.refreshes.pipe(map(() => ({})), startWith(checkpointRevision));
    this.work.add(options.operational$.subscribe((ready) => {
      this.operational = ready;
      this.setAuthorityReady(ready && this.hydrated);
    }));
    this.work.add(
      combineLatest([
        control$,
        book$,
        membership.view$,
        refresh$,
      ]).pipe(
        filter(([[controlSnapshot], [bookSnapshot]]) => controlSnapshot === bookSnapshot),
        observeOn(queueScheduler),
      ).subscribe(([[snapshot, control], [, rows], , checkpoint]) => {
        if (this.stopped) return;
        const { material, baseKeys } = snapshot;
        const switched = bound !== snapshot;
        const materialChanged = bound?.material !== material;
        const controlChanged = previousControl !== control;
        const bookChanged = previousGuestbook !== rows;
        const refreshed = checkpoint !== checkpointRevision;
        const evidenceChanged = controlChanged || bookChanged || switched;
        // A durable re-read after an own write settles keeps the completed read; new non-durable evidence does not.
        const bookReady = isSettledHydration(rows.hydration);
        const ready = isSettledHydration(control.hydration) && bookReady;
        const readinessChanged = ready !== this.hydrated;
        const controlEvidenceChanged = controlChanged || switched || ready !== this.hydrated;
        const staged = switched ? options.stagedState?.(snapshot) : undefined;
        if (staged?.controlVerification) {
          stagedVerification = {
            root: material.community_root,
            epoch: material.root_epoch,
            control: baseKeys.control.pk,
            verification: staged.controlVerification,
          };
        } else if (
          stagedVerification && (stagedVerification.root !== material.community_root ||
            stagedVerification.epoch !== material.root_epoch || stagedVerification.control !== baseKeys.control.pk)
        ) stagedVerification = undefined;
        this.evidenceReady = isSettledHydration(control.hydration);
        if (controlChanged && this.evidenceReady) this.durableControl = control.rows;
        if (!ready && this.hydrated) this.setHydrated(false);
        if (this.stopped) return;
        const qualified = controlChanged && this.evidenceReady && options.qualifyControl?.(control.rows);
        const proofScope = controlScope(material).proof;
        const rootControlChanged = !sameEvidenceRows(previousControl, control) ||
          (!!previousControl && isSettledHydration(previousControl.hydration)) !== this.evidenceReady ||
          readinessChanged || previousProofScope !== proofScope ||
          refreshed || staged !== undefined || qualified === true;
        if (
          staged || materialChanged || !sameEvidenceRows(previousControl, control) || refreshed || qualified ||
          (stageActive && (bookChanged || controlChanged)) ||
          (stagedVerification && this.evidenceReady) || !controlFold
        ) {
          if (staged) controlFold = staged.material === material ? staged : { ...staged, material };
          else {
            // A staged correction is committed with durable exact-source proof. Do not briefly resurrect
            // a superseded Grant while merely reloading that proof into the accepted resident views.
            const proof = this.evidenceReady ? undefined : stagedVerification?.verification;
            controlFold = foldControl(
              controlRecords(control.rows, material),
              material,
              proof ?? options.settledVerification(),
              foldAt(options.now),
            );
          }
          stageActive = staged !== undefined;
          if (this.evidenceReady && !staged) stagedVerification = undefined;
          this.verificationChanges.next(controlFold.controlVerification);
          membership.updateAuthority(options.membershipAuthority(controlFold));
        }
        if (bookChanged || materialChanged) {
          membership.replaceGuestbook(
            guestbookPartition(material.root_epoch),
            bookReady ? rows.rows : [],
            bookReady,
          );
          if (materialChanged || !sameEvidenceRows(previousGuestbook, rows)) {
            const read = readEnvelopeSource(
              "guestbook",
              material.root_epoch,
              baseKeys.guestbook.pk,
              material.root_epoch,
            );
            guestbook = guestbookRecords(rows.rows, read);
          }
        }
        if (materialChanged || !foldedMembership) foldedMembership = membershipFold(material);
        if (this.stopped) return;
        const members = membership.current;
        // `updateAuthority` and `replaceGuestbook` can synchronously emit. The queued repeats see the same
        // inputs and are ignored; observers only see members after the matching state and routes install.
        if (!evidenceChanged && !refreshed && members === previousMembership) return;
        const old = this.current.state;
        const folded = foldedMembership(controlFold, guestbook, members.observed);
        const state = stageActive
          ? controlFold
          : folded.everyone
          ? (projected === folded && sameSet(old.members, members.members))
            ? old
            : { ...folded, members: new Set(members.members) }
          : folded === projected
          ? old
          : folded;
        const newProjection = state === old ? old : options.projectState?.(state) ?? state;
        const membershipChanged = previousMembership !== members;
        bound = snapshot;
        previousControl = control;
        previousProofScope = proofScope;
        previousGuestbook = rows;
        previousMembership = members;
        checkpointRevision = checkpoint;
        projected = staged ? undefined : folded;
        this.install(snapshot, newProjection, options.priorKeys?.());
        if (this.stopped) return;
        if (ready && !this.hydrated) this.setHydrated(true);
        if (membershipChanged) this.membershipChanges.next(members);
        if (evidenceChanged && !this.stopped) this.evidenceChanges.next({ control: controlEvidenceChanged });
        if (rootControlChanged && !this.stopped) this.rootControlChanges.next();
      }),
    );
  }

  /** Reevaluate independently qualified checkpoint input without reopening the store views. */
  refresh(): void {
    if (!this.stopped) this.refreshes.next();
  }

  /** Keep the last held read view, stop following store updates and fence authority. */
  seal(): void {
    if (this.stopped) return;
    this.stop();
    const view = this.current;
    this.subject.next({ ...view, revision: view.revision + 1, state: { ...view.state, dissolved: true } });
  }

  dispose(): void {
    this.stop();
    this.subject.complete();
    this.storageReady.complete();
    this.authorityReady.complete();
    this.membershipChanges.complete();
    this.evidenceChanges.complete();
    this.rootControlChanges.complete();
    this.verificationChanges.complete();
    this.refreshes.complete();
  }

  private install(snapshot: MaterialSnapshot<unknown>, state: CommunityState, prior?: ConcordKeys): void {
    const previous = this.current;
    const { material, baseKeys } = snapshot;
    if (state === previous.state && material === previous.material) return;
    const planes = previous.material === material && previous.state.channels === state.channels
      ? previous.planes
      : deriveChannelPlanes(material, state.channels, prior);
    this.subject.next({ material, baseKeys, state, planes, revision: previous.revision + 1 });
  }

  private setHydrated(ready: boolean): void {
    this.storageReady.next(ready);
    this.setAuthorityReady(ready && this.operational);
  }

  private setAuthorityReady(ready: boolean): void {
    if (ready !== this.authorityReady.value) this.authorityReady.next(ready);
  }

  private stop(): void {
    if (this.stopped) return;
    this.stopped = true;
    this.work.unsubscribe();
    this.evidenceReady = false;
    this.setHydrated(false);
  }
}
