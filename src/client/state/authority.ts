import {
  BehaviorSubject,
  combineLatest,
  distinctUntilChanged,
  filter,
  map,
  Observable,
  observeOn,
  queueScheduler,
  shareReplay,
  startWith,
  Subject,
  Subscription,
  switchMap,
} from "rxjs";
import { foldControl } from "../../helpers/control.ts";
import { type BaseKeys, type ChannelPlanes, type ConcordKeys, deriveChannelPlanes } from "../../helpers/keys.ts";
import type { CommunityState, ControlVerification, JoinMaterial } from "../../types.ts";
import type { MaterialSnapshot } from "../runtime/material-ledger.ts";
import type { Envelope } from "../storage/envelopes/database.ts";
import { sourceKey } from "../storage/envelopes/evidence.ts";
import type { ConcordEnvelopeStore, EnvelopeEvidenceView, EnvelopeResidentBudget } from "../storage/envelopes/store.ts";
import { readEnvelopeSource } from "../sync/history-evidence.ts";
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

/** Material, state and read routes from one coherent community projection. */
export interface ConcordCommunityView {
  /** Local projection revision, not a protocol epoch or completeness claim. */
  readonly revision: number;
  /** Committed key material. */
  readonly material: JoinMaterial;
  /** Channel-independent capabilities for this material. */
  readonly baseKeys: BaseKeys;
  /** Current folded projection, which can be provisional. */
  readonly state: CommunityState;
  /** Derived read and write routes for this state and material. */
  readonly planes: ChannelPlanes;
}

/** Read-only observable with synchronous access to the same folded state. */
export interface AuthorityStateStream extends Observable<CommunityState> {
  /** Most recent folded projection. */
  readonly value: CommunityState;
  /** Read the same projection synchronously. */
  getValue(): CommunityState;
}

/** Bind the committed material ledger and bounded authority models. */
interface AuthorityOptions<S> {
  committed$: Observable<MaterialSnapshot<S>>;
  envelopes: Pick<ConcordEnvelopeStore, "residentEvidenceView$">;
  evidenceBudget: EnvelopeResidentBudget;
  membership: MembershipProjections;
  membershipAuthority(state: CommunityState): MembershipAuthority;
  /** Qualify restored checkpoints using only the complete accepted durable Control source view. */
  qualifyControl?(rows: readonly Envelope[]): boolean;
  settledVerification(): ControlVerification | undefined;
  projectState?(state: CommunityState): CommunityState;
  stagedState?(snapshot: MaterialSnapshot<S>): CommunityState | undefined;
  priorKeys?(): ConcordKeys;
  operational$: Observable<boolean>;
}

class StateStream extends Observable<CommunityState> implements AuthorityStateStream {
  constructor(private read: () => CommunityState, changes$: Observable<CommunityState>) {
    super((subscriber) => changes$.subscribe(subscriber));
  }
  get value(): CommunityState {
    return this.read();
  }
  getValue(): CommunityState {
    return this.value;
  }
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

function guestbookPartition(material: JoinMaterial): string {
  return `guestbook@${material.root_epoch}`;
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
  private readonly evidenceChanges = new Subject<void>();
  private readonly verificationChanges = new Subject<ControlVerification | undefined>();
  private readonly refreshes = new Subject<void>();
  private readonly work = new Subscription();
  private started = false;
  private stopped = false;
  private operational = false;
  private evidenceReady = false;
  private durableControl: Envelope[] = [];

  /** The latest coherent revision, including a provisional first emission. */
  readonly view$: Observable<ConcordCommunityView>;
  readonly state$: AuthorityStateStream;
  readonly hydration$: Observable<boolean> = this.storageReady.asObservable();
  readonly authority$: Observable<boolean> = this.authorityReady.asObservable();
  readonly membership$: Observable<MembershipProjectionView> = this.membershipChanges.asObservable();
  readonly evidence$: Observable<void> = this.evidenceChanges.asObservable();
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
    this.view$ = this.subject.asObservable();
    this.state$ = new StateStream(
      () => this.current.state,
      this.view$.pipe(map(({ state }) => state), distinctUntilChanged()),
    );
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
    const controlScope = (material: JoinMaterial) => {
      const sources = acceptedControlSources(material);
      return { sources, key: JSON.stringify(sources.map(sourceKey).sort()) };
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
          observeGuestbookEvidence(envelopes, evidenceBudget, guestbookPartition(material), source),
        ])
      ),
    );
    let bound: MaterialSnapshot<S> | undefined;
    let previousControl: EnvelopeEvidenceView | undefined;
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
        const ready = control.hydration.status === "ready" && rows.hydration.status === "ready";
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
        this.evidenceReady = control.hydration.status === "ready";
        if (controlChanged && this.evidenceReady) this.durableControl = control.rows;
        if (!ready && this.hydrated) this.setHydrated(false);
        if (this.stopped) return;
        const qualified = controlChanged && this.evidenceReady && options.qualifyControl?.(control.rows);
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
            );
          }
          stageActive = staged !== undefined;
          if (this.evidenceReady && !staged) stagedVerification = undefined;
          this.verificationChanges.next(controlFold.controlVerification);
          membership.updateAuthority(options.membershipAuthority(controlFold));
        }
        if (bookChanged || materialChanged) {
          membership.replaceGuestbook(
            guestbookPartition(material),
            rows.hydration.status === "ready" ? rows.rows : [],
            rows.hydration.status === "ready",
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
        previousGuestbook = rows;
        previousMembership = members;
        checkpointRevision = checkpoint;
        projected = staged ? undefined : folded;
        this.install(snapshot, newProjection, options.priorKeys?.());
        if (this.stopped) return;
        if (ready && !this.hydrated) this.setHydrated(true);
        if (membershipChanged) this.membershipChanges.next(members);
        if (evidenceChanged && !this.stopped) this.evidenceChanges.next();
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
