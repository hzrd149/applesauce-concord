import { BehaviorSubject, type Observable } from "rxjs";
import type { BaseKeys, ChannelPlanes } from "../../helpers/keys.ts";
import type { CommunityState, JoinMaterial } from "../../types.ts";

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

type ViewInput = Omit<ConcordCommunityView, "revision">;

/** Publish one authority snapshot; consumers never zip separate material/state streams. */
export class Authority {
  private readonly subject: BehaviorSubject<ConcordCommunityView>;

  /** The latest coherent revision, including a provisional first emission. */
  readonly view$: Observable<ConcordCommunityView>;

  constructor(initial: ViewInput) {
    this.subject = new BehaviorSubject({ ...initial, revision: 0 });
    this.view$ = this.subject.asObservable();
  }

  get current(): ConcordCommunityView {
    return this.subject.value;
  }

  install(input: ViewInput): void {
    const previous = this.current;
    if (input.state.material !== input.material || input.baseKeys.material !== input.material) {
      throw new Error("authority snapshot must use one material coordinate");
    }
    if (input.state === previous.state && input.material === previous.material && input.planes === previous.planes) {
      return;
    }
    this.subject.next({ ...input, revision: previous.revision + 1 });
  }

  dispose(): void {
    this.subject.complete();
  }
}
