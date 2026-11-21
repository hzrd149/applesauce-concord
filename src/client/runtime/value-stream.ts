import { type BehaviorSubject, distinctUntilChanged, map, Observable } from "rxjs";

/**
 * A read-only observable with synchronous access to its latest value. Every producer in this module replays the
 * current value to a new subscriber, so a ValueStream can stand in for both a getter and its change trigger.
 */
export interface ValueStream<T> extends Observable<T> {
  /** The latest value, read synchronously. */
  readonly value: T;
  /** Read {@link value}; mirrors `BehaviorSubject.getValue()`. */
  getValue(): T;
}

class ReadValueStream<T> extends Observable<T> implements ValueStream<T> {
  constructor(private readonly read: () => T, changes$: Observable<T>) {
    super((subscriber) => changes$.subscribe(subscriber));
  }

  get value(): T {
    return this.read();
  }

  getValue(): T {
    return this.read();
  }
}

/**
 * Pair a synchronous reader with the stream that announces its changes. `changes$` must emit the current value on
 * subscription (for example a `BehaviorSubject` or a `startWith`), and `read()` must return what it last emitted once
 * each change is announced. `read()` is called on every access, so between a write and its announcement `.value` may
 * already be ahead of the last emission.
 *
 * @param read Reads the current value synchronously.
 * @param changes$ Emits the current value first, then each change.
 * @returns A read-only value stream.
 */
export function valueStream<T>(read: () => T, changes$: Observable<T>): ValueStream<T> {
  return new ReadValueStream(read, changes$);
}

/**
 * Expose a subject read-only: subscribers and `.value` see the subject, but cannot write to it.
 *
 * @param subject The single writer's backing subject.
 * @returns A read-only view of the subject.
 */
export function asValueStream<T>(subject: BehaviorSubject<T>): ValueStream<T> {
  return new ReadValueStream(() => subject.value, subject.asObservable());
}

/**
 * Project a value stream: `.value` is the projection of the source's current value, and the stream emits only when the
 * projection changes under `compare` (identity by default).
 *
 * @param source The value stream to project.
 * @param project Maps each source value to the derived value.
 * @param compare Decides whether two consecutive projections are the same.
 * @returns The derived value stream.
 */
export function deriveValueStream<S, T>(
  source: ValueStream<S>,
  project: (value: S) => T,
  compare?: (previous: T, next: T) => boolean,
): ValueStream<T> {
  return new ReadValueStream(() => project(source.value), source.pipe(map(project), distinctUntilChanged(compare)));
}
