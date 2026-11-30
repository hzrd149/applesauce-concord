/** A service wired before a sibling it reads only after construction (a genuine construction cycle). */
export interface LateBound<T> {
  /** The bound service; throws if read before {@link set}. */
  readonly value: T;
  /** Bind the service once. */
  set(value: T): T;
}

/**
 * Hold a service a sibling built earlier reads only after construction, so the cycle is explicit and an early read
 * fails with a clear error instead of reading an unassigned field.
 *
 * @param name Names the service in the read-before-bind error.
 * @returns An unbound holder.
 */
export function lateBound<T>(name: string): LateBound<T> {
  let bound = false;
  let held: T;
  return {
    get value(): T {
      if (!bound) throw new Error(`${name} was read before construction bound it`);
      return held;
    },
    set(value: T): T {
      if (bound) throw new Error(`${name} was bound twice`);
      bound = true;
      held = value;
      return value;
    },
  };
}
