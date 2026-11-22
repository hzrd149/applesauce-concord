// Cancellation scoped to one accepted root coordinate (CORD-06 §3: work read at a superseded root stops).
import { skip, Subscription } from "rxjs";

import type { JoinMaterial } from "../../types.ts";
import type { ValueStream } from "../runtime/value-stream.ts";
import { sameMaterialCoordinate } from "./root-coordinate.ts";

/** Why a {@link coordinateSignal} aborted on a material change. */
export class CoordinateChangedError extends DOMException {
  constructor() {
    super("Accepted root coordinate changed", "AbortError");
  }
}

/**
 * An abort signal for work bound to `initial`'s root coordinate: it aborts when `material$` moves to a different
 * coordinate, or with `parent`. Its material subscription and parent listener are released as soon as either
 * happens, so give it a parent the caller aborts when the work ends, not only a long-lived lifecycle signal.
 *
 * @param material$ The installed material.
 * @param initial The material the work was planned at.
 * @param parent Aborts the returned signal too; aborting it releases the subscription.
 * @param same Whether a later material still matches `initial`; root-coordinate equality by default.
 * @returns A signal aborted on the first coordinate change or parent abort.
 */
export function coordinateSignal(
  material$: ValueStream<JoinMaterial>,
  initial: JoinMaterial,
  parent: AbortSignal,
  same: (initial: JoinMaterial, next: JoinMaterial) => boolean = sameMaterialCoordinate,
): AbortSignal {
  const controller = new AbortController();
  if (parent.aborted) {
    controller.abort(parent.reason);
    return controller.signal;
  }
  if (!same(initial, material$.value)) {
    controller.abort(new CoordinateChangedError());
    return controller.signal;
  }
  // The check above covers the current value, which can be ahead of the stream's replay; react only to later
  // announcements. A closed subscription releases anything added to it.
  const subscription = new Subscription();
  const stop = (reason: unknown) => {
    if (subscription.closed) return;
    subscription.unsubscribe();
    parent.removeEventListener("abort", onParent);
    controller.abort(reason);
  };
  const onParent = () => stop(parent.reason);
  parent.addEventListener("abort", onParent, { once: true });
  subscription.add(
    material$.pipe(skip(1)).subscribe((material) => {
      if (!same(initial, material)) stop(new CoordinateChangedError());
    }),
  );
  return controller.signal;
}
