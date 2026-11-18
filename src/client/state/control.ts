import type { Model } from "applesauce-core/event-store";
import type { Rumor } from "applesauce-core/helpers/event";
import { scan } from "rxjs";

import { CONTROL_KIND, foldControl } from "../../helpers/control.ts";
import { PLAINTEXT_SEAL_KIND } from "../../helpers/gift-wrap.ts";
import type { CommunityState, ControlVerification, DecodedEvent, JoinMaterial } from "../../types.ts";
import { decodedFromRumor } from "./decoded.ts";

/** Fold a Control Plane store, retaining verified floors across emissions.
 * @param material Community identity and key material.
 * @param previous Same-community continuity restored after cache truncation.
 */
export function ConcordControlModel(
  material: JoinMaterial,
  previous?: ControlVerification,
  /** Recover accepted wire provenance from the host's authenticated Control stream, when available. */
  original?: (rumor: Rumor) => DecodedEvent | undefined,
): Model<CommunityState, Rumor> {
  return (store) =>
    store.timeline([{ kinds: [CONTROL_KIND] }], { batchWindow: false }).pipe(
      scan((state, rumors) =>
        foldControl(
          rumors.map((rumor) => original?.(rumor) ?? decodedFromRumor(rumor, PLAINTEXT_SEAL_KIND)),
          material,
          state.controlVerification,
        ), foldControl([], material, previous)),
    );
}
