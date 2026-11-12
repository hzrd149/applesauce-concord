import type { Rumor } from "applesauce-core/helpers/event";

import { ENCRYPTED_SEAL_KIND } from "../../helpers/gift-wrap.ts";
import { rumorMs } from "../../helpers/stream.ts";
import type { DecodedEvent } from "../../types.ts";

/** Convert a stored rumor into the decoded shape expected by Concord's folds. */
export function decodedFromRumor(rumor: Rumor, sealKind: number = ENCRYPTED_SEAL_KIND): DecodedEvent {
  return {
    rumor,
    author: rumor.pubkey,
    wrapId: rumor.id,
    sealKind,
    ms: rumorMs(rumor),
  };
}
