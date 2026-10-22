// CORD-04 Control-Plane rumor factories: editions and the dissolution
// tombstone. Each builds an unsigned kind 3308 rumor template; the plaintext
// seal + wrap are applied by ../stream.ts.

import { blankEventTemplate, EventFactory } from "applesauce-core/factories";
import { CONTROL_KIND } from "../helpers/control.ts";
import type { EditionInput } from "../helpers/editions.ts";
import { includeEdition, setDissolution } from "../operations/control.ts";

/** A factory for kind 3308 control editions (CORD-04). */
export class EditionFactory extends EventFactory<typeof CONTROL_KIND> {
  /** Builds an edition rumor for `input` — the entity it versions, its version and its payload. */
  static create(input: EditionInput): EditionFactory {
    return new EditionFactory((res) => res(blankEventTemplate(CONTROL_KIND))).edition(input);
  }

  /** Fills this edition's content + edition-machinery tags (CORD-04) */
  edition(input: EditionInput): this {
    return this.chain(includeEdition(input));
  }
}

/** A factory for the kind 3308 dissolution tombstone (vsk 10, CORD-04). */
export class DissolutionFactory extends EventFactory<typeof CONTROL_KIND> {
  /** Builds the chainless dissolution tombstone rumor, published at the community's `dissolved_pk`. */
  static create(communityId: string): DissolutionFactory {
    return new DissolutionFactory((res) => res(blankEventTemplate(CONTROL_KIND))).dissolution(communityId);
  }

  /** Sets the chainless dissolution tombstone (vsk 10), published at dissolved_pk */
  dissolution(communityId: string): this {
    return this.chain(setDissolution(communityId));
  }
}
