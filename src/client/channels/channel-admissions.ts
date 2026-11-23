import { merge, type Observable, share, Subject } from "rxjs";
import type { PlaneInfo } from "../../helpers/keys.ts";
import type { DecodedEvent } from "../../types.ts";
import type { StoredEnvelope } from "../storage/envelopes/database.ts";

/**
 * One fact about a channel input that became durable history. An input first arrives without `row`, as soon as it is
 * retained; once its stored history row is read back, the same input arrives again with `row`.
 */
export interface ChannelAdmission {
  /** The channel the input belongs to. */
  readonly channelId: string;
  /** The plane the input arrived on. */
  readonly info: PlaneInfo;
  /** The verified input. */
  readonly decoded: DecodedEvent;
  /** The stored history row; absent on the first, immediate notice. */
  readonly row?: StoredEnvelope;
}

/**
 * The community's one synchronous stream of channel admissions, fed by the public channel route and by every private
 * channel engine. Consumers that must observe an input before it can be acted on (pin edit seals) rely on each
 * notice being delivered synchronously from the admitting call.
 */
export class ChannelAdmissions {
  readonly #public = new Subject<ChannelAdmission>();
  /** Every admission in arrival order, public and private; hot and not replayed. */
  readonly admitted$: Observable<ChannelAdmission>;

  /** @param privateAdmissions$ The merged admissions of the community's private channel engines. */
  constructor(privateAdmissions$: Observable<ChannelAdmission>) {
    this.admitted$ = merge(this.#public, privateAdmissions$).pipe(share());
  }

  /** Announce a public channel admission synchronously to every consumer. */
  admit(admission: ChannelAdmission): void {
    this.#public.next(admission);
  }

  /** End the public producer; private engines end with their host. */
  complete(): void {
    this.#public.complete();
  }
}
