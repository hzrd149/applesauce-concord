import { merge, Observable, type Observer, share, Subject, type Subscription } from "rxjs";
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

/** Observable whose direct subscribers' callbacks are called inside a guard, so a throwing consumer is reported. */
class IsolatedObservable<T> extends Observable<T> {
  constructor(private readonly input: Observable<T>, private readonly onError: (error: unknown) => void) {
    super();
  }

  override subscribe(observerOrNext?: Partial<Observer<T>> | ((value: T) => void) | null): Subscription {
    const observer = typeof observerOrNext === "function" ? { next: observerOrNext } : observerOrNext ?? {};
    const guard = (run: () => void) => {
      try {
        run();
      } catch (error) {
        this.onError(error);
      }
    };
    return this.input.subscribe({
      next: (value) => guard(() => observer.next?.(value)),
      error: (error) => guard(() => observer.error ? observer.error(error) : this.onError(error)),
      complete: () => guard(() => observer.complete?.()),
    });
  }
}

/**
 * Deliver `source` with each subscriber's callbacks isolated: a consumer that throws is reported to `onError` instead of
 * becoming an unhandled error, and neither the producer nor other consumers see it. Producers keep emitting
 * synchronously.
 *
 * @param source The stream to deliver.
 * @param onError Receives each consumer failure.
 * @returns The isolated stream.
 */
export function isolateConsumers<T>(source: Observable<T>, onError: (error: unknown) => void): Observable<T> {
  return new IsolatedObservable(source, onError);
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

  /**
   * @param privateAdmissions$ The merged admissions of the community's private channel engines.
   * @param onError Receives a consumer's failure; the admission still reaches every other consumer.
   */
  constructor(privateAdmissions$: Observable<ChannelAdmission>, onError: (error: unknown) => void) {
    this.admitted$ = isolateConsumers(merge(this.#public, privateAdmissions$).pipe(share()), onError);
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
