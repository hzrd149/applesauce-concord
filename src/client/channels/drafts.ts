// Persistent composer drafts for channel handles. Drafts are local plaintext: they are never sealed, wrapped or
// published until sent. Persistence is delegated to an app-chosen ConcordDraftStore backend.

import { BehaviorSubject, defer, type Observable, ReplaySubject, switchMap, takeUntil } from "rxjs";
import type { ConcordSendMessageOptions } from "./messaging.ts";
import { WriteOperation } from "../runtime/write-operation.ts";
import {
  type ConcordDraftAddress,
  type ConcordDraftStore,
  type ConcordMessageDraft,
  snapshotDraft,
} from "../storage/drafts/types.ts";

/** Publishes a draft snapshot; supplied by the channel that owns the draft. */
export type ConcordDraftSender = (
  draft: Readonly<ConcordMessageDraft>,
  options: ConcordSendMessageOptions,
) => Promise<void>;

/**
 * One composer's editable draft. Obtain it with `channel.draft()` for the channel composer or
 * `channel.draft(threadRootId)` for a forum thread's reply composer. Edits are serialized and saved to the client's
 * `draftStore` before subscribers are notified; without a store the draft lasts for the session.
 */
export class ConcordChannelDraft {
  private readonly current = new BehaviorSubject<Readonly<ConcordMessageDraft> | undefined>(undefined);
  private readonly destroyed = new ReplaySubject<void>(1);
  private operations: Promise<unknown> = Promise.resolve();
  private loaded = false;
  private disposed = false;

  /** The current draft, restored from the store on subscription without starting network work. */
  readonly draft$: Observable<Readonly<ConcordMessageDraft> | undefined>;

  /** Created by `ConcordChannel.draft()`; apps should not construct drafts directly. */
  constructor(
    /** Where this draft is stored. */
    readonly address: Readonly<ConcordDraftAddress>,
    private readonly sender: ConcordDraftSender,
    private readonly store?: ConcordDraftStore | undefined,
  ) {
    this.draft$ = defer(() => this.load()).pipe(
      switchMap(() => this.current.asObservable()),
      takeUntil(this.destroyed),
    );
  }

  private assertActive(): void {
    if (this.disposed) throw new Error("Channel draft is disposed");
  }

  private enqueue<T>(operation: () => Promise<T>): Promise<T> {
    const result = this.operations.then(async () => {
      this.assertActive();
      return operation();
    });
    // A failed operation must not prevent later edits or a storage retry.
    this.operations = result.catch(() => undefined);
    return result;
  }

  /**
   * Restores the saved draft once and returns the current value.
   * @throws if disposed, the store fails, or it returns an invalid draft
   */
  load(): Promise<Readonly<ConcordMessageDraft> | undefined> {
    return this.enqueue(async () => {
      if (!this.loaded) {
        const saved = await this.store?.get(this.address);
        this.assertActive();
        this.loaded = true;
        this.current.next(saved === undefined ? undefined : snapshotDraft(saved));
      }
      return this.current.value;
    });
  }

  /**
   * Saves a draft before notifying subscribers. The draft is copied, so later mutations of the argument are ignored.
   * @throws if disposed, the draft is invalid, or the store fails
   */
  set(draft: ConcordMessageDraft): Promise<void> {
    let snapshot: Readonly<ConcordMessageDraft>;
    try {
      snapshot = snapshotDraft(draft);
    } catch (error) {
      return Promise.reject(error);
    }
    return this.enqueue(async () => {
      await this.store?.set(this.address, snapshot);
      this.assertActive();
      this.loaded = true;
      this.current.next(snapshot);
    });
  }

  /**
   * Removes the saved draft and its attachments before notifying subscribers.
   * @throws if disposed or the store fails
   */
  clear(): Promise<void> {
    return this.enqueue(() => this.remove());
  }

  /**
   * Sends the current draft through its channel, then removes it only if it was not edited while sending, so text
   * typed during an upload is kept. A failed send keeps the draft.
   * @throws if disposed, there is no draft to send, or sending fails
   */
  async send(options: ConcordSendMessageOptions = {}): Promise<void> {
    const operation = WriteOperation.from(options);
    operation.check();
    const snapshot = await operation.wait(this.load());
    if (!snapshot || (snapshot.text.trim() === "" && !snapshot.files?.length)) {
      throw new Error("No channel draft to send");
    }
    await this.sender(snapshot, options);
    // Each successful `set` creates a new frozen snapshot, so identity tells whether the draft changed.
    await this.enqueue(async () => {
      if (this.current.value === snapshot) await this.remove();
    });
  }

  private async remove(): Promise<void> {
    await this.store?.clear(this.address);
    this.assertActive();
    this.loaded = true;
    this.current.next(undefined);
  }

  /** Releases local draft state while keeping the saved draft; called when the owning community is disposed. */
  dispose(): void {
    if (this.disposed) return;
    this.disposed = true;
    this.destroyed.next();
    this.destroyed.complete();
    this.current.next(undefined);
    this.current.complete();
  }
}
