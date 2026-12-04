import type { Debugger } from "applesauce-core";
import type { NostrEvent } from "applesauce-core/helpers/event";
import type { PublishOptions, PublishResponse, RelayPool } from "applesauce-relay";
import type { ISigner } from "applesauce-signers";
import { bytesToHex } from "@noble/hashes/utils.js";
import { type ConcordKeys, planeKeyFor, wrapForTarget, type WrapTarget } from "../../helpers/keys.ts";
import { RequiredPublishError, requiredPublishError, type RequiredPublishErrorFactory } from "./required-publish.ts";
import type { RoutedChannelChat } from "../../helpers/channel-chat.ts";
import type { StreamSigners } from "./auth.ts";
import { getExpirationTimestamp } from "applesauce-core/helpers/expiration";
import { type ConcordWriteOptions, WriteOperation } from "./write-operation.ts";
import { type AcceptedPublication, publishUntilAccepted } from "./accepted-publication.ts";
import { ChannelReadinessPending, ConcordChannelNotReadyError } from "../channels/write-readiness.ts";

function deferred<T>(): { promise: Promise<T>; resolve: (value: T) => void; reject: (error: unknown) => void } {
  let resolve!: (value: T) => void;
  let reject!: (error: unknown) => void;
  const promise = new Promise<T>((yes, no) => {
    resolve = yes;
    reject = no;
  });
  return { promise, resolve, reject };
}

/** Plain rumor input to the publisher. */
export type PlaneDraft = { kind: number; content: string; tags: string[][]; created_at?: number };

/** Options for publishing to a Concord plane. */
export interface PlanePublishOptions extends ConcordWriteOptions {
  /** @internal Shared cancellation boundary for a multi-step operation. */
  operation?: WriteOperation;
  /** Require the seal policy to agree with this explicit value. */
  plaintext?: boolean;
  /** Send a transient wrap without a local durable echo. */
  ephemeral?: boolean;
  /** Optional stream signing key for a transient wrap. */
  ephemeralSk?: Uint8Array;
  /**
   * If set, wait for relay acceptance under this operation stage before applying the local echo.
   * Without it, Control and Dissolution dispatch first: a local echo error does not tell the caller whether a relay
   * accepted the wrap. A failed pre-send echo on Chat or the Guestbook prevents dispatch.
   */
  requiredAckStage?: string;
  /** Additional synchronous authorization check, including after signer I/O. */
  assertCurrent?: () => void;
}

interface PublishPermission {
  route?: RoutedChannelChat;
  assertCurrent(): void;
}

interface PublisherOptions {
  pool: Pick<RelayPool, "publish">;
  signer: ISigner;
  signers: StreamSigners;
  log: Debugger;
  keys: () => ConcordKeys;
  relays: () => string[];
  messageExpiration: () => number | undefined;
  route: (target: WrapTarget, rumor: PlaneDraft, operation?: WriteOperation) => Promise<PublishPermission>;
  echo: (event: NostrEvent, acceptedRelays?: readonly string[]) => Promise<void>;
  /** Told which relays accepted a durable publish (possibly none), after its local echo. */
  acked?: (event: NostrEvent, acceptedRelays: readonly string[]) => Promise<void>;
  terminalSettled: () => Promise<void> | undefined;
  report: (plane: WrapTarget["plane"], error: unknown) => void;
  maxPending?: number;
  signingTimeoutMs?: number;
  /** Builds a required-acknowledgment failure; defaults to the base `RequiredPublishError`. */
  requiredError?: RequiredPublishErrorFactory;
  /** Internal fresh-creation persistence boundary, after authorization and before any dispatch/local admission. */
  journal?: PublicationJournal;
}

/** Internal host-owned preparation of exact, durable founding artifacts; never a publication permission. */
export interface PublicationJournal {
  readonly targets: readonly string[];
  /** Only re-admit this exact artifact when the owning operation already durably recorded acceptance. */
  confirmed(target: WrapTarget, draft: PlaneDraft): boolean;
  prepare(
    target: WrapTarget,
    draft: PlaneDraft,
    assertCurrent: () => void,
  ): Promise<{ wrap: NostrEvent; rumorId: string }>;
}

/**
 * The publisher observed a relay accept this artifact, but could not settle its local durable echo.
 * This error does not describe publications that dispatch without waiting for an acknowledgment.
 */
export class PublishedLocalEchoError extends Error {
  /** ID of the signed artifact already accepted remotely. */
  readonly wrapId: string;

  constructor(wrapId: string, cause: unknown) {
    super("relay accepted publication, but local echo did not settle", { cause });
    this.name = "PublishedLocalEchoError";
    this.wrapId = wrapId;
  }
}

/** Failure of one signed publication, including its independently settling relay outcome. */
export class ConcordPublicationError extends Error {
  /** False when local echo, expiry or authority checks failed before any relay dispatch. */
  readonly dispatched: boolean;
  constructor(
    readonly rumorId: string,
    readonly wrapId: string,
    readonly target: Readonly<WrapTarget>,
    cause: unknown,
    /** Resolves only on relay acceptance; remains owned after a send-first local echo failure. */
    readonly completion: Promise<readonly PublishResponse[]> | undefined = undefined,
  ) {
    super("Publication failed", { cause });
    this.name = "ConcordPublicationError";
    this.dispatched = completion !== undefined;
  }
}

/** Owns signing admission, the final capability check, NIP-42 selection and local echo. */
export class Publisher {
  private closed = false;
  private readonly pending = new Map<string, Promise<unknown>>();
  private readonly preparing = new Map<string, () => void>();
  private nextId = 0;

  constructor(private readonly options: PublisherOptions) {}

  /** Answer relay AUTH with the stream signer that corresponds to the signed outer event. */
  streamOptions(event: NostrEvent): PublishOptions {
    const { signers, log } = this.options;
    if (!signers.get(event.pubkey)) {
      log("publishing wrap=%s with no registered signer for author=%s", event.id.slice(0, 8), event.pubkey.slice(0, 8));
    }
    return { waitForAuth: [event.pubkey], onAuthRequired: signers.onAuthRequired };
  }

  /** Report a publish's accepting relays; reporting never fails the publication. */
  async #acked(wrap: NostrEvent, responses: readonly PublishResponse[]): Promise<void> {
    await this.options.acked?.(wrap, responses.filter(({ ok }) => ok).map(({ from }) => from))
      .catch((error) => this.options.log("recording acks for wrap=%s failed: %O", wrap.id.slice(0, 8), error));
  }

  /** Send a prepared artifact without signing or changing its bytes. */
  sendUnchanged(
    relays: string[],
    wrap: NostrEvent,
    assertCurrent?: () => void,
    options?: PublishOptions,
    operation?: WriteOperation,
  ): Promise<PublishResponse[]> {
    if (this.closed) return Promise.reject(new Error("community disposed during publication"));
    if (this.pending.size >= (this.options.maxPending ?? 32)) {
      return Promise.reject(new Error("plane publication capacity exhausted"));
    }
    const id = `publish:${++this.nextId}`;
    const work = Promise.resolve().then(() => {
      if (this.closed) throw new Error("community disposed during publication");
      assertCurrent?.();
      operation?.commit();
      return this.options.pool.publish(relays, wrap, options ?? this.streamOptions(wrap));
    }).finally(() => this.pending.delete(id));
    this.pending.set(id, work);
    return work;
  }

  /**
   * Publish a draft; bounded admission remains held until underlying work settles.
   * After a send-first local echo failure, {@link drain} still tracks the dispatched send; the rejection is not
   * an acknowledgment or a cancellation of that send.
   */
  publish(target: WrapTarget, draft: PlaneDraft, options: PlanePublishOptions = {}): Promise<string> {
    const operation = options.operation ?? WriteOperation.from(options);
    try {
      operation.check();
    } catch (error) {
      return Promise.reject(error);
    }
    if (this.closed) return Promise.reject(new Error("community disposed during publication"));
    if (this.pending.size >= (this.options.maxPending ?? 32)) {
      return Promise.reject(new Error("plane publication capacity exhausted"));
    }
    const id = `publish:${++this.nextId}`;
    const result = deferred<string>();
    let timedOut = false;
    const timer = setTimeout(() => {
      timedOut = true;
      result.reject(new Error("plane signing or route preparation timed out"));
    }, this.options.signingTimeoutMs ?? 30_000);
    const removeAbort = operation.onAbort((reason) => {
      clearTimeout(timer);
      result.reject(reason);
    });
    this.preparing.set(id, () => {
      clearTimeout(timer);
      this.pending.delete(id);
      result.reject(new Error("community disposed during publication preparation"));
    });
    // Install ownership before invoking callbacks that could synchronously reenter publication.
    let signed: { rumorId: string; wrapId: string } | undefined;
    let publication: AcceptedPublication | undefined;
    let acknowledgedWrap: NostrEvent | undefined;
    const recordedRelays = new Set<string>();
    const recordAcks = async (wrap: NostrEvent, responses: PublishResponse[]) => {
      await this.#acked(wrap, responses);
      for (const response of responses) if (response.ok) recordedRelays.add(response.from);
      acknowledgedWrap = wrap;
    };
    const work = Promise.resolve().then(async () => {
      const assertAdmitted = () => {
        operation.check();
        if (this.closed || timedOut) throw new Error("plane publication is no longer active");
      };
      assertAdmitted();
      const permission = await this.options.route(target, draft, operation);
      assertAdmitted();
      const keys = this.options.keys();
      const key = permission.route ? undefined : planeKeyFor(keys, target);
      const assertCurrent = () => {
        assertAdmitted();
        permission.assertCurrent();
        if (key) {
          const current = planeKeyFor(this.options.keys(), target);
          if (key.pk !== current.pk || bytesToHex(key.convKey) !== bytesToHex(current.convKey)) {
            if (target.plane === "channel") throw new ChannelReadinessPending(target.channelId, "authority");
            throw new Error("plane key changed during publication");
          }
        }
        options.assertCurrent?.();
      };
      assertCurrent();
      const prepared = this.options.journal
        ? { ...await this.options.journal.prepare(target, draft, assertCurrent), key: planeKeyFor(keys, target) }
        : await wrapForTarget(
          keys,
          target,
          this.options.signer,
          permission.route?.draft ?? draft,
          {
            ...options,
            channelRoute: permission.route,
            messageExpiration: this.options.messageExpiration(),
            assertCurrent,
          },
        );
      const { wrap, rumorId, key: signedWith } = prepared;
      signed = { rumorId, wrapId: wrap.id };
      this.preparing.delete(id);
      clearTimeout(timer);
      assertCurrent();
      this.options.signers.register([signedWith]);
      assertAdmitted();
      this.preparing.delete(id);
      const echo = () => this.options.echo(wrap);
      if (this.options.journal?.confirmed(target, draft)) {
        assertCurrent();
        operation.commit();
        await echo();
        assertCurrent();
        result.resolve(rumorId);
        return;
      }
      if (options.requiredAckStage) {
        const requiredError = this.options.requiredError ?? requiredPublishError;
        operation.commit();
        publication = publishUntilAccepted(
          this.options.pool,
          this.options.relays(),
          wrap,
          this.streamOptions(wrap),
          options.requiredAckStage,
          requiredError,
        );
        const responses = await publication.accepted.catch((cause) => {
          if (cause instanceof RequiredPublishError) throw cause;
          throw requiredError(options.requiredAckStage!, [], { cause });
        });
        if (!options.ephemeral) {
          try {
            if (this.closed) throw new Error("local echo unavailable after disposal");
            await this.options.echo(wrap, responses.filter(({ ok }) => ok).map(({ from }) => from));
          } catch (error) {
            throw new PublishedLocalEchoError(wrap.id, error);
          }
          await recordAcks(wrap, responses);
        }
      } else {
        // An authority edition can revoke the very credential that authorizes
        // sending it. Recheck immediately before send, then apply its echo.
        const sendFirst = target.plane === "control" || target.plane === "dissolved";
        if (!options.ephemeral && !sendFirst) {
          operation.commit();
          await echo();
        }
        assertCurrent();
        const expiry = target.plane === "channel" ? getExpirationTimestamp(wrap) : undefined;
        if (expiry !== undefined && expiry <= Date.now() / 1000) {
          throw new Error("channel publication expired before sending");
        }
        operation.commit();
        publication = publishUntilAccepted(
          this.options.pool,
          this.options.relays(),
          wrap,
          this.streamOptions(wrap),
          "plane-publish",
        );
        const sent = publication.accepted;
        // The action, rather than a global diagnostic feed, owns late rejection.
        void sent.catch(() => {});
        try {
          if (!options.ephemeral && sendFirst) await echo();
          if (target.plane === "dissolved") await this.options.terminalSettled();
          await sent;
          result.resolve(rumorId);
        } catch (error) {
          result.reject(new ConcordPublicationError(rumorId, wrap.id, { ...target }, error, sent));
        }
        await sent.catch(() => {});
        if (!options.ephemeral) {
          await recordAcks(wrap, await sent.catch(() => []));
        }
        return;
      }
      if (target.plane === "dissolved") await this.options.terminalSettled();
      result.resolve(rumorId);
    }).catch((error) => {
      result.reject(
        error instanceof ChannelReadinessPending && !operation.hasCommitted
          ? new ConcordChannelNotReadyError(error.channelId, error.reason)
          : signed && !options.requiredAckStage && !(error instanceof ConcordPublicationError)
          ? new ConcordPublicationError(signed.rumorId, signed.wrapId, { ...target }, error)
          : error,
      );
    }).finally(async () => {
      removeAbort();
      clearTimeout(timer);
      this.preparing.delete(id);
      // First acceptance releases the action, never its capacity or drainage ownership.
      if (publication) {
        const responses = await publication.settled;
        const additional = responses.filter(({ ok, from }) => ok && !recordedRelays.has(from));
        if (acknowledgedWrap && additional.length) await this.#acked(acknowledgedWrap, additional);
      }
      this.pending.delete(id);
    });
    this.pending.set(id, work);
    return result.promise;
  }

  /** Stop accepting publications; already-sent relay work remains owned until settlement. */
  dispose(): void {
    this.closed = true;
    for (const retire of this.preparing.values()) retire();
    this.preparing.clear();
  }

  /** Drain by an absolute deadline, reporting operations not known to have settled. */
  async drain(deadlineMs: number): Promise<{ kind: "settled" } | { kind: "incomplete"; operations: string[] }> {
    if (!this.pending.size) return { kind: "settled" };
    const alarm = deferred<void>();
    const timer = setTimeout(() => alarm.resolve(undefined), Math.max(0, deadlineMs - Date.now()));
    try {
      await Promise.race([Promise.allSettled(this.pending.values()), alarm.promise]);
      return this.pending.size ? { kind: "incomplete", operations: [...this.pending.keys()] } : { kind: "settled" };
    } finally {
      clearTimeout(timer);
    }
  }
}
