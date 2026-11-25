import type { Debugger } from "applesauce-core";
import type { EventTemplate, NostrEvent } from "applesauce-core/helpers/event";
import type { PublishOptions, PublishResponse, RelayPool } from "applesauce-relay";
import type { ISigner } from "applesauce-signers";
import { bytesToHex } from "@noble/hashes/utils.js";
import { type ConcordKeys, planeKeyFor, wrapForTarget, type WrapTarget } from "../../helpers/keys.ts";
import {
  reportUnacknowledgedPublish,
  requiredPublishError,
  type RequiredPublishErrorFactory,
  requirePublishAck,
} from "./required-publish.ts";
import type { StreamSigners } from "./auth.ts";
import { getExpirationTimestamp } from "applesauce-core/helpers/expiration";

function deferred<T>(): { promise: Promise<T>; resolve: (value: T) => void; reject: (error: unknown) => void } {
  let resolve!: (value: T) => void;
  let reject!: (error: unknown) => void;
  const promise = new Promise<T>((yes, no) => {
    resolve = yes;
    reject = no;
  });
  return { promise, resolve, reject };
}

/** An outgoing draft bound to its correct signing plane; the encryption key remains the read key. */
export interface RoutedChannelChat {
  readonly draft: EventTemplate;
  readonly address: string;
  readonly signingKey: Uint8Array;
  readonly convKey: Uint8Array;
}

/** Plain rumor input to the publisher. */
export type PlaneDraft = { kind: number; content: string; tags: string[][]; created_at?: number };

/** Options for publishing to a Concord plane. */
export interface PlanePublishOptions {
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
  route: (target: WrapTarget, rumor: PlaneDraft) => Promise<PublishPermission>;
  echo: (event: NostrEvent, acceptedRelays?: readonly string[]) => Promise<void>;
  terminalSettled: () => Promise<void> | undefined;
  report: (plane: WrapTarget["plane"], error: unknown) => void;
  maxPending?: number;
  signingTimeoutMs?: number;
  /** Builds a required-acknowledgment failure; defaults to the base `RequiredPublishError`. */
  requiredError?: RequiredPublishErrorFactory;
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

  /** Send a prepared artifact without signing or changing its bytes. */
  sendUnchanged(
    relays: string[],
    wrap: NostrEvent,
    assertCurrent?: () => void,
    options?: PublishOptions,
  ): Promise<PublishResponse[]> {
    if (this.closed) return Promise.reject(new Error("community disposed during publication"));
    if (this.pending.size >= (this.options.maxPending ?? 32)) {
      return Promise.reject(new Error("plane publication capacity exhausted"));
    }
    const id = `publish:${++this.nextId}`;
    const work = Promise.resolve().then(() => {
      if (this.closed) throw new Error("community disposed during publication");
      assertCurrent?.();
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
    this.preparing.set(id, () => {
      clearTimeout(timer);
      this.pending.delete(id);
      result.reject(new Error("community disposed during publication preparation"));
    });
    // Install ownership before invoking callbacks that could synchronously reenter publication.
    const work = Promise.resolve().then(async () => {
      const assertAdmitted = () => {
        if (this.closed || timedOut) throw new Error("plane publication is no longer active");
      };
      assertAdmitted();
      const permission = await this.options.route(target, draft);
      assertAdmitted();
      const keys = this.options.keys();
      const key = permission.route ? undefined : planeKeyFor(keys, target);
      const assertCurrent = () => {
        assertAdmitted();
        permission.assertCurrent();
        if (key) {
          const current = planeKeyFor(this.options.keys(), target);
          if (key.pk !== current.pk || bytesToHex(key.convKey) !== bytesToHex(current.convKey)) {
            throw new Error("plane key changed during publication");
          }
        }
        options.assertCurrent?.();
      };
      assertCurrent();
      const { wrap, rumorId, key: signedWith } = await wrapForTarget(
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
      clearTimeout(timer);
      assertCurrent();
      this.options.signers.register([signedWith]);
      assertAdmitted();
      this.preparing.delete(id);
      const echo = () => this.options.echo(wrap);
      if (options.requiredAckStage) {
        const requiredError = this.options.requiredError ?? requiredPublishError;
        let responses;
        try {
          responses = await this.options.pool.publish(this.options.relays(), wrap, this.streamOptions(wrap));
        } catch (cause) {
          throw requiredError(options.requiredAckStage, [], { cause });
        }
        requirePublishAck(options.requiredAckStage, responses, requiredError);
        if (!options.ephemeral) {
          try {
            if (this.closed) throw new Error("local echo unavailable after disposal");
            await this.options.echo(wrap, responses.filter(({ ok }) => ok).map(({ from }) => from));
          } catch (error) {
            throw new PublishedLocalEchoError(wrap.id, error);
          }
        }
      } else {
        // An authority edition can revoke the very credential that authorizes
        // sending it. Recheck immediately before send, then apply its echo.
        const sendFirst = target.plane === "control" || target.plane === "dissolved";
        if (!options.ephemeral && !sendFirst) await echo();
        assertCurrent();
        const expiry = target.plane === "channel" ? getExpirationTimestamp(wrap) : undefined;
        if (expiry !== undefined && expiry <= Date.now() / 1000) {
          throw new Error("channel publication expired before sending");
        }
        const sent = reportUnacknowledgedPublish(
          "plane-publish",
          this.options.pool.publish(this.options.relays(), wrap, this.streamOptions(wrap)),
          (error) => this.options.report(target.plane, error),
        );
        try {
          if (!options.ephemeral && sendFirst) await echo();
          if (target.plane === "dissolved") await this.options.terminalSettled();
          result.resolve(rumorId);
        } catch (error) {
          result.reject(error);
        }
        await sent;
        return;
      }
      if (target.plane === "dissolved") await this.options.terminalSettled();
      result.resolve(rumorId);
    }).catch(result.reject).finally(() => {
      clearTimeout(timer);
      this.preparing.delete(id);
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
