import { hexToBytes } from "@noble/hashes/utils.js";
import type { NostrEvent } from "applesauce-core/helpers/event";
import { generateSecretKey, getPublicKey } from "../../helpers/crypto-provider.ts";
import { channelDeliveryScope } from "../../helpers/channel-access.ts";
import {
  channelAccessGroupKey,
  type GroupKey,
  recipientLocator,
  writerGroupKey,
  writersLocator,
} from "../../helpers/crypto.ts";
import { computeEditionHash } from "../../helpers/editions.ts";
import { offsetEditionVersion } from "../../helpers/edition-version.ts";
import {
  buildWritersAppend,
  signWriterCertificate,
  verifyWriterCertificate,
  writerEntryTime,
  type WritersLedgerState,
} from "../../helpers/writers.ts";
import { VSK } from "../../types.ts";
import { scheduleEnvelopeTimer } from "../storage/envelopes/scheduler.ts";
import {
  buildChannelAccessWraps,
  type ChannelAccessPlane,
  type ChannelAccessSigner,
  openChannelAccess,
} from "./access-delivery.ts";

const MAX_EFFECTS = 8;
const MAX_SIGNER_CALLS = 4;
const MAX_RECIPIENTS = 4096;
const MAX_POST_TIMES = 1024;
const MAX_PARTS = 256;

/** One current member's exact delivery entitlements; a manager need not be allowed to post. */
export interface WriterLedgerRecipient {
  readonly pubkey: string;
  readonly posts: boolean;
  readonly manages: boolean;
}

/** A snapshot on the exact accepted root/Control branch. No provisional memberlist can mint or reopen. */
export interface WriterLedgerEffectSnapshot {
  readonly coordinate: string;
  readonly controlAddress: string;
  readonly plane: ChannelAccessPlane;
  readonly ledger?: WritersLedgerState;
  readonly membershipComplete: boolean;
  readonly members: readonly WriterLedgerRecipient[];
  readonly manages: boolean;
  readonly canStop: (member: string) => boolean;
  readonly closingStops?: ReadonlyMap<string, number>;
  /** A still-unserved recent mint fences another mint (CORD-03 §1). */
  readonly mintBlocked?: boolean;
}

/** Lower layers own the Authority proof, scoped checkpoint, Publisher and exact Access signing key. */
export interface WriterLedgerEffectOptions {
  readonly communityId: string;
  readonly actor: string;
  readonly signer: () => ChannelAccessSigner | undefined;
  readonly ready?: () => Promise<void>;
  readonly snapshot: (channelId: string) => WriterLedgerEffectSnapshot | undefined;
  readonly heldPostTimes: (channelId: string, now: number, signal: AbortSignal) => Promise<readonly number[]>;
  /** Only a complete accepted Control/memberlist reread can confirm the expected posture. */
  readonly confirm: (channelId: string, expected: WriterLedgerEffectSnapshot, signal: AbortSignal) => Promise<boolean>;
  readonly loadCheckpoint: (channelId: string) => Promise<string | undefined>;
  readonly saveCheckpoint: (
    channelId: string,
    sealed: string | undefined,
    check: () => void,
    expected: string | undefined,
  ) => Promise<void>;
  readonly publishEdition: (
    channelId: string,
    content: string,
    action: "writer ledger mint" | "writer ledger stop" | "writer ledger reopen",
    expectedHead: string | null,
    check: () => void,
  ) => Promise<unknown>;
  readonly registerAccess?: (access: GroupKey) => void;
  /** Recheck immediately before actual send, then require acceptance and inject the exact verified wrap. */
  readonly publishDelivery: (wrap: NostrEvent, check: () => void) => Promise<void>;
  readonly now?: () => number;
  readonly deadlineMs?: number;
}

interface PendingMint {
  readonly coordinate: string;
  readonly controlAddress: string;
  readonly rootEpoch: number;
  readonly previous: string | null;
  readonly content: string;
  readonly hash: string;
  readonly recipients: readonly WriterLedgerRecipient[];
  readonly wraps: readonly NostrEvent[];
}
type Action = "mint" | "stop" | "reopen";

function head(snapshot: WriterLedgerEffectSnapshot): string | null {
  return snapshot.ledger?.head.hash ?? null;
}

function recipients(snapshot: WriterLedgerEffectSnapshot): Map<string, WriterLedgerRecipient> {
  if (snapshot.members.length > MAX_RECIPIENTS) throw new RangeError("Writer mint recipient budget exhausted");
  return new Map(
    snapshot.members.filter(({ posts, manages }) => posts || manages).map((member) => [member.pubkey, member]),
  );
}

function sameRights(actual: WriterLedgerRecipient | undefined, expected: WriterLedgerRecipient): boolean {
  return actual?.manages === expected.manages && actual?.posts === expected.posts;
}

/** Stop waiting at a deadline without treating an already-running operation as physically canceled. */
async function wait<T>(promise: Promise<T>, signal: AbortSignal): Promise<T> {
  let onAbort!: () => void;
  const aborted = new Promise<never>((_, reject) => {
    onAbort = () => reject(signal.reason);
    if (signal.aborted) onAbort();
    else signal.addEventListener("abort", onAbort, { once: true });
  });
  try {
    return await Promise.race([promise, aborted]);
  } finally {
    signal.removeEventListener("abort", onAbort);
  }
}

/** Owns durable, proof-fenced CORD-03 §1 writer ledger mutations and their mint distributions. */
export class WriterLedgerEffects {
  private readonly stopped = new AbortController();
  private readonly jobs = new Map<string, { action: Action; promise: Promise<void> }>();
  private readonly signerCalls = new Set<Promise<unknown>>();

  constructor(private readonly options: WriterLedgerEffectOptions) {}

  /** Mint or resume the exact persisted distribution. Concurrent duplicate mint requests coalesce. */
  mint(channelId: string): Promise<void> {
    return this.start(channelId, "mint", (signal) => this.mintCurrent(channelId, signal));
  }

  /** Append a writer stop only on the still-held ledger and under strict target rank. */
  stop(channelId: string, member: string, from?: number): Promise<void> {
    return this.start(
      channelId,
      "stop",
      async (signal) => await this.appendStop(channelId, this.snapshot(channelId, signal), member, from, signal),
    );
  }

  /** Ensure affected Kick spans are carried into the closing ledger, then reopen at the read address. */
  reopen(channelId: string): Promise<void> {
    return this.start(channelId, "reopen", async (signal) => {
      const first = this.snapshot(channelId, signal, true);
      if (!first.ledger?.activeWriter) return;
      const initial = await this.closeKicks(channelId, first, signal);
      const previous = initial.ledger!.head;
      const at = await this.entryTime(channelId, initial, signal);
      const check = () => this.check(channelId, initial, signal, [previous.hash], true);
      if (!await wait(this.options.confirm(channelId, initial, signal), signal)) {
        throw new Error("Writer reopening reread was incomplete");
      }
      check();
      const content = this.append(channelId, initial, { open: true, at });
      await this.options.publishEdition(channelId, content, "writer ledger reopen", previous.hash, check);
    });
  }

  private start(channelId: string, action: Action, work: (signal: AbortSignal) => Promise<void>): Promise<void> {
    const existing = this.jobs.get(channelId);
    if (action === "mint" && existing?.action === "mint") return existing.promise;
    if (this.stopped.signal.aborted || existing || this.jobs.size >= MAX_EFFECTS) {
      return Promise.reject(new Error("Writer ledger work is closed or busy"));
    }
    const timeout = new AbortController();
    const cancelDeadline = scheduleEnvelopeTimer(
      () => timeout.abort(new Error("Writer ledger preparation deadline elapsed")),
      this.options.deadlineMs ?? 30_000,
    );
    const signal = AbortSignal.any([this.stopped.signal, timeout.signal]);
    const promise = Promise.resolve().then(async () => {
      if (this.options.ready) await wait(this.options.ready(), signal);
      signal.throwIfAborted();
      await work(signal);
    }).finally(() => {
      cancelDeadline();
      this.jobs.delete(channelId);
    });
    this.jobs.set(channelId, { action, promise });
    return promise;
  }

  private snapshot(channelId: string, signal: AbortSignal, complete = false): WriterLedgerEffectSnapshot {
    signal.throwIfAborted();
    const snapshot = this.options.snapshot(channelId);
    if (!snapshot?.manages || snapshot.plane.channelId !== channelId || (complete && !snapshot.membershipComplete)) {
      throw new Error("Current Channel management and a complete memberlist are required");
    }
    return snapshot;
  }

  private check(
    channelId: string,
    expected: WriterLedgerEffectSnapshot,
    signal: AbortSignal,
    allowedHeads: readonly (string | null)[],
    complete = false,
  ): WriterLedgerEffectSnapshot {
    const current = this.snapshot(channelId, signal, complete);
    if (
      current.coordinate !== expected.coordinate || current.controlAddress !== expected.controlAddress ||
      current.plane.rootEpoch !== expected.plane.rootEpoch || !allowedHeads.includes(head(current))
    ) throw new Error("Writer ledger authority changed");
    return current;
  }

  private async entryTime(
    channelId: string,
    expected: WriterLedgerEffectSnapshot,
    signal: AbortSignal,
  ): Promise<number> {
    const now = this.options.now?.() ?? Date.now();
    const times = await wait(this.options.heldPostTimes(channelId, now, signal), signal);
    if (times.length > MAX_POST_TIMES) throw new RangeError("Writer entry timing evidence exceeds its budget");
    this.check(channelId, expected, signal, [head(expected)]);
    return writerEntryTime(now, expected.ledger?.head, times);
  }

  private append(channelId: string, expected: WriterLedgerEffectSnapshot, fields: Record<string, unknown>): string {
    return buildWritersAppend(
      this.options.communityId,
      channelId,
      this.options.actor,
      this.options.now?.() ?? Date.now(),
      fields,
      expected.ledger?.head,
    ).content;
  }

  private async appendStop(
    channelId: string,
    initial: WriterLedgerEffectSnapshot,
    member: string,
    from: number | undefined,
    signal: AbortSignal,
  ): Promise<void> {
    const active = initial.ledger?.activeWriter;
    if (!active || initial.ledger!.windows.find(({ epoch }) => epoch === active.epoch)?.stops.has(member)) return;
    const previous = initial.ledger!.head.hash;
    const check = () => {
      if (!this.check(channelId, initial, signal, [previous]).canStop(member)) {
        throw new Error("Cannot stop a writer you do not outrank");
      }
    };
    check();
    const at = await this.entryTime(channelId, initial, signal);
    if (!await wait(this.options.confirm(channelId, initial, signal), signal)) {
      throw new Error("Writer stop reread was incomplete");
    }
    check();
    await this.options.publishEdition(
      channelId,
      this.append(channelId, initial, { at, stop: member, from }),
      "writer ledger stop",
      previous,
      check,
    );
  }

  private async closeKicks(
    channelId: string,
    initial: WriterLedgerEffectSnapshot,
    signal: AbortSignal,
  ): Promise<WriterLedgerEffectSnapshot> {
    if ((initial.closingStops?.size ?? 0) > MAX_RECIPIENTS) {
      throw new RangeError("Writer closing-stop budget exhausted");
    }
    let held = initial;
    for (const [member, from] of initial.closingStops ?? []) {
      await this.appendStop(channelId, held, member, from, signal);
      const next = this.snapshot(channelId, signal, true);
      if (
        next.coordinate !== initial.coordinate || next.controlAddress !== initial.controlAddress ||
        next.ledger?.activeWriter?.writer !== initial.ledger?.activeWriter?.writer ||
        !next.ledger?.windows.some(({ epoch, stops }) =>
          epoch === held.ledger?.activeWriter?.epoch && stops.has(member)
        )
      ) throw new Error("Writer closing stop did not settle on the same window");
      held = next;
    }
    return held;
  }

  private signer(signal: AbortSignal): ChannelAccessSigner {
    const signer = this.options.signer();
    if (!signer) throw new Error("NIP-44 is required for writer minting");
    const call = async <T>(operation: () => T | PromiseLike<T>): Promise<T> => {
      signal.throwIfAborted();
      if (this.signerCalls.size >= MAX_SIGNER_CALLS) throw new Error("Writer mint signer is busy");
      const promise = Promise.resolve().then(operation);
      this.signerCalls.add(promise);
      void promise.then(() => this.signerCalls.delete(promise), () => this.signerCalls.delete(promise));
      return await wait(promise, signal);
    };
    return {
      getPublicKey: () => call(() => signer.getPublicKey()),
      signEvent: (event) => call(() => signer.signEvent(event)),
      nip44: {
        encrypt: (member, content) => call(() => signer.nip44.encrypt(member, content)),
        decrypt: (member, content) => call(() => signer.nip44.decrypt(member, content)),
      },
    };
  }

  private async mintCurrent(channelId: string, signal: AbortSignal): Promise<void> {
    const first = this.snapshot(channelId, signal, true);
    const signer = this.signer(signal);
    if (await signer.getPublicKey() !== this.options.actor) throw new Error("Writer mint signer changed");
    const stored = await wait(this.options.loadCheckpoint(channelId), signal);
    if (stored !== undefined) {
      const decoded: unknown = JSON.parse(await signer.nip44.decrypt(this.options.actor, stored));
      const pending = decoded as PendingMint;
      if (
        pending?.coordinate === first.coordinate && pending.controlAddress === first.controlAddress &&
        pending.rootEpoch === first.plane.rootEpoch
      ) {
        await this.publishMint(channelId, first, pending, stored, signal);
        return;
      }
    }
    if (first.mintBlocked) throw new Error("The current writer mint has not served its recipients yet");
    const initial = await this.closeKicks(channelId, first, signal);
    const prior = initial.ledger?.head;
    const members = recipients(initial);
    const who = [...members.values()];
    const posters = who.filter(({ posts }) => posts);
    const managers = who.filter(({ manages }) => manages).map(({ pubkey }) => pubkey);
    const epoch = 1 +
      Math.max(
        0,
        ...(prior?.ledger.flatMap((entry) => entry.kind === "writer" ? [entry.epoch] : []) ?? []),
        ...(prior?.retired.map(({ epoch }) => epoch) ?? []),
      );
    const writerSecret = generateSecretKey();
    const certifierSecret = generateSecretKey();
    const writer = writerGroupKey(writerSecret, hexToBytes(channelId), epoch).pk;
    const certifier = getPublicKey(certifierSecret);
    const at = await this.entryTime(channelId, initial, signal);
    const check = () => {
      const current = recipients(this.check(channelId, initial, signal, [prior?.hash ?? null], true));
      if (current.size !== members.size || who.some((member) => !sameRights(current.get(member.pubkey), member))) {
        throw new Error("Writer mint recipients changed during preparation");
      }
    };
    const certificates = new Map(posters.map(({ pubkey }) => [
      pubkey,
      signWriterCertificate(this.options.communityId, channelId, epoch, pubkey, certifierSecret),
    ]));
    const { plane } = initial;
    const wraps = [
      ...await buildChannelAccessWraps({
        plane,
        epoch,
        writer,
        certificates,
        material: { kind: "writer", secret: writerSecret },
        recipients: who.map(({ pubkey }) => pubkey),
        mint: true,
        createdAt: Math.floor(at / 1000),
      }, signer),
      ...await buildChannelAccessWraps({
        plane,
        epoch,
        writer: certifier,
        material: { kind: "certifier", secret: certifierSecret },
        recipients: managers,
        createdAt: Math.floor(at / 1000),
      }, signer),
    ];
    check();
    if (wraps.length > MAX_PARTS) throw new RangeError("Writer mint distribution exceeds its part budget");
    const content = this.append(channelId, initial, {
      at,
      epoch,
      writer,
      certifier,
      root: plane.rootEpoch,
      by: this.options.actor,
    });
    const hash = computeEditionHash({
      vsk: VSK.WRITERS,
      eid: writersLocator(hexToBytes(this.options.communityId), channelId),
      content,
      version: offsetEditionVersion(prior?.version ?? 0n, 1),
      prevHash: prior?.hash,
      signer: this.options.actor,
    });
    const pending: PendingMint = {
      coordinate: initial.coordinate,
      controlAddress: initial.controlAddress,
      rootEpoch: plane.rootEpoch,
      previous: prior?.hash ?? null,
      recipients: who,
      content,
      hash,
      wraps,
    };
    const sealed = await signer.nip44.encrypt(this.options.actor, JSON.stringify(pending));
    check();
    // Once accepted, persistence is awaited even if cancellation races its completion.
    await this.options.saveCheckpoint(channelId, sealed, check, stored);
    await this.publishMint(channelId, initial, pending, sealed, signal);
  }

  private async publishMint(
    channelId: string,
    initial: WriterLedgerEffectSnapshot,
    pending: PendingMint,
    sealed: string,
    signal: AbortSignal,
  ): Promise<void> {
    if (
      !Array.isArray(pending.recipients) || pending.recipients.length > MAX_RECIPIENTS ||
      new Set(pending.recipients.map(({ pubkey }) => pubkey)).size !== pending.recipients.length ||
      pending.recipients.some(({ pubkey, manages, posts }) =>
        !/^[0-9a-f]{64}$/.test(pubkey) || typeof manages !== "boolean" || typeof posts !== "boolean" ||
        (!manages && !posts)
      )
    ) throw new Error("Writer mint checkpoint has invalid or duplicate recipients");
    const check = (minted = false) => {
      const snapshot = this.check(
        channelId,
        initial,
        signal,
        minted ? [pending.hash] : [pending.previous, pending.hash],
        true,
      );
      const current = recipients(snapshot);
      if (
        (head(snapshot) === pending.previous && current.size !== pending.recipients.length) ||
        pending.recipients.some((member) => !sameRights(current.get(member.pubkey), member))
      ) {
        throw new Error("Writer mint delivery entitlements changed");
      }
      return snapshot;
    };
    const before = check();
    if (!Array.isArray(pending.wraps) || !pending.wraps.length || pending.wraps.length > MAX_PARTS) {
      throw new Error("Writer mint delivery evidence cannot be restored");
    }
    const mintEntry: unknown = JSON.parse(pending.content)?.ledger?.at(-1);
    if (typeof mintEntry !== "object" || mintEntry === null) throw new Error("Writer mint entry cannot be restored");
    const expected = mintEntry as Record<string, unknown>;
    if (
      expected.by !== this.options.actor || expected.root !== initial.plane.rootEpoch ||
      typeof expected.epoch !== "number" || typeof expected.writer !== "string" ||
      typeof expected.certifier !== "string"
    ) throw new Error("Writer mint entry does not match its authority coordinate");
    if (head(before) === pending.previous) {
      const content = this.append(channelId, before, expected);
      const hash = computeEditionHash({
        vsk: VSK.WRITERS,
        eid: writersLocator(hexToBytes(this.options.communityId), channelId),
        content,
        version: offsetEditionVersion(before.ledger?.head.version ?? 0n, 1),
        prevHash: before.ledger?.head.hash,
        signer: this.options.actor,
      });
      if (hash !== pending.hash || content !== pending.content) {
        throw new Error("Writer mint does not match its prior head");
      }
    }
    const opened = pending.wraps.map((wire) => openChannelAccess(wire, initial.plane)?.delivery);
    const writerScope = channelDeliveryScope(channelId, "writer");
    const certifierScope = channelDeliveryScope(channelId, "certifier");
    const writerLocators = new Map(pending.recipients.map((member) => [
      recipientLocator(this.options.actor, member.pubkey, writerScope, expected.epoch as number),
      member,
    ]));
    const certifierLocators = new Set(
      pending.recipients.filter(({ manages }) => manages).map(({ pubkey }) =>
        recipientLocator(this.options.actor, pubkey, certifierScope, expected.epoch as number)
      ),
    );
    const parts = new Set<number>();
    const partCount = opened.filter((delivery) => delivery?.kind === "writer").length;
    for (const delivery of opened) {
      const invalid = () => new Error("Writer mint delivery evidence cannot be restored");
      if (
        !delivery || delivery.source.author !== this.options.actor ||
        (delivery.kind !== "writer" && delivery.kind !== "certifier") || delivery.epoch !== expected.epoch ||
        delivery.writer !== (delivery.kind === "writer" ? expected.writer : expected.certifier)
      ) throw invalid();
      if (delivery.kind === "writer") {
        if (!delivery.mint || delivery.mint.parts !== partCount || parts.has(delivery.mint.part)) throw invalid();
        parts.add(delivery.mint.part);
        for (const { locator } of delivery.blobs) {
          const member = writerLocators.get(locator);
          if (!member) throw invalid();
          const cert = delivery.certificates.get(member.pubkey);
          if (
            member.posts
              ? !verifyWriterCertificate(
                cert,
                this.options.communityId,
                channelId,
                expected.epoch,
                member.pubkey,
                expected.certifier,
              )
              : cert !== undefined
          ) throw invalid();
          writerLocators.delete(locator);
        }
      } else if (delivery.blobs.some(({ locator }) => !certifierLocators.delete(locator))) throw invalid();
    }
    if (!partCount || writerLocators.size || certifierLocators.size) {
      throw new Error("Writer mint delivery recipients are incomplete");
    }
    if (!await wait(this.options.confirm(channelId, before, signal), signal)) {
      throw new Error("Writer mint reread was incomplete");
    }
    if (head(check()) !== pending.hash) {
      await this.options.publishEdition(
        channelId,
        pending.content,
        "writer ledger mint",
        pending.previous,
        () => check(),
      );
    }
    const settled = check(true);
    const active = settled.ledger?.activeWriter;
    if (!active) throw new Error("Writer mint did not settle as the current window");
    if (
      active.epoch !== expected.epoch || active.writer !== expected.writer || active.certifier !== expected.certifier
    ) {
      throw new Error("Writer mint wraps do not match the settled window and recipient proof");
    }
    const plane = settled.plane;
    this.options.registerAccess?.(channelAccessGroupKey(plane.root, hexToBytes(channelId), plane.rootEpoch));
    for (const wire of pending.wraps) {
      check(true);
      await this.options.publishDelivery(wire, () => check(true));
    }
    await this.options.saveCheckpoint(channelId, undefined, () => check(true), sealed);
  }

  /** Close new admission and cancel preparation. An accepted persist/send is still awaited by drain. */
  dispose(): void {
    this.stopped.abort(new Error("Writer ledger effects disposed"));
  }

  /** Await owned effects, not external signer prompts already in flight after cancellation. */
  async drain(): Promise<void> {
    while (this.jobs.size) await Promise.allSettled([...this.jobs.values()].map(({ promise }) => promise));
  }
}
