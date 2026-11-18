// CORD-03 §1: automatic writer serving and repairs react to authenticated changes, not polling.
import { type ChannelDelivery, channelDeliveryBlobs, hasCompleteWriterMint } from "../../helpers/channel-access.ts";
import { verifyWriterCertificate, type WritersLedgerState } from "../../helpers/writers.ts";
import { writerBackstopAttemptsKey } from "../storage/key-value/keys.ts";
import type { NormalizedConcordStorage } from "../storage/key-value/storage.ts";
import type { WriterDepartureSpan } from "./writer-chat.ts";

const TEN_MINUTES = 600_000;
const HOUR = 3_600_000;
const SIX_HOURS = 6 * HOUR;
const SERVE_RETRY = 30_000;

/** Current settled eligibility and strict rank, distinct from server-wide observed key possession. */
export interface WriterBackstopMember {
  readonly present: boolean;
  readonly banned: boolean;
  readonly manager: boolean;
  readonly poster: boolean;
  readonly rank: string | null;
  readonly owner?: boolean;
  /** Was entitled in a previous writer epoch or positively served this epoch; not inferred from role alone. */
  readonly wasWriter?: boolean;
  /** Verified Guestbook Kick affecting this writer epoch, even if followed by Join. */
  readonly kicked?: boolean;
}

/** The caller supplies one accepted-lineage snapshot; absence or incomplete reads never authorize repairs. */
export interface WriterBackstopSnapshot {
  readonly communityId: string;
  readonly channelId: string;
  readonly rootEpoch: number;
  /** Exact accepted-root identity, including the current Control pair, not just an epoch counter. */
  readonly rootAddress: string;
  readonly ledger?: WritersLedgerState;
  readonly restricted: boolean;
  readonly actor: string;
  readonly members: ReadonlyMap<string, WriterBackstopMember>;
  readonly complete: { readonly control: boolean; readonly memberlist: boolean; readonly access: boolean };
  readonly deliveries: readonly ChannelDelivery[];
  /** Optional retained, exact authorization fact for a previously verified delivery by a now-demoted manager. */
  readonly authorizedDeliverer?: (delivery: ChannelDelivery) => boolean;
  readonly hasWriter: boolean;
  readonly hasCertifier: boolean;
  readonly eligibleSinceMs?: number;
  /** From times of closing Kick stops validated from whole Guestbook and actual writer-address post provenance. */
  readonly closeStops?: ReadonlyMap<string, number>;
}

type ClosingStops = readonly { readonly member: string; readonly from: number }[];

/** An action that can execute only after a complete, matching reread of the same accepted root. */
export type WriterBackstopAction =
  | { readonly kind: "mint"; readonly reason: "reconcile" | "revocation" | "self"; readonly closingStops: ClosingStops }
  | { readonly kind: "open"; readonly closingStops: ClosingStops }
  | { readonly kind: "stop"; readonly member: string; readonly from?: number }
  | { readonly kind: "serve"; readonly writers: readonly string[]; readonly managers: readonly string[] };

/** Either the selected action, a bounded one-shot protocol deadline, or no work until new evidence. */
export type WriterBackstopPlan = { readonly action: WriterBackstopAction } | { readonly retryAt: number } | undefined;

function present(member: WriterBackstopMember | undefined): boolean {
  return !!member && (member.owner === true || (member.present && !member.banned));
}

function outranks(actor: WriterBackstopMember, target: WriterBackstopMember): boolean {
  return !target.owner &&
    (actor.owner === true || (actor.rank !== null && (target.rank === null || actor.rank < target.rank)));
}

/** Authenticated access-plane evidence of a manager's or writer's delivery, never a decryption promise. */
export interface WriterDeliveryCoverage {
  readonly writers: ReadonlySet<string>;
  readonly secretHolders: ReadonlySet<string>;
  readonly certifierHolders: ReadonlySet<string>;
  readonly mintComplete: boolean;
  readonly mintWriters: ReadonlySet<string>;
}

/** Derive vouches only from ledger-bound addresses, signed deliverers, recipient locators and valid certificates. */
export function writerDeliveryCoverage(snapshot: WriterBackstopSnapshot): WriterDeliveryCoverage {
  const active = snapshot.ledger?.activeWriter;
  const writers = new Set<string>();
  const secretHolders = new Set<string>();
  const certifierHolders = new Set<string>();
  const mintWriters = new Set<string>();
  if (!active) return { writers, secretHolders, certifierHolders, mintComplete: false, mintWriters };
  secretHolders.add(active.by);
  if (active.certifier) certifierHolders.add(active.by);
  if (snapshot.members.get(active.by)?.poster) writers.add(active.by);
  const accepted: ChannelDelivery[] = [];
  for (const delivery of snapshot.deliveries) {
    if (delivery.channelId !== snapshot.channelId || delivery.epoch !== active.epoch) continue;
    const author = snapshot.members.get(delivery.source.author);
    // Minter's original proof continues to witness earlier serving after demotion or departure.
    if (
      delivery.source.author !== active.by && (!present(author) || !author?.manager) &&
      !snapshot.authorizedDeliverer?.(delivery)
    ) continue;
    if (delivery.kind === "certifier" && active.certifier && delivery.writer === active.certifier) {
      for (const member of snapshot.members.keys()) {
        if (channelDeliveryBlobs(delivery, member).length) certifierHolders.add(member);
      }
    } else if (delivery.kind === "writer" && delivery.writer === active.writer) {
      accepted.push(delivery);
      for (const member of snapshot.members.keys()) {
        if (!channelDeliveryBlobs(delivery, member).length) continue;
        secretHolders.add(member);
        if (
          active.certifier && !verifyWriterCertificate(
            delivery.certificates.get(member),
            snapshot.communityId,
            snapshot.channelId,
            active.epoch,
            member,
            active.certifier,
          )
        ) continue;
        writers.add(member);
        if (delivery.source.author === active.by && delivery.mint) mintWriters.add(member);
      }
    }
  }
  return {
    writers,
    secretHolders,
    certifierHolders,
    mintWriters,
    mintComplete: hasCompleteWriterMint(accepted, snapshot.ledger!),
  };
}

/** Evaluate the pinned CORD-03 §1 backstop rules without signing, I/O, or trusting incomplete omission. */
export function planWriterBackstop(snapshot: WriterBackstopSnapshot, nowMs: number): WriterBackstopPlan {
  const { actor, ledger, restricted, members, complete } = snapshot;
  const me = members.get(actor);
  if (
    !me || !present(me) || (!me.manager && !me.owner) || !complete.control || !complete.memberlist || !complete.access
  ) {
    return;
  }
  const active = ledger?.activeWriter;
  const window = active &&
    ledger?.windows.find(({ epoch, writer }) => epoch === active.epoch && writer === active.writer);
  const closingStops: ClosingStops = [...snapshot.closeStops ?? []]
    .filter(([member, from]) =>
      member !== actor && members.get(member)?.owner !== true && Number.isSafeInteger(from) &&
      from >= 0 && !window?.stops.has(member)
    )
    .sort(([a], [b]) => a.localeCompare(b)).map(([member, from]) => ({ member, from }));
  if (!restricted) return active ? { action: { kind: "open", closingStops } } : undefined;
  const coverage = writerDeliveryCoverage(snapshot);
  const mint = (reason: "reconcile" | "revocation" | "self"): WriterBackstopPlan => {
    const earliest = (active?.at ?? 0) + TEN_MINUTES;
    if (active?.root === snapshot.rootEpoch && !coverage.mintComplete && nowMs < earliest) return { retryAt: earliest };
    return { action: { kind: "mint", reason, closingStops } };
  };
  if (!active || active.root !== snapshot.rootEpoch || !active.certifier) return mint("reconcile");
  if (
    [...coverage.certifierHolders].some((member) => {
      const target = members.get(member);
      return !present(target) || (!target?.manager && !target?.owner);
    })
  ) return mint("revocation");

  const stopped = (member: string) => members.get(member)?.kicked === true || window?.stops.has(member) === true;
  const revoke = [...coverage.writers].filter((member) => {
    const target = members.get(member);
    return target && (target.banned || (target.present && !target.poster && !target.manager)) &&
      !stopped(member) && outranks(me, target);
  }).sort();
  if (
    revoke.length > 1 ||
    (revoke.length === 1 && ledger?.head.ledger.length === 64 && ledger.head.ledger[0].at === active.at &&
      ledger.head.ledger[0].kind === "writer" && ledger.head.ledger[0].epoch === active.epoch)
  ) {
    return mint("revocation");
  }
  if (revoke.length) return { action: { kind: "stop", member: revoke[0], from: snapshot.closeStops?.get(revoke[0]) } };

  const returning = [...members].some(([member, target]) =>
    present(target) && target.poster && !target.manager &&
    (stopped(member) || (target.wasWriter && coverage.mintComplete && !coverage.mintWriters.has(member) &&
      !coverage.writers.has(member)))
  );
  if (returning) return mint("revocation");
  const missingMyKey = me.poster && !snapshot.hasWriter;
  if (missingMyKey) {
    const eligible = snapshot.eligibleSinceMs;
    if (eligible !== undefined) {
      const earliest = Math.max(active.at, eligible) + TEN_MINUTES;
      if (nowMs >= earliest) return mint("self");
      if (!snapshot.hasCertifier) return { retryAt: earliest };
    }
  }
  if (!snapshot.hasWriter || !snapshot.hasCertifier) return;
  const managers: string[] = [];
  const writers: string[] = [];
  for (const [member, target] of members) {
    if (!present(target)) continue;
    if (
      (target.manager || target.owner) &&
      (!coverage.secretHolders.has(member) || !coverage.certifierHolders.has(member))
    ) {
      managers.push(member);
    }
    if (
      target.poster && !coverage.writers.has(member) && !stopped(member) &&
      !(target.wasWriter && (!coverage.mintComplete || !coverage.mintWriters.has(member)))
    ) writers.push(member);
  }
  return writers.length || managers.length
    ? { action: { kind: "serve", writers: writers.sort(), managers: managers.sort() } }
    : undefined;
}

/** One already verified original writer-address post; a read-address post cannot prove old writer possession. */
export interface SeenWriterPost {
  readonly author: string;
  readonly ms: number;
  readonly writerAddress?: string;
  readonly writerEpoch?: number;
}

/** Carry authorized Kick spans into closing ledger stops only for authors seen using this exact writer epoch. */
export function writerClosingStops(
  ledger: WritersLedgerState,
  departures: (member: string) => readonly WriterDepartureSpan[],
  posts: Iterable<SeenWriterPost>,
): ReadonlyMap<string, number> {
  const active = ledger.activeWriter;
  const result = new Map<string, number>();
  if (!active) return result;
  const window = ledger.windows.find(({ epoch, writer }) => epoch === active.epoch && writer === active.writer);
  if (!window) return result;
  for (const { author, ms, writerAddress, writerEpoch } of posts) {
    if (writerAddress !== window.writer || writerEpoch !== window.epoch || window.stops.has(author)) continue;
    for (const span of departures(author)) {
      if (
        span.kickedAt === undefined || span.kickedAt >= (window.to ?? Infinity) ||
        span.from > ms || (span.to ?? Infinity) <= window.from
      ) continue;
      const from = Math.max(span.from, window.from);
      result.set(author, Math.min(result.get(author) ?? Infinity, from));
    }
  }
  return result;
}

/** Event-driven host; reread must verify complete Control, Guestbook, and access on the accepted lineage. */
export interface WriterBackstopHost {
  readonly snapshot: (channelId: string) => WriterBackstopSnapshot | undefined;
  readonly reread: (
    channelId: string,
    action: WriterBackstopAction,
    signal: AbortSignal,
  ) => Promise<WriterBackstopSnapshot | undefined>;
  readonly execute: (
    channelId: string,
    action: WriterBackstopAction,
    checked: WriterBackstopSnapshot,
    signal: AbortSignal,
  ) => Promise<void>;
  readonly storage?: NormalizedConcordStorage;
  readonly onError?: (channelId: string, error: unknown) => void;
  readonly now?: () => number;
  readonly random?: () => number;
}

type Attempts = { ledger?: number; self?: number; serve?: number; stop?: Record<string, number> };

/** One coalescing timer and one recheck worker per Community; no periodic relay polling. */
export class WriterBackstopCoordinator {
  private readonly pending = new Map<string, number>();
  private readonly memory = new Map<string, Attempts>();
  private readonly lifetime = new AbortController();
  private timer?: ReturnType<typeof setTimeout>;
  private worker?: Promise<void>;
  private current?: string;

  constructor(private readonly host: WriterBackstopHost) {}

  /** React to a changed accepted policy, Guestbook, local key or access proof. */
  notify(channelId: string): void {
    if (this.lifetime.signal.aborted) return;
    const snapshot = this.host.snapshot(channelId);
    const member = snapshot?.members.get(snapshot.actor);
    if (!present(member) || (!member?.manager && !member?.owner)) {
      this.pending.delete(channelId);
      this.arm();
      return;
    }
    const rank = member.owner ? 0 : member.rank === null ? 64 : 1 + (member.rank.charCodeAt(0) - 48) / 2;
    const jitter = Math.floor((this.host.random?.() ?? Math.random()) * 1000);
    this.enqueue(channelId, this.now() + 250 + rank * 100 + jitter);
  }

  /** Deterministic immediate attempt through the same complete-read and persisted-rate checks. */
  async attempt(channelId: string): Promise<void> {
    if (this.lifetime.signal.aborted) return;
    if (this.worker) return await this.worker;
    const job = this.run(channelId);
    this.current = channelId;
    this.worker = job;
    try {
      await job;
    } finally {
      this.current = undefined;
      this.worker = undefined;
      this.arm();
    }
  }

  /** Cancel timers and in-flight verified reads; call drain for an admitted execute. */
  dispose(): void {
    this.lifetime.abort();
    if (this.timer !== undefined) clearTimeout(this.timer);
    this.timer = undefined;
    this.pending.clear();
  }

  /** Wait for a started attempt to settle, including persistence and publication callbacks. */
  async drain(): Promise<void> {
    await this.worker;
  }

  private now(): number {
    return this.host.now?.() ?? Date.now();
  }

  private enqueue(channelId: string, due: number): void {
    this.pending.set(channelId, Math.min(this.pending.get(channelId) ?? Infinity, due));
    this.arm();
  }

  private arm(): void {
    if (this.timer !== undefined) clearTimeout(this.timer);
    this.timer = undefined;
    if (this.worker || this.lifetime.signal.aborted || !this.pending.size) return;
    const [channelId, at] = [...this.pending].reduce((a, b) => b[1] < a[1] ? b : a);
    this.timer = setTimeout(() => {
      this.timer = undefined;
      this.pending.delete(channelId);
      void this.attempt(channelId).catch((error) => this.host.onError?.(channelId, error));
    }, Math.max(0, Math.min(at - this.now(), 0x7fffffff)));
  }

  private async run(channelId: string): Promise<void> {
    const signal = this.lifetime.signal;
    const initial = this.host.snapshot(channelId);
    if (!initial || initial.channelId !== channelId || signal.aborted) return;
    const plan = planWriterBackstop(initial, this.now());
    if (!plan) return;
    if ("retryAt" in plan) {
      this.enqueue(channelId, plan.retryAt);
      return;
    }
    const { action } = plan;
    const key = writerBackstopAttemptsKey(initial.actor, initial.communityId, channelId);
    const attempts = await this.attempts(key);
    const at = this.now();
    const limit = action.kind === "stop"
      ? (attempts.stop?.[action.member] ?? -Infinity) + SIX_HOURS
      : action.kind === "serve"
      ? (attempts.serve ?? -Infinity) + SERVE_RETRY
      : Math.max(
        (attempts.ledger ?? -Infinity) + HOUR,
        action.kind === "mint" && action.reason === "self" ? (attempts.self ?? -Infinity) + SIX_HOURS : -Infinity,
      );
    if (limit > at) {
      // Stop/serve on later evidence; an actual mismatch can warrant exactly one delayed reconsideration.
      if (action.kind === "mint" || action.kind === "open") this.enqueue(channelId, limit);
      return;
    }
    const checked = await this.host.reread(channelId, action, signal);
    if (
      !checked || signal.aborted || checked.rootAddress !== initial.rootAddress ||
      checked.rootEpoch !== initial.rootEpoch ||
      checked.communityId !== initial.communityId || checked.channelId !== channelId ||
      checked.actor !== initial.actor ||
      checked.ledger?.head.hash !== initial.ledger?.head.hash || checked.restricted !== initial.restricted
    ) return;
    const again = planWriterBackstop(checked, this.now());
    if (!again || !("action" in again) || JSON.stringify(again.action) !== JSON.stringify(action)) return;
    const tried = this.now();
    if (action.kind === "stop") {
      attempts.stop = Object.fromEntries([
        ...Object.entries(attempts.stop ?? {}).filter(([, time]) => tried - time < SIX_HOURS).slice(-255),
        [action.member, tried],
      ]);
    } else if (action.kind === "serve") attempts.serve = tried;
    else {
      attempts.ledger = tried;
      if (action.kind === "mint" && action.reason === "self") attempts.self = tried;
    }
    if (this.host.storage) await this.host.storage.setItem(key, JSON.stringify(attempts));
    else this.memory.set(key, attempts);
    const current = this.host.snapshot(channelId);
    if (
      !signal.aborted && this.current === channelId && current?.rootAddress === checked.rootAddress &&
      current.ledger?.head.hash === checked.ledger?.head.hash && current.restricted === checked.restricted
    ) {
      const still = planWriterBackstop(current, this.now());
      if (still && "action" in still && JSON.stringify(still.action) === JSON.stringify(action)) {
        await this.host.execute(channelId, action, checked, signal);
      }
    }
  }

  private async attempts(key: string): Promise<Attempts> {
    if (!this.host.storage) return this.memory.get(key) ?? {};
    const raw = await this.host.storage.getItem(key);
    if (raw === null) return {};
    const stored: unknown = JSON.parse(raw);
    if (!stored || typeof stored !== "object" || Array.isArray(stored)) {
      throw new Error("Invalid writer backstop attempts");
    }
    const data = stored as Record<string, unknown>;
    const valid = (value: unknown): value is number =>
      typeof value === "number" && Number.isSafeInteger(value) && value >= 0;
    const stop = data.stop && typeof data.stop === "object" && !Array.isArray(data.stop)
      ? Object.fromEntries(
        Object.entries(data.stop).slice(-256).filter(([member, value]) =>
          /^[0-9a-f]{64}$/.test(member) && valid(value)
        ),
      )
      : undefined;
    return {
      ledger: valid(data.ledger) ? data.ledger : undefined,
      self: valid(data.self) ? data.self : undefined,
      serve: valid(data.serve) ? data.serve : undefined,
      stop,
    };
  }
}
