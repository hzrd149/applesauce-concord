// CORD-03 §1/§3: restricted Chat uses a writer address but the existing read encryption key.
import { hexToBytes } from "@noble/hashes/utils.js";
import type { EventTemplate, NostrEvent } from "applesauce-core/helpers/event";
import { verifyWrappedEvent } from "applesauce-core/helpers/event";
import { writerGroupKey } from "./crypto.ts";
import { isRumorExpired } from "./expiration.ts";
import { decodeWrap } from "./gift-wrap.ts";
import { JOIN_LEAVE_KIND, KICK_KIND, SNAPSHOT_KIND } from "./guestbook.ts";
import { hasMalformedMs } from "./stream.ts";
import {
  readWriterCertificate,
  verifyWriterCertificate,
  type WritersLedgerState,
  type WriterWindow,
} from "./writers.ts";
import type { DecodedEvent } from "../types.ts";

const TEN_MINUTES = 600_000;
const HOUR = 3_600_000;
const READ_ONLY_KINDS = new Set([5, 7, 23313, 23314]);
const DURABLE_POSTS = new Set([9, 11, 1111, 3302]);
const REVIEWABLE_HELD = new Set([9, 1111]);

/** The ordinary Chat address and decryption capability for an exact read epoch. */
export interface ChannelChatReadKey {
  readonly address: string;
  readonly epoch: number;
  readonly convKey: Uint8Array;
  readonly secret?: Uint8Array;
  /** The earliest exclusive read-plane cutoff, e.g. public→private conversion or root retirement. */
  readonly beforeMs?: number;
}

/** A writer's independently held secret and optional author certificate. */
export interface WriterPostingMaterial {
  readonly secret: Uint8Array;
  readonly certificate?: string;
}

/** An outgoing draft bound to its correct signing plane; the encryption key remains the read key. */
export interface RoutedChannelChat {
  readonly draft: EventTemplate;
  readonly address: string;
  readonly signingKey: Uint8Array;
  readonly convKey: Uint8Array;
}

/** Distinguish a known open Channel from one whose applicable ledger evidence hasn't resolved. */
export type ChannelPostingLedger = WritersLedgerState | "unavailable" | undefined;

/** CORD-03 §1: reactions, deletions and voice presence/directives stay at the read address. */
export function channelKindMoves(kind: number): boolean {
  return !READ_ONLY_KINDS.has(kind);
}

function exactTag(tags: readonly string[][], name: string): string | undefined {
  const all = tags.filter((tag) => tag[0] === name);
  return all.length === 1 && all[0].length === 2 ? all[0][1] : undefined;
}

/**
 * Route a bound draft at publish time. Roster permission and membership are a separate caller-verified
 * requirement: a stale certificate or held secret never grants permission.
 */
export function routeChannelChat(
  draft: EventTemplate,
  communityId: string,
  channelId: string,
  rootEpoch: number,
  author: string,
  read: ChannelChatReadKey,
  ledger: ChannelPostingLedger,
  permitted: boolean,
  writer?: WriterPostingMaterial,
): RoutedChannelChat | undefined {
  if (
    !permitted || draft.tags.some(([name]) => name === "wepoch" || name === "wcert") ||
    exactTag(draft.tags, "channel") !== channelId || exactTag(draft.tags, "epoch") !== String(read.epoch)
  ) return;
  const moving = channelKindMoves(draft.kind);
  if (moving && ledger === "unavailable") return;
  const active = moving && ledger !== "unavailable" ? ledger?.activeWriter : undefined;
  if (!active) {
    return read.secret ? { draft, address: read.address, signingKey: read.secret, convKey: read.convKey } : undefined;
  }
  if (
    !writer || writer.secret.length !== 32 || active.root !== rootEpoch || !active.certifier ||
    (ledger !== "unavailable" && ledger?.windows.some((w) => w.epoch === active.epoch && w.stops.has(author))) ||
    !verifyWriterCertificate(writer.certificate, communityId, channelId, active.epoch, author, active.certifier)
  ) return;
  const signing = writerGroupKey(writer.secret, hexToBytes(channelId), active.epoch);
  if (signing.pk !== active.writer) return;
  return {
    draft: { ...draft, tags: [...draft.tags, ["wepoch", String(active.epoch)], ["wcert", writer.certificate!]] },
    address: signing.pk,
    signingKey: signing.sk,
    convKey: read.convKey,
  };
}

/** One authenticated delivery route. Keep it unchanged for take-backs; never guess it from the post's date. */
export interface ChannelChatSource {
  readonly channelId: string;
  readonly read: ChannelChatReadKey;
  readonly writer?: Pick<WriterWindow, "writer" | "epoch">;
}

/** An opened Chat rumor with the exact keys/address route used to authenticate it. */
export interface OpenChannelChat {
  readonly event: DecodedEvent;
  readonly source: ChannelChatSource;
}

/** The authenticated public Chat coordinate needed to judge stored evidence without an opening key. */
export interface ChannelChatEvidence {
  readonly event: DecodedEvent;
  readonly source: Omit<ChannelChatSource, "read"> & {
    readonly read: Pick<ChannelChatReadKey, "address" | "epoch" | "beforeMs">;
  };
}

/** Finish binding an already authenticated receive-path decode, including when its wrap was not cached. */
export function bindOpenedChannelChat(event: DecodedEvent, source: ChannelChatSource): OpenChannelChat | undefined {
  const { rumor, ms } = event;
  if (
    event.wrapAuthor !== (source.writer?.writer ?? source.read.address) || event.sealKind !== 20013 ||
    isRumorExpired(rumor) || hasMalformedMs(rumor) || !Number.isSafeInteger(ms) || ms < 0 ||
    exactTag(rumor.tags, "channel") !== source.channelId || exactTag(rumor.tags, "epoch") !== String(source.read.epoch)
  ) return;
  if (
    source.writer
      ? exactTag(rumor.tags, "wepoch") !== String(source.writer.epoch)
      : rumor.tags.some(([name]) => name === "wepoch")
  ) return;
  const { address, epoch, convKey, beforeMs } = source.read;
  return {
    event,
    source: { channelId: source.channelId, read: { address, epoch, convKey, beforeMs }, writer: source.writer },
  };
}

/** Authenticate a signed Chat wrap, including Channel, read epoch and separately committed writer epoch. */
export function openChannelChat(wrap: NostrEvent, source: ChannelChatSource): OpenChannelChat | undefined {
  try {
    const wire = structuredClone(wrap);
    if (wire.pubkey !== (source.writer?.writer ?? source.read.address) || !verifyWrappedEvent(wire)) return;
    const event = decodeWrap(wire, source.read.convKey);
    return event ? bindOpenedChannelChat({ ...event, wrapAuthor: wire.pubkey }, source) : undefined;
  } catch {
    return undefined;
  }
}

/** Leave/Kick spans from the settled Guestbook, closed by Join or verified snapshot inclusion. */
export interface WriterDepartureSpan {
  readonly from: number;
  readonly to?: number;
  /** An authorized Kick permanently closes the writer's vouch for every affected writer epoch. */
  readonly kickedAt?: number;
  /** Additional verified Kicks in the same away span can fall in different writer windows. */
  readonly kicks?: readonly number[];
}

/** An honest writer never uses a retained capability after an authorized Kick in its epoch, even after a Join. */
export function writerPostingAllowed(
  ledger: ChannelPostingLedger,
  member: string,
  nowMs: number,
  departures: readonly WriterDepartureSpan[],
): boolean {
  if (ledger === "unavailable") return false;
  const active = ledger?.activeWriter;
  if (!active) return true;
  const window = ledger.windows.find(({ epoch, writer }) => epoch === active.epoch && writer === active.writer);
  return !!window && !window.stops.has(member) && !departureCuts(window, nowMs, window.to ?? Infinity, departures);
}

/** Only the Roster and accepted root lineage can verify the sources of a Kick or snapshot. */
export interface WriterDepartureAuthority {
  readonly owner: string;
  readonly nowMs: number;
  readonly isBanned: (author: string) => boolean;
  readonly authorizesKick: (event: DecodedEvent, target: string) => boolean;
  readonly authorizesSnapshot: (event: DecodedEvent) => boolean;
}

/**
 * Recover historical departure spans, not just the latest Guestbook winner. Activity and Grant
 * observations never close a span; only a self-signed Join or a verified snapshot listing the member does.
 */
export function foldWriterDepartures(
  guestbook: Iterable<DecodedEvent>,
  authority: WriterDepartureAuthority,
): ReadonlyMap<string, readonly WriterDepartureSpan[]> {
  type Motion = { verb: "join" | "leave" | "kick" | "snapshot"; ms: number; id: string };
  const byMember = new Map<string, Motion[]>();
  const consider = (member: string, verb: Motion["verb"], event: DecodedEvent) => {
    if (!/^[0-9a-f]{64}$/i.test(member)) return;
    member = member.toLowerCase();
    if (member === authority.owner) return;
    const motions = byMember.get(member) ?? [];
    motions.push({ verb, ms: event.ms, id: event.rumor.id });
    byMember.set(member, motions);
  };
  for (const event of guestbook) {
    const { author, ms, rumor } = event;
    if (
      author !== rumor.pubkey || hasMalformedMs(rumor) || !Number.isSafeInteger(ms) || ms < 0 ||
      ms > authority.nowMs + HOUR || (authority.isBanned(author) && author !== authority.owner)
    ) continue;
    if (rumor.kind === JOIN_LEAVE_KIND) {
      const verb = rumor.content.trim();
      if (verb === "join" || verb === "leave") consider(author, verb, event);
    } else if (rumor.kind === KICK_KIND) {
      const target = exactTag(rumor.tags, "p")?.toLowerCase();
      if (target && authority.authorizesKick(event, target)) consider(target, "kick", event);
    } else if (rumor.kind === SNAPSHOT_KIND && authority.authorizesSnapshot(event)) {
      try {
        const members: unknown = JSON.parse(rumor.content);
        if (Array.isArray(members) && members.every((member) => typeof member === "string")) {
          for (const member of members) consider(member, "snapshot", event);
        }
      } catch {
        // Malformed snapshot carries no membership facts.
      }
    }
  }
  const out = new Map<string, WriterDepartureSpan[]>();
  for (const [member, motions] of byMember) {
    // Weakest first at equal time, so coalesce's winning first-hand/lower-id event has the final effect.
    motions.sort((a, b) =>
      a.ms - b.ms || Number(b.verb === "snapshot") - Number(a.verb === "snapshot") || b.id.localeCompare(a.id)
    );
    const spans: WriterDepartureSpan[] = [];
    let away: WriterDepartureSpan | undefined;
    for (const { ms, verb } of motions) {
      if (verb === "snapshot" || verb === "join") {
        if (away && (away.from < ms || away.kickedAt !== undefined)) spans.push({ ...away, to: ms });
        away = undefined;
      } else if (!away) {
        away = { from: ms, ...(verb === "kick" ? { kickedAt: ms } : {}) };
      } else if (verb === "kick") {
        const first = away.kickedAt;
        away = first === undefined
          ? { ...away, kickedAt: ms }
          : ms === first || away.kicks?.includes(ms)
          ? away
          : { ...away, kicks: [...away.kicks ?? [first], ms] };
      }
    }
    if (away) spans.push(away);
    if (spans.length) out.set(member, spans);
  }
  return out;
}

/** Current membership, Roster and retirement evidence for evaluating one Channel. */
export interface ChannelChatJudgment {
  readonly communityId: string;
  readonly owner: string;
  readonly nowMs: number;
  readonly rootEpoch: number;
  readonly rootCutoverMs?: (retiredRootEpoch: number) => number | undefined;
  readonly ledger: ChannelPostingLedger;
  readonly isBanned: (member: string) => boolean;
  readonly isMember: (member: string) => boolean;
  readonly manages: (member: string) => boolean;
  readonly canSend: (member: string, kind: number) => boolean;
  readonly departures: (member: string) => readonly WriterDepartureSpan[];
  /** Take-backs continue applying today's Roster vouch even after reopening. */
  readonly takeBack?: boolean;
}

/** Held items are separate from history; future items do not act as evidence until at their own date. */
export type ChannelChatVerdict = "standing" | "held" | "future" | "drop";

function effectiveEnd(window: WriterWindow, judgment: ChannelChatJudgment): number {
  if (window.root !== undefined && window.root > judgment.rootEpoch) return -Infinity;
  if (window.root !== undefined && window.root < judgment.rootEpoch) {
    // A retired root may never authenticate current posts; a missing cutoff isn't permission.
    const cutoff = judgment.rootCutoverMs?.(window.root);
    if (cutoff === undefined && window.to === undefined) return -Infinity;
    return Math.min(window.to ?? Infinity, cutoff ?? Infinity);
  }
  return window.to ?? Infinity;
}

/** A Leave closes vouch while away; each authorized Kick closes the specific writer window permanently. */
export function departureCuts(
  window: WriterWindow,
  ms: number,
  end: number,
  departures: readonly WriterDepartureSpan[],
): boolean {
  for (const { from, to = Infinity, kickedAt, kicks } of departures) {
    if (from >= end || ms < Math.max(window.from, from)) continue;
    if (
      (kicks ?? (kickedAt === undefined ? [] : [kickedAt])).some((at) =>
        at >= Math.max(window.from, from) && at < end && at <= to
      ) || (to > window.from && ms < to)
    ) return true;
  }
  return false;
}

/** CORD-03 §1 and CORD-08 §3 apply independently of completed take-back exceptions; the owner is never banned. */
export function chatAuthorBanned(
  event: { readonly author: string },
  judgment: Pick<ChannelChatJudgment, "owner" | "isBanned">,
): boolean {
  return event.author !== judgment.owner && judgment.isBanned(event.author);
}

/** A verified post more than an hour ahead is let go, not held, flagged or preserved. */
export function chatTooEarly(event: { readonly ms: number }, nowMs: number): boolean {
  return event.ms > nowMs + HOUR;
}

/** CORD-08 §3: expiry is read from the authenticated rumor, never from a current setting. */
export function chatExpired(event: { readonly rumor: { kind: number; tags: string[][] } }, nowMs: number): boolean {
  return isRumorExpired(event.rumor, nowMs / 1000);
}

/** Only the owner, or a current unbanned managing member, reviews held messages and comments. */
export function reviewsHeldChat(
  viewer: string,
  kind: number,
  judgment: Pick<ChannelChatJudgment, "owner" | "isBanned" | "isMember" | "manages">,
): boolean {
  return REVIEWABLE_HELD.has(kind) &&
    (viewer === judgment.owner ||
      (!judgment.isBanned(viewer) && judgment.isMember(viewer) && judgment.manages(viewer)));
}

/**
 * Whether a post would stand on a take-back once its author's membership and departures are fully known. An
 * incomplete memberlist cannot negate a possible post-in-flight or manager vouch.
 */
export function standsOnceDeparturesComplete(chat: ChannelChatEvidence, judgment: ChannelChatJudgment): boolean {
  const { author } = chat.event;
  return judgeChannelChat(chat, {
    ...judgment,
    takeBack: true,
    isMember: (member) => member === author || judgment.isMember(member),
    departures: (member) => member === author ? [] : judgment.departures(member),
  }) === "standing";
}

/** Judge a bound post by its actual route, window, certificate and current Roster/Guestbook (CORD-03 §1). */
export function judgeChannelChat(chat: ChannelChatEvidence, judgment: ChannelChatJudgment): ChannelChatVerdict {
  const { event, source } = chat;
  const { ms, author, rumor: { kind, tags } } = event;
  if (
    (source.read.beforeMs !== undefined && ms >= source.read.beforeMs) ||
    chatTooEarly(event, judgment.nowMs) || chatAuthorBanned(event, judgment)
  ) return "drop";
  if (ms > judgment.nowMs && DURABLE_POSTS.has(kind)) return "future";
  const ledger = judgment.ledger;
  if (!channelKindMoves(kind)) {
    // A deletion is judged by its signer wherever it lands; the caller applies its target/authority rules.
    return source.writer && kind !== 5 ? "drop" : judgment.canSend(author, kind) ? "standing" : "drop";
  }
  const hold = (): ChannelChatVerdict => DURABLE_POSTS.has(kind) ? "held" : "drop";
  if (ledger === "unavailable") return hold();
  const windows = ledger?.windows ?? [];
  const movingWindow = windows.find((w) => w.from <= ms && ms < effectiveEnd(w, judgment));
  const addressed = source.writer
    ? windows.find((w) => w.epoch === source.writer?.epoch && w.writer === source.writer.writer)
    : undefined;
  if (source.writer && !addressed) return hold();
  if (
    addressed && ms >= effectiveEnd(addressed, judgment) && addressed.root !== undefined &&
    addressed.root < judgment.rootEpoch
  ) return "drop";
  if (author === judgment.owner || (judgment.isMember(author) && judgment.manages(author))) return "standing";
  const openAtPost = !ledger || ledger.openWindows.some(({ from, to }) => from <= ms && ms < (to ?? Infinity));
  if (openAtPost && !movingWindow) return judgment.canSend(author, kind) ? "standing" : hold();
  // A Refounding retires the live writer but does not open a new interval; neither does a truncated ledger.
  if (!addressed && !movingWindow) return hold();
  if (addressed) {
    const end = effectiveEnd(addressed, judgment);
    if (
      ms < end &&
      (!addressed.certifier || verifyWriterCertificate(
        readWriterCertificate(tags),
        judgment.communityId,
        source.channelId,
        addressed.epoch,
        author,
        addressed.certifier,
      )) &&
      ms < (addressed.stops.get(author) ?? Infinity) &&
      !departureCuts(addressed, ms, end, judgment.departures(author))
    ) return "standing";
    if (
      ms >= (addressed.stops.get(author) ?? Infinity) ||
      departureCuts(addressed, ms, end, judgment.departures(author))
    ) return hold();
  }
  const move = movingWindow ?? addressed;
  if (
    move && (ledger?.activeWriter || judgment.takeBack) &&
    ms >= move.from && ms < move.from + TEN_MINUTES &&
    judgment.isMember(author) && judgment.canSend(author, kind) &&
    ms < (move.stops.get(author) ?? Infinity) &&
    !departureCuts(move, ms, effectiveEnd(move, judgment), judgment.departures(author))
  ) return "standing";
  return hold();
}

/** First new or removed ledger entry whose date can invalidate an already-retained Chat page. */
export function writerTakeBackFrom(
  prior: WritersLedgerState | undefined,
  next: WritersLedgerState | undefined,
): number | undefined {
  if (prior?.head.hash === next?.head.hash) return;
  const oldLedger = prior?.head.ledger ?? [];
  const nextLedger = next?.head.ledger ?? [];
  let cutoff = Infinity;
  const oldKeys = new Set(oldLedger.map((entry) => JSON.stringify(entry.raw)));
  const newKeys = new Set(nextLedger.map((entry) => JSON.stringify(entry.raw)));
  for (const entry of nextLedger) {
    if (!oldKeys.has(JSON.stringify(entry.raw))) {
      if (entry.kind === "writer") cutoff = Math.min(cutoff, entry.at);
      if (entry.kind === "stop") cutoff = Math.min(cutoff, entry.from);
    }
  }
  if (!prior || next?.chain.some(({ hash }) => hash === prior.head.hash)) {
    return Number.isFinite(cutoff) ? cutoff : undefined;
  }
  for (const entry of oldLedger) {
    if (!newKeys.has(JSON.stringify(entry.raw))) {
      cutoff = Math.min(cutoff, entry.kind === "stop" ? entry.from : entry.at);
    }
  }
  return Number.isFinite(cutoff) ? cutoff : undefined;
}
