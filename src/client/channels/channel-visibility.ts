import { isRumorExpired } from "../../helpers/expiration.ts";
import type {
  Envelope,
  EnvelopeFilters,
  EnvelopeProjection,
  EnvelopeSource,
  StoredEnvelope,
} from "../storage/envelopes/database.ts";
import { decodedFromEnvelope, sourceKey } from "../storage/envelopes/evidence.ts";
import {
  type ChannelChatEvidence,
  type ChannelChatJudgment,
  type ChannelChatVerdict,
  judgeChannelChat,
  type WriterDepartureSpan,
} from "./writer-chat.ts";

/** A single immutable authority + membership reading. Its identity changes when any of those inputs change. */
export interface ChannelVisibilityPolicy {
  readonly revision: string;
  readonly settled: boolean;
  /** False if absent members or unreplayed departures are not yet negative proof. */
  readonly departureComplete?: boolean;
  readonly judgment: ChannelChatJudgment;
  readonly departures: ReadonlyMap<string, readonly WriterDepartureSpan[]>;
  /** Authenticated lineage and historical cutoffs, not whether the original writer still appears in the ledger. */
  readonly acceptsSource: (envelope: Envelope, source: EnvelopeSource) => boolean;
  /** Independent reversible moderation (not writer standing). */
  readonly hidden?: (envelope: Envelope) => boolean;
}

/** Visibility is source-local until selecting one visible representation of a rumor. */
export interface ChannelVisibleRow {
  readonly envelope: StoredEnvelope;
  readonly source: EnvelopeSource;
  readonly status: "history" | "flagged";
  readonly silent: boolean;
}

/** Bounded query; a flagged copy is never counted as ordinary history. */
export interface ChannelVisibilityQuery {
  readonly limit: number;
  readonly maxBytes?: number;
  readonly filters?: EnvelopeFilters;
  readonly includeFlagged?: boolean;
  /** Only for Pins' separately verified CORD-04 §7 author deletion effects; no regular Chat read opts in. */
  readonly includePinSelfScrubs?: boolean;
  /** Evidence for deciding a pin's expiry, never for rendering the expired edit (CORD-08 §3). */
  readonly includeExpiredPinEdits?: boolean;
  readonly before?: { readonly ms: number; readonly id: string };
  readonly cursor?: string;
}

/** Complete describes this local window, not relay coverage or authority catch-up. */
export interface ChannelVisibilityWindow {
  readonly rows: readonly ChannelVisibleRow[];
  readonly revision?: string;
  readonly cursor?: string;
  readonly scannedThrough?: { readonly ms: number; readonly id: string };
  readonly complete: boolean;
  readonly takeBackPending: boolean;
}

type Admission = NonNullable<EnvelopeProjection["sourceAdmissions"]>[number];
const FLAGGABLE = new Set([9, 1111]);
const HOUR = 3_600_000;

/** Keep exact immutable coordinates. Never derive an opening address/epoch from a rumor timestamp. */
export function channelChatEvidence(envelope: Envelope, source: EnvelopeSource): ChannelChatEvidence | undefined {
  const { channelId, writerEpoch } = envelope.plane;
  const address = source.readAddress;
  const epoch = source.readEpoch;
  if (!channelId || address === undefined || epoch === undefined) return;
  if (writerEpoch === undefined ? envelope.wrapAddress !== address : envelope.wrapAddress === address) return;
  return {
    event: decodedFromEnvelope(envelope, source),
    source: {
      channelId,
      read: { address, epoch, beforeMs: source.beforeMs },
      writer: writerEpoch === undefined ? undefined : { writer: envelope.wrapAddress, epoch: writerEpoch },
    },
  };
}

/** CORD-03 §1 and CORD-08 §3 apply independently of completed take-back exceptions. */
export function chatAuthorBanned(envelope: Envelope, policy: ChannelVisibilityPolicy): boolean {
  return envelope.author !== policy.judgment.owner && policy.judgment.isBanned(envelope.author);
}

/** Expiry is read from the authenticated rumor, never from a current setting. */
export function chatExpired(envelope: Envelope, nowMs: number): boolean {
  return isRumorExpired(envelope.rumor, nowMs / 1000);
}

/** CORD-03 §1/§3 judges already authenticated exact evidence. */
export function chatVerdict(
  envelope: Envelope,
  source: EnvelopeSource,
  policy: ChannelVisibilityPolicy,
  nowMs: number,
  takeBack = false,
): ChannelChatVerdict {
  if (chatExpired(envelope, nowMs) || !policy.acceptsSource(envelope, source)) return "drop";
  const chat = channelChatEvidence(envelope, source);
  if (!chat) return "drop";
  return judgeChannelChat(chat, { ...policy.judgment, nowMs, takeBack });
}

/** An incomplete memberlist cannot be used to negate a possible post-in-flight or manager vouch. */
export function needsCompleteWriterJudgment(
  envelope: Envelope,
  source: EnvelopeSource,
  policy: ChannelVisibilityPolicy,
  nowMs: number,
): boolean {
  if (policy.departureComplete !== false || chatAuthorBanned(envelope, policy) || chatTooEarly(envelope, nowMs)) {
    return false;
  }
  const judgment = {
    ...policy.judgment,
    isMember: (author: string) => author === envelope.author || policy.judgment.isMember(author),
    departures: (author: string) => author === envelope.author ? [] : policy.judgment.departures(author),
  };
  return chatVerdict(envelope, source, { ...policy, judgment }, nowMs, true) === "standing";
}

/** Read immutable prior admission for exactly this source. An alternate source never inherits it. */
export function sourceAdmission(envelope: StoredEnvelope, source: EnvelopeSource): Admission | undefined {
  return envelope.projection.sourceAdmissions?.find((state) => state.sourceKey === sourceKey(source));
}

/** Apply a source decision without overriding another source that still stands. */
export function projectSources(
  previous: StoredEnvelope | undefined,
  updates: readonly Admission[],
): EnvelopeProjection {
  const admissions = new Map(previous?.projection.sourceAdmissions?.map((state) => [state.sourceKey, state]));
  for (const state of updates) admissions.set(state.sourceKey, state);
  const sourceAdmissions = [...admissions.values()];
  const history = sourceAdmissions.filter(({ disposition }) => disposition === "history");
  const disposition = history.length
    ? "history"
    : sourceAdmissions.some(({ disposition }) => disposition === "held")
    ? "held"
    : "hidden";
  return {
    disposition,
    judgmentRevision: (previous?.projection.judgmentRevision ?? 0) + 1,
    admittedHistory: sourceAdmissions.some(({ admittedHistory }) => admittedHistory),
    silent: history.length > 0 && history.every(({ silent }) => silent),
    sourceAdmissions,
  };
}

/** Roster/clock changes can hide historical history, or rejudge held evidence without fabricating a new admission. */
export function visibleChat(
  envelope: StoredEnvelope,
  policy: ChannelVisibilityPolicy,
  viewer: string,
  includeFlagged: boolean,
  nowMs: number,
  includePinSelfScrubs = false,
  includeExpiredPinEdits = false,
  verifiedStandingScrub?: string,
): ChannelVisibleRow | undefined {
  const pinSelfScrub = includePinSelfScrubs && envelope.rumor.kind === 5;
  const expiredEdit = includeExpiredPinEdits && envelope.rumor.kind === 3302;
  const banned = chatAuthorBanned(envelope, policy);
  if (
    envelope.ms > nowMs || (!expiredEdit && chatExpired(envelope, nowMs)) ||
    (!pinSelfScrub && chatAuthorBanned(envelope, policy)) ||
    policy.hidden?.(envelope)
  ) return;
  let flagged: ChannelVisibleRow | undefined;
  for (const source of envelope.sources) {
    if (!policy.acceptsSource(envelope, source) || envelope.ms >= (source.beforeMs ?? Infinity)) continue;
    const state = sourceAdmission(envelope, source);
    if (state?.effectOnly === "pin-self-scrub") {
      if (pinSelfScrub) return { envelope, source, status: "history", silent: true };
      continue;
    }
    if (banned && verifiedStandingScrub !== sourceKey(source)) continue;
    if (state?.disposition === "history") {
      return { envelope, source, status: "history", silent: state.silent === true };
    }
    if (state?.disposition !== "held" || expiredEdit && chatExpired(envelope, nowMs)) continue;
    const judgment = chatVerdict(envelope, source, policy, nowMs);
    // A promoted source becomes history only after admission is durable; otherwise a policy race
    // could apply new-arrival judgment to a post already displayed as history.
    if (
      judgment === "held" && includeFlagged && FLAGGABLE.has(envelope.rumor.kind) &&
      (viewer === policy.judgment.owner ||
        (!policy.judgment.isBanned(viewer) && policy.judgment.isMember(viewer) && policy.judgment.manages(viewer)))
    ) flagged = { envelope, source, status: "flagged", silent: true };
  }
  return flagged;
}

/** A verified return more than an hour ahead is let go, not flagged or preserved by missing capacity. */
export function chatTooEarly(envelope: Envelope, nowMs: number): boolean {
  return envelope.ms > nowMs + HOUR;
}
