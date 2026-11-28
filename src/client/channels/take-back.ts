import { sha256 } from "../../helpers/crypto-provider.ts";
import { bytesToHex } from "@noble/hashes/utils.js";
import type { Filter } from "applesauce-core/helpers/filter";
import type { NostrEvent } from "applesauce-core/helpers/event";
import {
  catchError,
  defaultIfEmpty,
  defer,
  filter,
  firstValueFrom,
  map,
  merge,
  of,
  take,
  takeUntil,
  timer,
} from "rxjs";
import type { Observable } from "rxjs";
import type {
  EnvelopeSource,
  StoredEnvelope,
  TakeBackObligation,
  TakeBackScan,
} from "../storage/envelopes/database.ts";
import { sourceKey } from "../storage/envelopes/evidence.ts";
import { channelChatEvidence, type ChannelVisibilityPolicy } from "./channel-visibility.ts";
import {
  type ChannelChatReadKey,
  departureCuts,
  openChannelChat,
  writerTakeBackFrom,
} from "../../helpers/channel-chat.ts";

const MAX_RELAYS = 32;
// Leave room under the database's 64 KiB record limit for entries and unresolved member cutoffs.
const MAX_DEPARTURES = 300;
const TAKEN_BACK_KINDS = new Set([9, 11, 1111, 3302]);
const encoder = new TextEncoder();
function digest(value: unknown): string {
  return bytesToHex(sha256(encoder.encode(JSON.stringify(value))));
}

type Entry = readonly [key: string, from: number];
interface AuthorityBaseline {
  readonly policy: string;
  readonly departureComplete?: boolean;
  readonly triggerPolicy?: string;
  readonly head?: string;
  readonly entries: readonly Entry[];
  readonly departures: readonly string[];
  readonly global: number | null;
  readonly affectedMembers: Readonly<Record<string, number>>;
  readonly catchup?: { readonly after: number; readonly through: number };
}

function baseline(scan?: TakeBackScan): AuthorityBaseline | undefined {
  return scan?.authorityBaseline as AuthorityBaseline | undefined;
}

/** Keep the previous settled leaf and pending range with the scan, not in a volatile map. */
export function nextTakeBackScan(
  id: string,
  channelId: string,
  policy: ChannelVisibilityPolicy,
  prior?: TakeBackScan,
): TakeBackScan | undefined {
  const ledger = policy.judgment.ledger;
  if (!policy.settled || ledger === "unavailable") return;
  const old = baseline(prior);
  const departureComplete = policy.departureComplete !== false;
  if (old?.policy === policy.revision && old.departureComplete === departureComplete) return;
  const additions = (ledger?.head.ledger ?? []).filter((entry) => entry.kind !== "unknown").map((entry) => ({
    key: digest(entry.raw),
    from: entry.kind === "stop" ? entry.from : entry.at,
    triggers: entry.kind === "stop" || entry.kind === "writer",
  }));
  const oldEntries = new Set(old?.entries.map(([key]) => key));
  const newEntries = new Set(additions.map(({ key }) => key));
  const newHead = ledger?.head.hash;
  let global = Infinity;
  if (old?.head !== newHead) {
    if (!old) global = writerTakeBackFrom(undefined, ledger) ?? Infinity;
    else {
      // A fast-forward crossing compaction still includes its intermediate accepted append entries.
      const ancestor = ledger?.chain.findIndex(({ hash }) => hash === old.head) ?? -1;
      if (ledger && ancestor >= 0) {
        for (let i = ancestor + 1; i < ledger.chain.length; i++) {
          const entry = ledger.chain[i].ledger.at(-1);
          if (entry?.kind === "writer") global = Math.min(global, entry.at);
          if (entry?.kind === "stop") global = Math.min(global, entry.from);
        }
      } else {
        for (const entry of additions) {
          if (entry.triggers && !oldEntries.has(entry.key)) global = Math.min(global, entry.from);
        }
      }
      if (old.head && !ledger?.chain.some(({ hash }) => hash === old.head)) {
        for (const [key, from] of old.entries) {
          if (!newEntries.has(key)) global = Math.min(global, from);
        }
      }
    }
  }
  const departures: string[] = [];
  const affected = new Map(Object.entries(old?.affectedMembers ?? {}));
  const priorDepartures = new Set(old?.departures);
  const firstWindow = Math.min(...(ledger?.windows ?? []).map(({ from }) => from));
  let departure = Infinity;
  for (const [author, spans] of policy.departures) {
    for (const { from, kickedAt, kicks } of spans) {
      if (departures.length === MAX_DEPARTURES) throw new RangeError("Writer departures exceed the take-back budget");
      const item = digest([author, from, kickedAt, kicks]);
      departures.push(item);
      if (!departureComplete || !Number.isFinite(firstWindow) || priorDepartures.has(item)) continue;
      const earliest = Math.max(from, firstWindow);
      departure = Math.min(departure, earliest);
      affected.set(author, Math.min(earliest, affected.get(author) ?? Infinity));
    }
  }
  const reconcilesMembership = departureComplete && old?.departureComplete === false &&
    (old.global !== null || Object.keys(old.affectedMembers).length > 0);
  const activates = Math.min(global, departure) < Infinity || reconcilesMembership;
  if (affected.size > MAX_DEPARTURES) throw new RangeError("Unresolved writer departure budget exhausted");
  const mergedGlobal = Math.min(global, old?.global ?? Infinity);
  let mergedDeparture = Infinity;
  for (const from of affected.values()) mergedDeparture = Math.min(mergedDeparture, from);
  const proof: AuthorityBaseline = {
    policy: policy.revision,
    departureComplete,
    triggerPolicy: activates ? policy.revision : old?.triggerPolicy,
    head: newHead,
    entries: additions.map(({ key, from }) => [key, from]),
    departures: departureComplete ? departures : old?.departures ?? [],
    global: Number.isFinite(mergedGlobal) ? mergedGlobal : null,
    affectedMembers: Object.fromEntries(affected),
    catchup: activates ? undefined : old?.catchup,
  };
  return {
    type: "scan",
    id,
    channelId,
    revision: (prior?.revision ?? 0) + Number(activates || !prior),
    earliestMs: Number.isFinite(Math.min(mergedGlobal, mergedDeparture)) ? Math.min(mergedGlobal, mergedDeparture) : 0,
    cursor: activates ? undefined : prior?.cursor,
    complete: activates ? false : prior?.complete ?? true,
    authorityBaseline: proof,
  };
}

/** After the scan and all current obligations settle, keep only the authority baseline for restart. */
export function releaseTakeBackRange(scan: TakeBackScan): TakeBackScan | undefined {
  const proof = baseline(scan);
  if (!proof || (proof.global === null && !Object.keys(proof.affectedMembers).length)) return;
  return {
    ...scan,
    earliestMs: 0,
    authorityBaseline: { ...proof, global: null, affectedMembers: {}, catchup: undefined },
  };
}

/** Optional monotonic insertion catch-up of the original snapshot; relay merges do not widen it. */
export function takeBackCatchup(scan: TakeBackScan): AuthorityBaseline["catchup"] {
  return baseline(scan)?.catchup;
}

/** Persist the bounded insertion interval before advancing beyond the initial snapshot. */
export function beginTakeBackCatchup(scan: TakeBackScan, after: number, through: number): TakeBackScan {
  const proof = baseline(scan);
  return { ...scan, cursor: undefined, complete: false, authorityBaseline: { ...proof, catchup: { after, through } } };
}

/** Catch-up must not reinterpret arrivals already judged against this trigger as historical. */
export function alreadyJudgedAtTrigger(scan: TakeBackScan, admissionPolicy: string | undefined): boolean {
  const proof = baseline(scan);
  return admissionPolicy !== undefined &&
    (admissionPolicy === proof?.triggerPolicy || admissionPolicy === proof?.policy);
}

/** A departure alone applies only to the affected member's writer posts or edits at/after their first window. */
export function sourceNeedsTakeBack(
  row: StoredEnvelope,
  policy: ChannelVisibilityPolicy,
  scan: TakeBackScan,
): boolean {
  const trigger = baseline(scan);
  if (!trigger || !TAKEN_BACK_KINDS.has(row.rumor.kind)) return false;
  if (trigger.global !== null && row.ms >= trigger.global) return true;
  const windows = policy.judgment.ledger;
  if (
    row.plane.writerEpoch === undefined || row.ms < (trigger.affectedMembers[row.author] ?? Infinity) ||
    !windows || windows === "unavailable"
  ) return false;
  const window = windows.windows.find(({ writer, epoch }) =>
    writer === row.wrapAddress && epoch === row.plane.writerEpoch
  );
  if (!window) return false;
  return departureCuts(window, row.ms, window.to ?? Infinity, policy.departures.get(row.author) ?? []);
}

/** One obligation key per immutable source. A newer trigger replaces older work using revision CAS. */
export function takeBackId(prefix: string, row: StoredEnvelope, source: EnvelopeSource): string {
  return `${prefix}${row.wrapId}:${digest(sourceKey(source))}`;
}

type Reread = (relay: string, filter: Filter) => Observable<NostrEvent | "EOSE">;
type Progress = NonNullable<TakeBackObligation["relayProgress"]>;
interface RereadResult {
  readonly requested: readonly string[];
  readonly progress: Progress;
  readonly outcome: "verified" | "everywhere-absent" | "incomplete";
}

/** CORD-03 §1: exact positive evidence is usable immediately; negative proof requires EOSE from every relay asked. */
export async function rereadOriginal(
  row: StoredEnvelope,
  source: EnvelopeSource,
  read: ChannelChatReadKey,
  urls: readonly string[],
  reread: Reread,
  timeoutMs: number,
  aborted$: Observable<unknown>,
): Promise<RereadResult> {
  const original = channelChatEvidence(row, source);
  if (!original || read.epoch !== original.source.read.epoch || read.address !== original.source.read.address) {
    return { requested: [], progress: {}, outcome: "incomplete" };
  }
  const requested = [...new Set(urls.slice(0, MAX_RELAYS))];
  const progress = Object.create(null) as Record<string, Progress[string]>;
  for (const relay of requested) progress[relay] = "incomplete";
  const lookup: Filter = { ids: [row.wrapId], authors: [row.wrapAddress], kinds: [1059], limit: 1 };
  const reads = requested.map((relay) =>
    defer(() => {
      let invalid = false;
      return reread(relay, lookup).pipe(
        map((wire): Progress[string] | undefined => {
          if (wire === "EOSE") return invalid ? "incomplete" : "eose";
          if (wire.id !== row.wrapId) return;
          const chat = wire.kind === 1059
            ? openChannelChat(wire, { ...original.source, read: { ...read, beforeMs: original.source.read.beforeMs } })
            : undefined;
          if (chat?.event.rumor.id === row.rumorId && chat.event.wrapId === row.wrapId) return "returned";
          invalid = true;
          return undefined;
        }),
        filter((value): value is Progress[string] => value !== undefined),
        take(1),
        defaultIfEmpty("incomplete" as const),
      );
    }).pipe(
      catchError(() => of("incomplete" as const)),
      map((proof) => {
        progress[relay] = proof;
        return proof === "returned";
      }),
    )
  );
  const verified = await firstValueFrom(
    merge(...reads).pipe(takeUntil(merge(timer(timeoutMs), aborted$)), filter(Boolean)),
    { defaultValue: false },
  );
  return {
    requested,
    progress,
    outcome: verified
      ? "verified"
      : requested.length > 0 && urls.length <= MAX_RELAYS && requested.every((relay) => progress[relay] === "eose")
      ? "everywhere-absent"
      : "incomplete",
  };
}
