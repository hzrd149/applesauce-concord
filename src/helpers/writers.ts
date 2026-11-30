// CORD-03 §1: writer certificates, append-only Writers ledgers, and their windows.
import { getEventHash, schnorr, sha256 } from "./crypto-provider.ts";
import { numberToBytesBE } from "@noble/curves/utils.js";
import { bytesToHex, concatBytes, hexToBytes, utf8ToBytes } from "@noble/hashes/utils.js";
import type { EventTemplate } from "applesauce-core/helpers/event";
import type { DecodedEvent } from "../types.ts";
import { editionBinding, writersLocator } from "./crypto.ts";
import { readEditionWire64 } from "./edition-wire.ts";

const HEX32 = /^[0-9a-f]{64}$/i;
const LOWER_SIGNATURE = /^[0-9a-f]{128}$/;
const LIMIT = 64;
const TEN_MINUTES = 600_000;
const HOUR = 3_600_000;

/** Return a normalized x-only public key, refusing nonpoints (CORD-03 §1). */
export function readWriterPoint(input: unknown): string | undefined {
  if (typeof input !== "string" || !HEX32.test(input)) return;
  try {
    schnorr.utils.lift_x(BigInt(`0x${input}`));
    return input.toLowerCase();
  } catch {
    return undefined;
  }
}

/** Frozen BIP-340 message for a writer certificate, the id of the unsigned kind 3320 event. */
export function writerCertificateId(
  communityId: string,
  channelId: string,
  epoch: number,
  writer: string,
  certifier: string,
): string {
  if (![communityId, channelId, writer, certifier].every((id) => HEX32.test(id)) || !integer(epoch) || epoch < 1) {
    throw new Error("Invalid writer certificate coordinates");
  }
  const digest = sha256(concatBytes(
    utf8ToBytes("concord/writer-cert"),
    hexToBytes(communityId),
    hexToBytes(channelId),
    numberToBytesBE(epoch, 8),
    hexToBytes(writer),
  ));
  return getEventHash({
    pubkey: certifier.toLowerCase(),
    created_at: 0,
    kind: 3320,
    tags: [["digest", bytesToHex(digest)]],
    content: "",
  });
}

/** Sign the certificate for one real author, not for the outer writer address. */
export function signWriterCertificate(
  communityId: string,
  channelId: string,
  epoch: number,
  writer: string,
  certifierSecret: Uint8Array,
): string {
  const certifier = bytesToHex(schnorr.getPublicKey(certifierSecret));
  const id = writerCertificateId(communityId, channelId, epoch, writer, certifier);
  return bytesToHex(schnorr.sign(hexToBytes(id), certifierSecret));
}

/** Check a certificate against the exact Community, Channel, writer epoch, author and ledger certifier. */
export function verifyWriterCertificate(
  signature: unknown,
  communityId: string,
  channelId: string,
  epoch: number,
  writer: string,
  certifier: string,
): boolean {
  if (typeof signature !== "string" || !LOWER_SIGNATURE.test(signature)) return false;
  try {
    return schnorr.verify(
      hexToBytes(signature),
      hexToBytes(writerCertificateId(communityId, channelId, epoch, writer, certifier)),
      hexToBytes(certifier),
    );
  } catch {
    return false;
  }
}

/** The first wcert tag is decisive, including when malformed. */
export function readWriterCertificate(tags: readonly string[][]): string | undefined {
  const tag = tags.find(([name]) => name === "wcert");
  return tag?.length === 2 && LOWER_SIGNATURE.test(tag[1]) ? tag[1] : undefined;
}

/** A normalized mint, transition, stop, or forward-compatible entry with its original JSON fields. */
export type WriterLedgerEntry =
  & { readonly at: number; readonly raw: Readonly<Record<string, unknown>> }
  & (
    | { readonly kind: "writer"; epoch: number; writer: string; root: number; by: string; certifier?: string }
    | { readonly kind: "open" }
    | { readonly kind: "stop"; member: string; from: number }
    | { readonly kind: "unknown" }
  );

/** A writer address retained in the capped retired list; its end is exclusive. */
export interface RetiredWriterWindow {
  readonly epoch: number;
  readonly writer: string;
  readonly from: number;
  readonly to: number;
  readonly certifier?: string;
}

/** Structurally valid Writer document; only the Control fold can supply authorization. */
export interface WritersEdition {
  readonly source: DecodedEvent;
  readonly channelId: string;
  readonly hash: string;
  readonly version: bigint;
  readonly prevHash?: string;
  readonly vac?: [string, string, string];
  readonly ledger: readonly WriterLedgerEntry[];
  readonly retired: readonly RetiredWriterWindow[];
  /** Preserve exact Channel and retired spellings when validating a history append. */
  readonly rawChannel: string;
  readonly rawRetired: readonly (readonly unknown[])[];
  readonly rawBody: Readonly<Record<string, unknown>>;
}

function integer(value: unknown): value is number {
  return typeof value === "number" && Number.isSafeInteger(value) && value >= 0;
}

function record(value: unknown): value is Record<string, unknown> {
  return value !== null && typeof value === "object" && !Array.isArray(value);
}

function parseEntry(
  raw: unknown,
  readPoint: typeof readWriterPoint = readWriterPoint,
): WriterLedgerEntry | undefined {
  if (!record(raw) || !integer(raw.at)) return;
  const at = raw.at;
  const reserved = ["open", "epoch", "writer", "root", "by", "stop"];
  const keys = reserved.filter((key) => Object.hasOwn(raw, key));
  if (keys.includes("open")) return keys.length === 1 && raw.open === true ? { kind: "open", at, raw } : undefined;
  if (keys.includes("stop")) {
    const member = readPoint(raw.stop);
    if (keys.length !== 1 || !member) return;
    if (typeof raw.from === "number" && Number.isInteger(raw.from) && !integer(raw.from)) return;
    const from = integer(raw.from) ? Math.min(raw.from, at) : at;
    return { kind: "stop", at, raw, member, from };
  }
  if (keys.length > 0) {
    const writer = readPoint(raw.writer);
    const certifier = readPoint(raw.certifier);
    if (
      keys.length !== 4 || !integer(raw.epoch) || raw.epoch < 1 || !integer(raw.root) || !writer ||
      (Object.hasOwn(raw, "certifier") && !certifier) || typeof raw.by !== "string" || !HEX32.test(raw.by)
    ) return;
    return { kind: "writer", at, raw, epoch: raw.epoch, writer, root: raw.root, by: raw.by.toLowerCase(), certifier };
  }
  return { kind: "unknown", at, raw };
}

/** Check CORD-03 §1 structure, coordinate, community marking, and the newest entry's seal-signer/time binding. */
export function parseWritersEdition(input: DecodedEvent, communityId: string): WritersEdition | undefined {
  return createWritersEditionParser(communityId)(input);
}

/** Internal Control-fold parser: share deterministic point checks only within its owning invocation. */
export function createWritersEditionParser(
  communityId: string,
): (input: DecodedEvent) => WritersEdition | undefined {
  const points = new Map<string, string | undefined>();
  const parsed = new WeakMap<DecodedEvent, WritersEdition | undefined>();
  let scope: { cid: Uint8Array; binding: string } | undefined;
  const readPoint: typeof readWriterPoint = (value) => {
    if (typeof value !== "string") return undefined;
    if (!points.has(value)) points.set(value, readWriterPoint(value));
    return points.get(value);
  };
  return (input) => {
    if (!parsed.has(input)) {
      if (!HEX32.test(communityId) || input.sealKind !== 20014 || input.rumor.pubkey !== input.author) return;
      if (!scope) {
        const cid = hexToBytes(communityId);
        scope = { cid, binding: editionBinding(cid) };
      }
      parsed.set(input, parseWritersDocument(input, scope.cid, scope.binding, readPoint));
    }
    return parsed.get(input);
  };
}

function parseWritersDocument(
  input: DecodedEvent,
  cid: Uint8Array,
  binding: string,
  readPoint: typeof readWriterPoint,
): WritersEdition | undefined {
  const wire = readEditionWire64(input, binding);
  if (!wire || wire.vsk !== 18 || !wire.marked || wire.version === 0n) return;
  // Unlike legacy Control documents the Writers ledger requires an explicit version.
  if (!input.rumor.tags.some(([name]) => name === "ev")) return;
  let body: unknown;
  try {
    body = JSON.parse(input.rumor.content);
  } catch {
    return undefined;
  }
  if (!record(body)) return;
  const { channel, ledger: entries, retired: past = [] } = body;
  if (typeof channel !== "string" || !HEX32.test(channel) || wire.eid !== writersLocator(cid, channel)) return;
  if (
    !Array.isArray(entries) || entries.length < 1 || entries.length > LIMIT ||
    !Array.isArray(past) || past.length > LIMIT
  ) return;
  if (BigInt(wire.version) < BigInt(entries.length + past.length)) return;

  let epoch = 0;
  const retired: RetiredWriterWindow[] = [];
  for (const item of past) {
    if (!Array.isArray(item) || (item.length !== 4 && item.length !== 5)) return;
    const [next, address, from, to, certifierKey] = item;
    const writer = readPoint(address);
    const certifier = readPoint(certifierKey);
    if (
      !integer(next) || next <= epoch || !writer || !integer(from) || !integer(to) || to < from ||
      (item.length === 5 && !certifier)
    ) return;
    retired.push({ epoch: next, writer, from, to, certifier });
    epoch = next;
  }

  const ledger: WriterLedgerEntry[] = [];
  let at = 0;
  let moving: "writer" | "open" | undefined;
  for (const item of entries) {
    const entry = parseEntry(item, readPoint);
    if (!entry || entry.at < at) return;
    at = entry.at;
    if (entry.kind === "writer") {
      if (entry.epoch <= epoch) return;
      epoch = entry.epoch;
      moving = "writer";
    } else if (entry.kind === "open") moving = "open";
    else if (entry.kind === "stop") {
      if (moving === "open" || (moving === undefined && !retired.some((w) => w.from <= at && at <= w.to))) return;
    }
    ledger.push(entry);
  }

  const newest = ledger[ledger.length - 1];
  if (
    !integer(input.rumor.created_at) || Math.abs(newest.at - input.rumor.created_at * 1000) > TEN_MINUTES ||
    (newest.kind === "writer" && newest.by !== input.author.toLowerCase())
  ) return;
  return {
    source: input,
    channelId: channel.toLowerCase(),
    hash: wire.hash,
    version: BigInt(wire.version),
    prevHash: wire.prevHash,
    vac: wire.vac,
    ledger,
    retired,
    rawChannel: channel,
    rawRetired: past,
    rawBody: body,
  };
}

// JSON object key order and whitespace have no meaning (CORD-04 §1). Field values, including hex spellings
// and unknown fields, do: only the interpretation of a key ever normalizes hex, not an append's history.
function sameJson(a: unknown, b: unknown): boolean {
  const stack: [unknown, unknown][] = [[a, b]];
  while (stack.length) {
    const [x, y] = stack.pop()!;
    if (x === y) continue;
    if (Array.isArray(x) && Array.isArray(y) && x.length === y.length) {
      for (let i = 0; i < x.length; i++) stack.push([x[i], y[i]]);
    } else if (record(x) && record(y)) {
      const names = Object.keys(x);
      if (names.length !== Object.keys(y).length || names.some((name) => !Object.hasOwn(y, name))) return false;
      for (const name of names) stack.push([x[name], y[name]]);
    } else return false;
  }
  return true;
}

/** Validate a verbatim append, including the derived retirement record if the cap drops a writer. */
export function extendsWritersEdition(prior: WritersEdition, next: WritersEdition): boolean {
  if (next.prevHash !== prior.hash || next.version !== prior.version + 1n || next.rawChannel !== prior.rawChannel) {
    return false;
  }
  const full = prior.ledger.length === LIMIT;
  const was = full ? prior.ledger.slice(1) : prior.ledger;
  if (next.ledger.length !== was.length + 1 || was.some((entry, i) => !sameJson(entry.raw, next.ledger[i].raw))) {
    return false;
  }
  const expected = appendRetired(prior, next.ledger);
  return expected !== undefined && sameJson(next.rawRetired, expected);
}

function appendRetired(
  prior: WritersEdition,
  next: readonly WriterLedgerEntry[],
): readonly (readonly unknown[])[] | undefined {
  const dropped = prior.ledger.length === LIMIT ? prior.ledger[0] : undefined;
  if (dropped?.kind !== "writer") return prior.rawRetired;
  const moving = next.find((entry) => entry.kind === "writer" || entry.kind === "open");
  if (!moving) return;
  const retired = [...prior.rawRetired, [
    dropped.epoch,
    dropped.raw.writer,
    dropped.at,
    moving.at,
    ...(dropped.certifier ? [dropped.raw.certifier] : []),
  ]];
  return retired.slice(-LIMIT);
}

/** Timestamp a new ledger entry after the newest plausible Chat event and the held head. */
export function writerEntryTime(nowMs: number, held: WritersEdition | undefined, postTimes: Iterable<number>): number {
  let at = Math.max(nowMs, held?.ledger[held.ledger.length - 1].at ?? 0);
  for (const time of postTimes) {
    if (integer(time) && time - nowMs < TEN_MINUTES) at = Math.max(at, time + 1);
  }
  return at;
}

/** Prepare a marked unsigned Writer edition from the actual held head; its caller must re-read before publishing. */
export function buildWritersAppend(
  communityId: string,
  channelId: string,
  author: string,
  nowMs: number,
  entryFields: Readonly<Record<string, unknown>>,
  prior?: WritersEdition,
  vac?: [string, string, string],
): EventTemplate {
  if (
    !HEX32.test(communityId) || !HEX32.test(channelId) || !integer(nowMs) ||
    (prior && prior.channelId !== channelId.toLowerCase())
  ) throw new Error("Invalid Writers append binding");
  const entry = parseEntry(entryFields);
  const last = prior?.ledger[prior.ledger.length - 1];
  const lastMoving = prior?.ledger.slice().reverse().find(({ kind }) => kind === "writer" || kind === "open");
  const highestEpoch = Math.max(
    0,
    ...(prior?.retired.map(({ epoch }) => epoch) ?? []),
    ...(prior?.ledger.flatMap((item) => item.kind === "writer" ? [item.epoch] : []) ?? []),
  );
  if (
    !entry || entry.at > nowMs + HOUR || (last && entry.at < last.at) ||
    (entry.kind === "stop" && lastMoving?.kind !== "writer") ||
    (entry.kind === "writer" && (entry.epoch !== highestEpoch + 1 || !entry.certifier || entry.by !== author))
  ) {
    throw new Error("Invalid Writers entry");
  }
  const ledger = [...(prior?.ledger ?? []), entry].slice(-LIMIT);
  const retired = prior ? appendRetired(prior, ledger) : [];
  if (!retired) throw new Error("Cannot retire a live writer entry");
  const cid = hexToBytes(communityId);
  const version = (prior?.version ?? 0n) + 1n;
  if (version > 0xffffffffffffffffn) throw new Error("Writers edition version exhausted");
  return {
    kind: 3308,
    created_at: Math.floor(Math.max(nowMs, entry.at) / 1000),
    content: JSON.stringify({
      ...prior?.rawBody,
      channel: prior?.rawChannel ?? channelId.toLowerCase(),
      ledger: ledger.map(({ raw }) => raw),
      ...(retired.length ? { retired } : {}),
    }),
    tags: [
      ["vsk", "18"],
      ["eid", writersLocator(cid, channelId)],
      ["ev", String(version)],
      ...(prior ? [["ep", prior.hash]] : []),
      ...(vac ? [["vac", ...vac]] : []),
      ["eh", "2"],
      ["eb", editionBinding(cid)],
    ],
  };
}

/** The known interval of one writer address. Historical windows may not expose their original root or minter. */
export interface WriterWindow extends Omit<RetiredWriterWindow, "to"> {
  readonly to?: number;
  readonly root?: number;
  readonly by?: string;
  /** Effective per-member stop times, including stops surviving the writer's retirement. */
  readonly stops: ReadonlyMap<string, number>;
}

/** One Channel's selected ledger and the precise sources the selection relied on. */
export interface WritersLedgerState {
  readonly head: WritersEdition;
  /** Fresh reader verdict for compaction; a retained head lacking current authority never qualifies. */
  readonly authorizedHead?: WritersEdition;
  readonly chain: readonly WritersEdition[];
  readonly windows: readonly WriterWindow[];
  /** Proven open intervals, including a known pre-first-mint era; unknown truncated history isn't open by default. */
  readonly openWindows: readonly { readonly from: number; readonly to?: number }[];
  /** The newest moving entry only; compare its root with held material before publishing. */
  readonly activeWriter?: Extract<WriterLedgerEntry, { kind: "writer" }>;
}

/** Inputs supplied by the Control fold, never inferred from relay presence or a valid signature alone. */
export interface WritersLedgerOptions {
  readonly nowMs: number;
  readonly authorize: (edition: WritersEdition) => boolean;
  readonly floor?: WritersLedgerState;
  /** Proof the source was carried on an accepted Refounding root, not simply that its predecessor is missing. */
  readonly isCompacted?: (edition: WritersEdition) => boolean;
  /** A ban without exact Tenure voids even a previously held source (CORD-04 §1). */
  readonly isVoided?: (edition: WritersEdition) => boolean;
}

type Path = { head: WritersEdition; prior?: Path; root: WritersEdition };

function prefer(candidate: Path, held: Path | undefined): boolean {
  if (!held) return true;
  if (candidate.head.version !== held.head.version) return candidate.head.version > held.head.version;
  if (candidate.root.source.rumor.id !== held.root.source.rumor.id) {
    return candidate.root.source.rumor.id < held.root.source.rumor.id;
  }
  return candidate.head.source.rumor.id < held.head.source.rumor.id;
}

function pathToArray(path: Path): WritersEdition[] {
  const chain: WritersEdition[] = [];
  for (let item: Path | undefined = path; item; item = item.prior) chain.push(item.head);
  return chain.reverse();
}

function pathWindows(chain: readonly WritersEdition[]): WriterWindow[] {
  const head = chain[chain.length - 1];
  const windows = new Map<number, WriterWindow>();
  for (const { ledger, retired } of chain) {
    for (const window of retired) {
      windows.set(window.epoch, { ...windows.get(window.epoch), ...window, stops: new Map() });
    }
    let active: WriterWindow | undefined;
    for (const entry of ledger) {
      if (entry.kind !== "writer" && entry.kind !== "open") continue;
      if (active) windows.set(active.epoch, { ...active, to: entry.at });
      active = entry.kind === "writer"
        ? {
          epoch: entry.epoch,
          writer: entry.writer,
          certifier: entry.certifier,
          root: entry.root,
          by: entry.by,
          from: entry.at,
          stops: new Map(),
        }
        : undefined;
      if (active) windows.set(active.epoch, active);
    }
  }
  let active: WriterWindow | undefined;
  let seenMoving = false;
  for (const entry of head.ledger) {
    if (entry.kind === "writer" || entry.kind === "open") {
      seenMoving = true;
      active = entry.kind === "writer" ? windows.get(entry.epoch) : undefined;
    }
    if (entry.kind !== "stop") continue;
    const targets = active ? [active] : seenMoving ? [] : head.retired
      .filter(({ from, to }) => from <= entry.at && entry.at <= to)
      .map(({ epoch }) => windows.get(epoch)!);
    for (const window of targets) {
      const stops = new Map(window.stops);
      stops.set(entry.member, Math.min(stops.get(entry.member) ?? entry.from, entry.from));
      const updated = { ...window, stops };
      windows.set(window.epoch, updated);
      if (active?.epoch === window.epoch) active = updated;
    }
  }
  return [...windows.values()].sort((a, b) => a.epoch - b.epoch);
}

function pathOpenWindows(chain: readonly WritersEdition[]): { from: number; to?: number }[] {
  const first = chain[0];
  const complete = first.version === BigInt(first.ledger.length) && first.retired.length === 0;
  const seen = new Map<number, { from: number; to?: number }>();
  if (complete) {
    const firstMove = first.ledger.find(({ kind }) => kind === "writer" || kind === "open");
    seen.set(0, { from: 0, to: firstMove?.at });
  }
  for (const { ledger } of chain) {
    let open = complete && seen.get(0)?.to === undefined ? seen.get(0) : undefined;
    for (const entry of ledger) {
      if (entry.kind !== "writer" && entry.kind !== "open") continue;
      if (open) seen.set(open.from, { from: open.from, to: entry.at });
      open = entry.kind === "open" ? { from: entry.at } : undefined;
      if (open) seen.set(open.from, open);
    }
  }
  return [...seen.values()].filter(({ from, to }) => to === undefined || from < to);
}

/**
 * Fold CORD-03 §1 Writers candidates for one Channel. The fresh walk only traverses standing predecessors.
 * The tracking walk may build on previously admitted sources, with no rank-based fork change or downgrade.
 */
export function foldWritersLedger(
  candidates: Iterable<WritersEdition>,
  options: WritersLedgerOptions,
): WritersLedgerState | undefined {
  const supplied = [...candidates];
  const floor = options.floor;
  const channel = floor?.head.channelId ?? supplied[0]?.channelId;
  const served = [...supplied, ...(floor?.chain ?? [])].filter((edition) => edition.channelId === channel);
  const sources = new Set(served.map(({ hash }) => hash));
  const auth = new Map<WritersEdition, boolean>();
  for (const edition of served) {
    auth.set(
      edition,
      !options.isVoided?.(edition) &&
        edition.ledger[edition.ledger.length - 1].at <= options.nowMs + HOUR && options.authorize(edition),
    );
  }
  served.sort((a, b) =>
    a.version === b.version
      ? a.source.rumor.id === b.source.rumor.id ? 0 : a.source.rumor.id < b.source.rumor.id ? -1 : 1
      : a.version < b.version
      ? -1
      : 1
  );
  const fresh = new Map<string, Path>();
  const tracking = new Map<string, Path>();
  let held: Path | undefined;
  let authorized: Path | undefined;
  for (const edition of floor?.chain ?? []) {
    if (options.isVoided?.(edition)) break;
    held = { head: edition, prior: held, root: held?.root ?? edition };
    tracking.set(edition.hash, held);
  }
  let best = held;
  for (const edition of served) {
    if (!auth.get(edition)) continue;
    const root = edition.version === 1n
      ? edition.prevHash === undefined && edition.ledger.length === 1 && edition.retired.length === 0
      : edition.prevHash !== undefined && !sources.has(edition.prevHash) && options.isCompacted?.(edition);
    const extend = (paths: Map<string, Path>, allowCompaction: boolean): Path | undefined => {
      const prior = edition.prevHash === undefined ? undefined : paths.get(edition.prevHash);
      if (prior && extendsWritersEdition(prior.head, edition)) return { head: edition, prior, root: prior.root };
      if (root && (edition.version === 1n || allowCompaction)) return { head: edition, root: edition };
      return undefined;
    };
    const current = extend(fresh, true);
    if (current && prefer(current, fresh.get(edition.hash))) fresh.set(edition.hash, current);
    if (current && prefer(current, authorized)) authorized = current;
    const tracked = extend(tracking, !floor);
    if (!tracked) continue;
    if (prefer(tracked, tracking.get(edition.hash))) tracking.set(edition.hash, tracked);
    // CORD-03 §1: at a held floor, compare the inner ids directly.
    if (held && best?.head.version === held.head.version && tracked.head.version === held.head.version) {
      if (tracked.head.source.rumor.id < best.head.source.rumor.id) best = tracked;
    } else if (prefer(tracked, best)) best = tracked;
  }
  if (!best) return;
  const chain = pathToArray(best);
  const moving = [...best.head.ledger].reverse().find((entry) => entry.kind === "writer" || entry.kind === "open");
  return {
    head: best.head,
    authorizedHead: authorized?.head,
    chain,
    windows: pathWindows(chain),
    openWindows: pathOpenWindows(chain),
    activeWriter: moving?.kind === "writer" ? moving : undefined,
  };
}
