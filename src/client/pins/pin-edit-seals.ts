// CORD-04 §7 Edits: a curator republishes a Pin List entry with the Edit's own proof bundle, and the bundle needs the
// Edit's original encrypted seal (createPinProof). The library does not retain seals beyond the wrap layer, so this
// index records them at the route funnel, after the channel binding check and before the rumor is stored. Sync
// rebuilds it on start() as retained and fetched wraps are routed. It holds
// ciphertext seals plus the references to plane conversation keys that `keys.planes` already holds: no secret is
// copied, nothing is logged, and nothing is persisted. Internal: not exported from any barrel.
import { getEventHash, type NostrEvent, type Rumor } from "applesauce-core/helpers/event";

import { isValidEdit } from "../../helpers/edit.ts";
import { rumorExpiration } from "../../helpers/expiration.ts";
import type { PlaneInfo } from "../../helpers/keys.ts";
import { createPinProof, type PinProof, type VerifiedPin, verifyPinEntry } from "../../helpers/pins.ts";
import { hasMalformedMs, rumorMs } from "../../helpers/stream.ts";
import type { DecodedEvent } from "../../types.ts";

/** The most distinct Edits kept per channel. */
export const PIN_EDIT_SEALS_PER_CHANNEL = 512;

/** The most independent source candidates retained for a single Edit. */
export const PIN_EDIT_SOURCES_PER_EDIT = 4;

/** An encrypted seal (kind 20013), the only kind a pin proof can disclose. */
const ENCRYPTED_SEAL = 20013;

interface SealCandidate {
  seal: NostrEvent;
  convKey: Uint8Array;
  wrapId: string;
  source?: string;
}

/** Candidates for one Edit and the authenticated rumor fields shared by all of them. */
interface SealRecord {
  candidates: SealCandidate[];
  /** The recomputed Edit id. */
  id: string;
  /** The message the Edit targets (first `e` tag) and who signed it: the pair "newest of its original" is judged on. */
  target: string;
  author: string;
  ms: number;
  createdAt: number;
  /** The Edit's signed expiry in Unix seconds, if any (CORD-08 §3): the record is judged by it, not by a store row. */
  expiresAt?: number;
  /** Proof already built (or refused, `null`), dropped whenever the candidate list changes. */
  proof?: PinProof | null;
}

/** Whether a record's signed Edit has expired at `now` (Unix seconds), by the library's rule `expiration <= now`. */
function isExpired(record: SealRecord, now: number): boolean {
  return record.expiresAt !== undefined && record.expiresAt <= now;
}

/** Whether `a` is older than `b` in the library's total Edit order: lower time, or equal time and the higher id. */
function isOlder(a: SealRecord, b: SealRecord): boolean {
  return a.ms < b.ms || (a.ms === b.ms && a.id > b.id);
}

/** Recovers the seal an Edit proof needs from wraps already routed, and builds self-checked proofs from it. */
export class PinEditSeals {
  private readonly channels = new Map<string, Map<string, SealRecord>>();

  /**
   * Record the seal of a decoded channel-plane Edit. Anything else is ignored: other planes, other kinds, an Edit with
   * no target, a malformed `ms`, a seal that is not an encrypted seal, a decoded event without its seal, or an Edit
   * already expired at `now`. The Edit is keyed by its recomputed id, never by the id the rumor claims. Only the lowest
   * wrap id per exact authenticated source is kept, so rewraps from one source cannot crowd out alternatives. Only
   * pass an explicit source from an authenticated route. Each note also forgets seals that expired by `now`. Over
   * {@link PIN_EDIT_SEALS_PER_CHANNEL} the oldest Edit by rumor order goes, preferring one that a newer retained Edit of
   * the same message by the same author has superseded, so the newest provable Edit survives a busy channel.
   */
  note(
    info: PlaneInfo,
    decoded: DecodedEvent,
    now: number = Date.now() / 1000,
    source: string | undefined = decoded.wrapAuthor,
  ): void {
    const channelId = info.channelId;
    const seal = decoded.seal;
    const rumor = decoded.rumor;
    if (info.type !== "channel" || !channelId || !seal || seal.kind !== ENCRYPTED_SEAL) return;
    if (info.retiredAt !== undefined && rumor.created_at > info.retiredAt) return;
    if (!isValidEdit(rumor) || hasMalformedMs(rumor)) return;
    const target = rumor.tags.find((tag) => tag[0] === "e")?.[1];
    if (typeof target !== "string") return;
    let id: string;
    try {
      id = getEventHash(rumor);
    } catch {
      return; // Malformed relay input is skipped, never thrown.
    }
    const candidate = { seal, convKey: info.convKey, wrapId: decoded.wrapId, source };
    const record: SealRecord = {
      candidates: [candidate],
      id,
      target,
      author: rumor.pubkey,
      ms: rumorMs(rumor),
      createdAt: rumor.created_at,
      expiresAt: rumorExpiration(rumor),
    };
    if (isExpired(record, now)) return;
    let records = this.channels.get(channelId);
    if (!records) this.channels.set(channelId, records = new Map());
    const known = records.get(id);
    if (known) {
      this.noteCandidate(known, candidate);
    } else {
      records.set(id, record);
    }
    for (const held of records.values()) if (isExpired(held, now)) this.drop(channelId, held.id);
    if (records.size > PIN_EDIT_SEALS_PER_CHANNEL) this.evict(channelId, records);
  }

  /** Keep one candidate per source, upgrading an unlabelled wrap when its exact provenance becomes known. */
  private noteCandidate(record: SealRecord, candidate: SealCandidate): void {
    let candidates = record.candidates;
    if (candidate.source === undefined && candidates.some((held) => held.wrapId === candidate.wrapId)) return;
    if (candidate.source !== undefined) {
      candidates = candidates.filter((held) => held.source !== undefined || held.wrapId !== candidate.wrapId);
    }
    const prior = candidates.find((held) => held.source === candidate.source);
    if (!prior || candidate.wrapId < prior.wrapId) {
      candidates = candidates.filter((held) => held !== prior).concat(candidate)
        .sort((a, b) => a.wrapId < b.wrapId ? -1 : a.wrapId > b.wrapId ? 1 : 0)
        .slice(0, PIN_EDIT_SOURCES_PER_EDIT);
    }
    if (
      candidates.length !== record.candidates.length || candidates.some((held, i) => held !== record.candidates[i])
    ) {
      record.candidates = candidates;
      record.proof = undefined;
    }
  }

  /** Forget only chat seals from this address whose signed seconds exceed the accepted retirement cutoff. */
  invalidateSource(channelId: string, source: string, cutoff: number): void {
    const records = this.channels.get(channelId);
    if (!records) return;
    for (const record of records.values()) {
      if (record.createdAt <= cutoff) continue;
      const candidates = record.candidates.filter((candidate) => candidate.source !== source);
      if (candidates.length === record.candidates.length) continue;
      if (candidates.length === 0) this.drop(channelId, record.id);
      else {
        record.candidates = candidates;
        record.proof = undefined;
      }
    }
  }

  /**
   * The proof of `edit` for a pinned message, or undefined when the Edit's seal is not held, createPinProof refuses it,
   * or the proof does not verify (CORD-04 §7: the entry with this bundle must open to this exact Edit). Memoized; an
   * unknown Edit is not remembered, because its seal may still arrive. A seal whose Edit expired by `now` is forgotten
   * here and yields no proof (CORD-08 §3).
   */
  proof(
    channelId: string,
    pin: Pick<VerifiedPin, "rumor" | "entry">,
    edit: Rumor,
    now: number = Date.now() / 1000,
  ): PinProof | undefined {
    let id: string;
    try {
      id = getEventHash(edit);
    } catch {
      return undefined;
    }
    const record = this.channels.get(channelId)?.get(id);
    if (!record) return undefined;
    if (isExpired(record, now)) {
      this.drop(channelId, id);
      return undefined;
    }
    if (pin.rumor.id !== record.target || pin.rumor.pubkey !== record.author) return undefined;
    if (record.proof !== undefined) return record.proof ?? undefined;
    for (const { seal, convKey } of record.candidates) {
      try {
        const candidate = createPinProof(seal, convKey);
        // The entry as it would be published must open to exactly this Edit.
        if (verifyPinEntry({ ...pin.entry, edit: candidate }, channelId)?.edit?.id === id) {
          record.proof = candidate;
          return candidate;
        }
      } catch {
        // A seal the key cannot open is skipped, not thrown.
      }
    }
    record.proof = null;
    return undefined;
  }

  /** How many distinct Edits a channel holds seals for. */
  size(channelId: string): number {
    return this.channels.get(channelId)?.size ?? 0;
  }

  /**
   * Forget every seal and proof whose signed Edit expired by `now` (Unix seconds; CORD-08 §3), whether or not a store
   * still holds the Edit: the stores' own expiry timers may have removed it before any purge ran.
   */
  forgetExpired(now: number): void {
    for (const [channelId, records] of [...this.channels]) {
      for (const record of [...records.values()]) if (isExpired(record, now)) this.drop(channelId, record.id);
    }
  }

  /** Forget every seal and proof of a channel. */
  dropChannel(channelId: string): void {
    this.channels.delete(channelId);
  }

  /** The ids of the channels that hold seals. */
  channelIds(): string[] {
    return [...this.channels.keys()];
  }

  /** Forget everything. */
  clear(): void {
    this.channels.clear();
  }

  /** Remove the oldest record by rumor order that is not the newest of its (message, author), else the oldest overall. */
  private evict(channelId: string, records: Map<string, SealRecord>): void {
    const newest = new Map<string, SealRecord>();
    for (const record of records.values()) {
      const key = `${record.target}:${record.author}`;
      const best = newest.get(key);
      if (!best || isOlder(best, record)) newest.set(key, record);
    }
    let victim: SealRecord | undefined;
    let victimIsNewest = true;
    for (const record of records.values()) {
      const isNewest = newest.get(`${record.target}:${record.author}`) === record;
      // A superseded record always goes before a newest one; among equals the older one goes first.
      if (!victim || (victimIsNewest && !isNewest) || (victimIsNewest === isNewest && isOlder(record, victim))) {
        victim = record;
        victimIsNewest = isNewest;
      }
    }
    if (victim) this.drop(channelId, victim.id);
  }

  /** Forget one Edit's seal and proof, and the channel once it holds none. */
  private drop(channelId: string, id: string): void {
    const records = this.channels.get(channelId);
    records?.delete(id);
    if (records?.size === 0) this.dropChannel(channelId);
  }
}
