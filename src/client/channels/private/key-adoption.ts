import { hexToBytes } from "@noble/hashes/utils.js";
import type { NostrEvent } from "applesauce-core/helpers/event";
import type { ISigner } from "applesauce-signers";
import { GIFT_WRAP_KIND } from "../../../helpers/gift-wrap.ts";
import {
  type ChannelRekeyOutcome,
  deriveChannelKeys,
  type PlaneInfo,
  readChannelRekey,
} from "../../../helpers/keys.ts";
import { checkContinuity, parseRekeyResult } from "../../../helpers/rekey.ts";
import type { ChannelKey, DecodedEvent, JoinMaterial } from "../../../types.ts";
import type { ValueStream } from "../../runtime/value-stream.ts";
import { valueBytes } from "../../storage/envelopes/query.ts";
import { controlPairScope } from "../../sync/historical.ts";
import type { StreamBatch, StreamSyncContext } from "../../sync/sync-stream.ts";
import type {
  ConcordPrivateChannelOptions,
  PrivateChannelAuthority,
  PrivateChannelKeyCommit,
} from "../private-channel.ts";
import { sameRekeySources } from "./planes.ts";
import { PRIVATE_REKEY_BYTES, PRIVATE_REKEY_LIMIT, type PrivateRekeyLedger } from "./rekey-ledger.ts";
import type { PrivateChannelKeyCell, PrivateChannelState } from "./state.ts";

/** What the engine does around a key or removal commit; adoption owns the decision, the engine its projections. */
export interface PrivateKeyAdoptionEffects {
  /**
   * The key moved inside the owner's commit; runs synchronously after the state and Rekey ledger moved.
   *
   * @param prior The key before installation.
   * @param next The installed key.
   * @param announce False for a recovered retirement cutoff, which keeps the epoch.
   */
  installed(prior: ChannelKey, next: ChannelKey, announce: boolean): void;
  /** A removal is being committed (`true`) or settled without installing (`false`). */
  removing(pending: boolean): void;
  /** The owner installed the verified removal. */
  removed(): void;
  /** A fatal failure ends the engine's lifecycle. */
  fatal(cause: unknown): void;
  /** Fence every read, write and action immediately. */
  fence(): void;
  /** Retry the rotation decision. */
  notify(): void;
}

/** Bounded historical Rekey reads for recovering a retirement cutoff. */
export interface PrivateRekeyHistory {
  /**
   * Read the forward Rekey address of `key` at history priority.
   *
   * @param key The held key whose successor's Rekey is read.
   * @param material The authority material the read is scoped to.
   * @param route Builds the arrival route for the scheduled job, given the job's own cancellation.
   * @param signal Cancels the read.
   */
  read(
    key: ChannelKey,
    material: JoinMaterial,
    route: (jobSignal: AbortSignal) => StreamSyncContext["route"],
    signal: AbortSignal,
  ): Promise<StreamBatch>;
  /** Persist one Rekey wrap as durable generation evidence; false skips it. */
  persist(info: PlaneInfo, decoded: DecodedEvent, wrap: NostrEvent): Promise<unknown>;
}

/** What a {@link PrivateKeyAdoption} reads, commits through and reports to. */
export interface PrivateKeyAdoptionOptions {
  readonly channelId: string;
  /** The exact durable generation a removal names. */
  readonly generation: string;
  /** The community authority; `.value` is read at every decision. */
  readonly authority: ValueStream<PrivateChannelAuthority>;
  /** The identity removal and retirement recovery are judged against. */
  readonly identity: { readonly pubkey: string; readonly signer: ISigner };
  /** `"off"` skips retirement recovery. */
  readonly historySync?: "background" | "off";
  /** The engine's read-only lifecycle view. */
  readonly state: Pick<
    PrivateChannelState,
    "disposed" | "historical" | "removalPending" | "leaseOpen" | "authorityRevision" | "channelKey" | "activeChannelKey"
  >;
  /** The accepted key and removal fence; adoption is the only part holding it writable. */
  readonly key: PrivateChannelKeyCell;
  /** Retained Rekey evidence and the revision decisions are rechecked against. */
  readonly ledger: Pick<
    PrivateRekeyLedger,
    "revision" | "fenced" | "material" | "coordinate" | "sources" | "relevant" | "winningProof" | "rebase"
  >;
  /** The owner's durable commit ports. */
  readonly commit: Pick<ConcordPrivateChannelOptions, "commitKeyChange" | "onKeyChange" | "commitRemoval">;
  /** Folds retained evidence into the current rotation decision. */
  readonly readRotation: () => Promise<ChannelRekeyOutcome>;
  readonly history: PrivateRekeyHistory;
  readonly effects: PrivateKeyAdoptionEffects;
}

/**
 * Turns verified rotation decisions into owner commits for one private channel: adoption of a rolled-forward key,
 * verified removal, and recovery of a missing retirement cutoff. Every change goes through the single
 * `commitKeyChange`/`commitRemoval` port and installs only after the decision is rechecked inside it.
 */
export class PrivateKeyAdoption {
  private readonly commitKeyChange: (channelKey: ChannelKey, guards: PrivateChannelKeyCommit) => Promise<boolean>;
  /** The deprecated `onKeyChange` shim commits here; its recovered cutoffs re-run rotation like the legacy path did. */
  private readonly legacyKeyCommit: boolean;

  /** @param options What adoption reads, commits through and reports to. */
  constructor(private readonly options: PrivateKeyAdoptionOptions) {
    this.commitKeyChange = options.commit.commitKeyChange ?? persistThenCommit(options.commit.onKeyChange);
    this.legacyKeyCommit = !options.commit.commitKeyChange;
  }

  /** Re-derive the accepted key's planes from the current community material (the root may have moved). */
  rederive(): void {
    const key = this.options.state.channelKey;
    this.options.key.activeKeys = deriveChannelKeys(this.options.authority.value.material, key);
  }

  /** Forward authority ended (conversion to history): drop the posting key; only archived reads remain. */
  retire(): void {
    this.options.key.activeChannelKey = undefined;
    this.options.key.activeKeys = undefined;
  }

  /** Adopts a rolled-forward key, persisting before anything public moves: a key that
   *  reached `epoch$` but not storage would be lost on reload, leaving unreadable history. */
  async adopt(next: ChannelKey): Promise<boolean> {
    const { state, ledger } = this.options;
    let validatedRevision = -1;
    let validatedRekeyRevision = -1;
    let validatedSources: ReadonlySet<string> = new Set();
    let validatedAuthority = "";
    let validatedKey: ChannelKey | undefined;
    let validatedNext: ChannelKey | undefined;
    let validatedProof: { rekeyAuthor: string; chunks: string } | undefined;
    const valid = async () => {
      if (state.disposed || state.historical || state.removalPending) return false;
      const revision = state.authorityRevision;
      const rekeyRevision = ledger.revision;
      const key = state.channelKey;
      const material = ledger.material();
      const authority = ledger.coordinate(material);
      const sources = ledger.sources(key, material);
      const decision = await this.options.readRotation();
      validatedRevision = revision;
      validatedRekeyRevision = rekeyRevision;
      validatedSources = sources;
      validatedAuthority = authority;
      validatedKey = key;
      validatedNext = decision.kind === "adopt" ? decision.next : undefined;
      validatedProof = decision.kind === "adopt" ? ledger.winningProof(key, decision) : undefined;
      return !state.disposed && decision.kind === "adopt" &&
        decision.next.epoch === next.epoch && decision.next.key === next.key;
    };
    const stillCurrent = () =>
      !state.disposed && !state.historical && !state.removalPending &&
      state.leaseOpen && !ledger.fenced() &&
      validatedRevision === state.authorityRevision && validatedRekeyRevision === ledger.revision &&
      validatedKey === state.channelKey && validatedAuthority === ledger.coordinate() &&
      sameRekeySources(validatedSources, ledger.sources(state.channelKey));
    if (!await valid() || !stillCurrent()) return false;
    const preparedNext = validatedNext!;
    const preparedProof = validatedProof;
    return await this.commitKeyChange(preparedNext, {
      proof: preparedProof && { rekeyAuthor: preparedProof.rekeyAuthor },
      validate: stillCurrent,
      install: () => this.install(preparedNext),
    });
  }

  /** Commit a verified removal of this account through the owner, fencing access while it is pending. */
  async remove(): Promise<void> {
    const { state, ledger, effects } = this.options;
    if (state.disposed || state.historical || state.removalPending) return;
    const revision = state.authorityRevision;
    const rekeyRevision = ledger.revision;
    const key = state.channelKey;
    const material = ledger.material();
    const scope = controlPairScope(material);
    const authority = ledger.coordinate(material);
    const sources = ledger.sources(key, material);
    const validate = () =>
      !state.disposed && !state.historical && revision === state.authorityRevision &&
      state.leaseOpen && !ledger.fenced() &&
      rekeyRevision === ledger.revision && key === state.channelKey &&
      authority === ledger.coordinate() && sameRekeySources(sources, ledger.sources(key));
    const decision = await this.options.readRotation();
    if (decision.kind !== "removed" || !validate()) return;
    this.options.key.removalPending = true;
    effects.removing(true);
    try {
      const committed = await this.options.commit.commitRemoval({
        channelId: this.options.channelId,
        generation: this.options.generation,
        evidence: {
          authority: scope,
          epoch: decision.epoch,
          wrapIds: ledger.relevant(key, material)
            .map(({ wrapId }) => wrapId).sort(),
        },
        validate,
        install: () => effects.removed(),
      });
      if (committed && !state.disposed) {
        throw new Error("Private removal committed without installing its local fence");
      }
    } catch (error) {
      // A failed coordinator call can leave an unknown durable outcome. Never expose the old generation behind it.
      effects.fatal(error);
      effects.fence();
      throw error;
    } finally {
      this.options.key.removalPending = false;
      if (!state.disposed) effects.removing(false);
    }
  }

  /** Recover only an unambiguous signed cutoff for a held edge with an already accepted adjacent successor. */
  async hydrateRetirement(key: ChannelKey, signal: AbortSignal): Promise<void> {
    const { state, ledger, history } = this.options;
    if (signal.aborted || this.options.historySync === "off") return;
    const snapshot = state.channelKey;
    const records = snapshot.held?.filter((held) => held.epoch === key.epoch && held.key === key.key);
    if (!records?.length || records.some((held) => held.retired_at !== undefined)) return;
    const successors = [snapshot, ...snapshot.held ?? []].filter((held) => held.epoch === key.epoch + 1);
    if (new Set(successors.map((held) => held.key)).size !== 1) return;
    const successor = successors[0];
    const generations = new Map<string, DecodedEvent[]>();
    let bytes = 0;
    const epoch = BigInt(key.epoch);
    const heldKey = hexToBytes(key.key);
    const seen = new Set<string>();
    const material = ledger.material();
    const scope = ledger.sources(key, material);
    const coverage = await history.read(key, material, (jobSignal) => async (info, decoded, _report, wire) => {
      if (jobSignal.aborted || !decoded.wrapAuthor || !scope.has(decoded.wrapAuthor)) return;
      const parsed = parseRekeyResult(decoded);
      if (
        parsed.kind !== "parsed" || parsed.value.scopeIdHex !== key.id.toLowerCase() ||
        parsed.value.newEpoch !== epoch + 1n || !checkContinuity(parsed.value, epoch, heldKey).ok ||
        seen.has(decoded.rumor.id)
      ) return;
      // Rekey resumption can restamp chunks. Never merge signed generations to infer a historical time.
      const coordinate = `${decoded.author}:${decoded.ms}`;
      const generation = generations.get(coordinate) ?? [];
      bytes += valueBytes(decoded);
      if (seen.size >= PRIVATE_REKEY_LIMIT || bytes > PRIVATE_REKEY_BYTES) {
        throw new Error("Private retirement evidence limit reached");
      }
      if (wire?.kind !== GIFT_WRAP_KIND || !await history.persist(info, decoded, wire)) return;
      if (jobSignal.aborted || snapshot !== state.activeChannelKey) return;
      seen.add(decoded.rumor.id);
      generation.push(decoded);
      generations.set(coordinate, generation);
    }, signal);
    if (coverage.cancelled || !coverage.complete || signal.aborted || snapshot !== state.channelKey) return;

    const revision = state.authorityRevision;
    const current = () =>
      !state.disposed && !signal.aborted && snapshot === state.channelKey &&
      revision === state.authorityRevision &&
      sameRekeySources(scope, ledger.sources(key));
    const { isAuthorized, verifyVac } = this.options.authority.value;
    const { pubkey, signer } = this.options.identity;
    let cutoff: number | undefined;
    for (const generation of generations.values()) {
      const outcome = await readChannelRekey(key, generation, isAuthorized, pubkey, signer, undefined, verifyVac);
      if (!current() || outcome.diagnostics?.some((item) => item.status === "parked")) return;
      if (outcome.kind !== "adopt" || outcome.next.epoch !== successor.epoch || outcome.next.key !== successor.key) {
        continue;
      }
      const time = outcome.next.held?.[0]?.retired_at;
      if (time === undefined || (cutoff !== undefined && cutoff !== time)) return;
      cutoff = time;
    }
    if (cutoff === undefined || !current()) return;
    const enriched = {
      ...snapshot,
      held: snapshot.held!.map((entry) =>
        entry.epoch === key.epoch && entry.key === key.key ? { ...entry, retired_at: cutoff } : entry
      ),
    };
    if (!current()) return;
    const installed = await this.commitKeyChange(enriched, {
      validate: current,
      install: () => this.install(enriched, false),
    });
    // Without an owner commit nothing else re-reads rotation after a recovered cutoff, so retry retained rekeys here.
    if (installed && this.legacyKeyCommit && !state.disposed) this.options.effects.notify();
  }

  private install(next: ChannelKey, announce = true): void {
    const { state, ledger, effects } = this.options;
    const prior = state.channelKey;
    const keys = deriveChannelKeys(this.options.authority.value.material, next);
    this.options.key.activeChannelKey = next;
    this.options.key.activeKeys = keys;
    if (announce) void ledger.rebase(next).catch((error) => effects.fatal(error));
    effects.installed(prior, next, announce);
  }
}

/** Adapt the deprecated persist-only `onKeyChange` to the guarded commit, serialized so a slow write never races a
 *  newer one. */
function persistThenCommit(
  persist?: (channelKey: ChannelKey) => void | Promise<void>,
): (channelKey: ChannelKey, guards: PrivateChannelKeyCommit) => Promise<boolean> {
  let queue: Promise<unknown> = Promise.resolve();
  return (channelKey, guards) => {
    const job = queue.then(async () => {
      if (!guards.validate()) return false;
      await persist?.(channelKey);
      if (!guards.validate()) return false;
      guards.install();
      return true;
    });
    queue = job.catch(() => {});
    return job;
  };
}
