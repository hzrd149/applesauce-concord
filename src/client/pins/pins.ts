// CORD-04 §7 Pins: the community's pin surface. Reads project through the pure projection (display rules live in
// helpers/pin-projection.ts and ./observe.ts); this module only wires state, stores and publication. Internal: it is
// not exported from any barrel.
import { sha256 } from "@noble/hashes/sha2.js";
import { bytesToHex, hexToBytes, utf8ToBytes } from "@noble/hashes/utils.js";
import type { Rumor } from "applesauce-core/helpers/event";
import { distinctUntilChanged, filter, map, of, startWith, Subject, switchMap } from "rxjs";
import type { Observable, Subscription } from "rxjs";

import { isAuthorDeleted } from "../../helpers/author-deletion.ts";
import { channelGroupKey, pinsLocator } from "../../helpers/crypto.ts";
import { channelEpochOf, type ConcordKeys, type PlaneInfo, planeKeyFor } from "../../helpers/keys.ts";
import { projectPins } from "../../helpers/pin-projection.ts";
import {
  createPinProof,
  encodePinList,
  type PinEntry,
  type PinListRead,
  readPinList,
  type VerifiedPin,
  verifyPinEntry,
} from "../../helpers/pins.ts";
import {
  canEditionEverVerify,
  collapsePinEntries,
  isEditionRejectedByStanding,
  type PinUpkeepStage,
  pinWriteReadiness,
  rejectedChainBase,
  withoutEdit,
} from "../../helpers/pin-upkeep.ts";
import { rumorMs } from "../../helpers/stream.ts";
import { observePins, type PinDisplayOptions } from "./observe.ts";
import { type CommunityState, type ConcordSyncPhase, type DecodedEvent, PERM, VSK } from "../../types.ts";
import type { ControlEditionWriter, EditionGuard } from "../administration/edition-writer.ts";
import type { DiagnosticsSink } from "../runtime/diagnostics.ts";
import type { DutyScope } from "../runtime/lifecycle.ts";
import type { ValueStream } from "../runtime/value-stream.ts";
import { sameActionCoordinate } from "../runtime/community-runtime.ts";
import { PinMaintainer } from "./pin-maintainer.ts";
import type { ChannelEffects, ChannelEvidenceQueries } from "../channels/envelope-timeline.ts";
import type { ChannelSourceRetirement } from "../sync/channel-retirement.ts";
import type { Authority, ConcordCommunityView } from "../state/authority.ts";
import { controlRecords } from "../state/authority-evidence.ts";

/**
 * Bounded memo of {@link verifyPinEntry}, keyed by channel and the exact entry bytes (CORD-04 §7 caching). It keeps its
 * own copy of each result and returns a fresh copy on every call, so a caller (or an app reading `pins()` and `pins$`)
 * that mutates a returned pin never changes a later result without re-verification.
 */
export class PinVerificationCache {
  private readonly cache = new Map<string, VerifiedPin | undefined>();

  /**
   * @param max Most entries retained; the oldest is evicted beyond it.
   * @param run The verifier to memoize.
   */
  constructor(
    private readonly max: number = 1_024,
    private readonly run: (entry: PinEntry, channelId: string) => VerifiedPin | undefined = verifyPinEntry,
  ) {}

  /** Verify an entry once per (channel, entry); undefined results are remembered too. Each call returns a fresh copy. */
  verify(entry: PinEntry, channelId: string): VerifiedPin | undefined {
    const key = `${channelId}:${bytesToHex(sha256(utf8ToBytes(JSON.stringify(entry))))}`;
    if (!this.cache.has(key)) {
      const result = this.run(entry, channelId);
      this.cache.set(key, result && structuredClone(result));
      while (this.cache.size > this.max) this.cache.delete(this.cache.keys().next().value as string);
    }
    const cached = this.cache.get(key);
    return cached && structuredClone(cached);
  }

  /** Forget every memoized result. */
  clear(): void {
    this.cache.clear();
  }
}

/** The epoch and conversation key a private channel's Pin List is sealed with, from one keys snapshot. */
export function privateChannelKeyOf(keys: ConcordKeys, channelId: string): { epoch: number; convKey: Uint8Array } {
  return {
    epoch: channelEpochOf(keys, channelId),
    convKey: planeKeyFor(keys, { plane: "channel", channelId }).convKey,
  };
}

/**
 * Why {@link ConcordCommunity.setPins} could not plan a Pin List write: `"not-synced"` (the community is not live yet),
 * `"suspended"` (the list's chain is unresolved), `"unreadable"` (a list exists but its sealed epoch key is not held,
 * or the channel is private and its current key, which a new list is sealed under, is not held),
 * `"changed"` (the list moved while the call was signing) or `"unverified-edition"` (the community is live, but a
 * known Pin List edition for the channel is not verified yet and could still verify once the Grant it cites syncs, so a
 * first list is not written over it; retrying while nothing changes will not help). An edition whose author was banned
 * or demoted after their cited Grant synced does not block: the new list is written over it.
 */
export type PinListNotReadyReason = "not-synced" | "suspended" | "unreadable" | "changed" | "unverified-edition";

/**
 * Thrown by `setPins` instead of writing when a Pin List write would be built from state it cannot trust (CORD-04 §7:
 * never rebuild a list from one that could not be read). Retry after the community sync is live, or re-read the pins with
 * `pins(channelId, { showBanned: true })`.
 */
export class PinListNotReadyError extends Error {
  /** The channel whose Pin List was not writable. */
  readonly channelId: string;
  /** Why the write was refused. */
  readonly reason: PinListNotReadyReason;

  /**
   * @param channelId The channel whose Pin List was not writable.
   * @param reason Why the write was refused.
   */
  constructor(channelId: string, reason: PinListNotReadyReason) {
    super(
      reason === "not-synced"
        ? `Pin List for channel ${channelId} is not ready: the community sync is not live or the list is not proven absent; retry after the community is live`
        : reason === "suspended"
        ? `Pin List for channel ${channelId} is suspended: its edition chain is unresolved`
        : reason === "unreadable"
        ? `Pin List for channel ${channelId} cannot be read or sealed with the keys held; refusing to write it`
        : reason === "unverified-edition"
        ? `Pin List for channel ${channelId} has an unverified edition whose cited Grant has not synced; refusing to write a first list over it`
        : `Pin List for channel ${channelId} changed while the write was being signed; re-read the pins with showBanned: true and retry`,
    );
    this.name = "PinListNotReadyError";
    this.channelId = channelId;
    this.reason = reason;
  }
}

/**
 * Whether a retained kind-3308 rumor names the entity coordinate `eid`, verified or not, leaving out editions that can
 * never verify ({@link canEditionEverVerify}, D-33) so an unauthorized injection cannot block a first Pin List, and
 * editions whose author current standing rejects ({@link isEditionRejectedByStanding}, D-34) so banning or demoting a
 * curator cannot freeze a channel's pins.
 */
export function hasRetainedEdition(history: Iterable<DecodedEvent>, eid: string, state: CommunityState): boolean {
  for (const decoded of history) {
    const { rumor } = decoded;
    if (
      rumor.kind === 3308 && rumor.tags.some((tag) => tag[0] === "eid" && tag[1]?.toLowerCase() === eid) &&
      canEditionEverVerify(decoded, state.material.owner, state.material.community_id) &&
      !isEditionRejectedByStanding(decoded, state)
    ) return true;
  }
  return false;
}

/** Pins owns its projections and publication; these are the lower-layer dependencies. */
interface CommunityPinsOptions {
  readonly authority: Pick<Authority, "current" | "view$" | "controlRows" | "controlEvidenceReady">;
  readonly channels: ChannelEvidenceQueries;
  readonly editions: Pick<ControlEditionWriter, "publishEdition" | "canDo" | "pubkey">;
  /** The community's authority-gated sync phase. */
  readonly phase: ValueStream<ConcordSyncPhase>;
  readonly privateWrites: { assertPrivateWrite(channelId: string): void };
  /** Accepted source cutoffs, emitted before the cutoff-filtered channel inputs are re-read. */
  readonly sourceRetirements$: Observable<ChannelSourceRetirement>;
  readonly duties: DutyScope;
  readonly diagnostics: DiagnosticsSink;
  readonly upkeep: boolean;
}

/** Pin reads and the explicit replacement write for one community. */
export class CommunityPins {
  private readonly cache = new PinVerificationCache();
  private readonly locators = new Map<string, string>();
  private readonly maintainer?: PinMaintainer;
  private readonly retirements?: Subscription;
  /** Channels whose source retirement the maintainer was just told about, so their inputs are re-read after it. */
  private readonly retired$ = new Subject<string>();

  constructor(private readonly host: CommunityPinsOptions) {
    if (!host.upkeep) return;
    const maintainer = this.maintainer = new PinMaintainer({
      duties: () => host.duties,
      diagnostics: host.diagnostics,
      self: host.editions.pubkey,
      view: host.authority.view$,
      phase: host.phase,
      canWrite: () =>
        host.authority.controlEvidenceReady && !!host.authority.current.baseKeys.control.signing && this.canPin(),
      pinList: (id) => this.pinList(id),
      headHash: (id) => this.headHash(id),
      headContent: (id) => this.headContent(id),
      channelInputs: (id) => this.pinEffects$(id, this.pinList(id)),
      verify: (entry, id) => this.verify(entry, id),
      privateChannelKey: (id) => {
        try {
          return this.privateKey(id);
        } catch {
          // No held key for this channel: the planner then refuses a sealed rewrite instead of guessing an epoch.
          return undefined;
        }
      },
      channelKeyEpochs: (id) => this.keyEpochs(id),
      publishPinList: (id, content, expectedHead, stage: PinUpkeepStage, check) =>
        this.publish(id, content, stage, { expectedHead, check }),
    });
    // Chat-derived evidence past a retired source's cutoff stops counting at once; Control Pin List proofs remain
    // independent (CORD-04 §7, CORD-06 §3).
    this.retirements = host.sourceRetirements$.subscribe(({ channelId, source, cutoff }) => {
      maintainer.invalidateChannelInputSource(channelId, source, cutoff);
      this.retired$.next(channelId);
    });
  }

  private locator(channelId: string): string {
    let eid = this.locators.get(channelId);
    if (eid === undefined) {
      this.locators.set(
        channelId,
        eid = pinsLocator(hexToBytes(this.host.authority.current.material.community_id), channelId),
      );
    }
    return eid;
  }

  /** The epochs of every key held for a channel, current first, as a fingerprint of which sealed lists can open. */
  private keyEpochs(channelId: string, view = this.host.authority.current): string {
    const channel = view.material.channels.find((key) => key.id === channelId);
    return channel
      ? [channel, ...(channel.held ?? [])].map(({ epoch, key }) =>
        `${epoch}:${channelGroupKey(hexToBytes(key), hexToBytes(channelId), epoch).pk}`
      ).join(",")
      : "";
  }

  /** The selected verified, unsuspended Pin List head of a channel, when there is one. */
  private head(channelId: string) {
    const eid = this.locator(channelId);
    const verified = this.host.authority.current.state.controlVerification;
    const head = verified?.heads.get(eid);
    return !head || verified?.suspended.has(eid) || head.vsk !== VSK.PINS ? undefined : head;
  }

  /** The hash of the selected verified Pin List head of a channel. */
  headHash(channelId: string): string | undefined {
    return this.head(channelId)?.hash;
  }

  /** The exact content of the selected verified Pin List head of a channel. */
  headContent(channelId: string): string | undefined {
    return this.head(channelId)?.edition.rumor.content;
  }

  /** Verify a Pin List entry for a channel through the bounded memo. */
  verify(entry: PinEntry, channelId: string): VerifiedPin | undefined {
    return this.cache.verify(entry, channelId);
  }

  /** Open a verified Pin List; an absent head or unavailable private epoch is not an empty list. */
  pinList(channelId: string): PinListRead {
    return this.readList(channelId, this.host.authority.current);
  }

  private readList(channelId: string, view: ConcordCommunityView): PinListRead {
    const eid = this.locator(channelId);
    const verified = view.state.controlVerification;
    const head = verified?.heads.get(eid);
    if (!head || verified?.suspended.has(eid) || head.vsk !== VSK.PINS) return { available: false };
    return readPinList(head.edition.rumor.content, (epoch) => {
      const channel = view.material.channels.find((key) => key.id === channelId);
      const held = channel && [channel, ...(channel.held ?? [])].find((key) => String(key.epoch) === epoch);
      return held && channelGroupKey(hexToBytes(held.key), hexToBytes(channelId), held.epoch).convKey;
    });
  }

  /** The pins a reader should see now: edited text, self-deleted, banned-author and expired pins hidden by default. */
  async pins(channelId: string, options: PinDisplayOptions = {}): Promise<VerifiedPin[]> {
    for (let attempt = 0; attempt < 3; attempt++) {
      const view = this.host.authority.current;
      const list = this.readList(channelId, view);
      const targets = this.pinTargets(channelId, list);
      const evidence = !targets.ids.length
        ? { rumors: [], complete: true }
        : await this.host.channels.forChannel(channelId).effects(targets.ids, targets.edits);
      if (view !== this.host.authority.current) continue;
      if (!evidence.complete) throw new Error("Pin evidence lookup is incomplete");
      return projectPins(list, channelId, {
        rumors: evidence.rumors,
        now: Date.now() / 1000,
        showExpired: options.showExpired,
        showBanned: options.showBanned,
        isBanned: (pubkey) => view.state.banlist.has(pubkey),
        verify: (entry, id) => this.cache.verify(entry, id),
      });
    }
    throw new PinListNotReadyError(channelId, "changed");
  }

  /** Reactive {@link pins}: re-emits on a new Edit, self-deletion, Pin List head or key change, and at expiry. */
  pins$(channelId: string, options: PinDisplayOptions = {}): Observable<VerifiedPin[]> {
    const eid = this.locator(channelId);
    const view$ = this.host.authority.view$;
    const list$ = view$.pipe(
      map((view) => {
        const { state } = view;
        const epochs = this.keyEpochs(channelId, view);
        const head = state.controlVerification?.heads.get(eid);
        const status = state.controlVerification?.suspended.has(eid) ? "suspended" : (head?.hash ?? "none");
        return { key: `${status}|${epochs}`, view };
      }),
      distinctUntilChanged((a, b) => a.key === b.key),
      map(({ view }) => this.readList(channelId, view)),
    );
    return list$.pipe(switchMap((list) =>
      this.pinEffects$(channelId, list).pipe(
        // An incomplete effect read cannot prove that a pin remains undeleted.
        switchMap((effects) =>
          effects.complete
            ? observePins(channelId, of(effects.rumors), of(list), {
              bans: view$.pipe(map(({ state }) => state.banlist), distinctUntilChanged()),
              showExpired: options.showExpired,
              showBanned: options.showBanned,
              verify: (entry, id) => this.cache.verify(entry, id),
            })
            : of<VerifiedPin[]>([])
        ),
      )
    ));
  }

  private pinTargets(channelId: string, list: PinListRead): { ids: string[]; edits: string[] } {
    const ids = new Set<string>(), edits = new Set<string>();
    if (list.available) {
      for (const entry of list.entries) {
        const pin = this.verify(entry, channelId);
        if (!pin) continue;
        ids.add(pin.rumor.id);
        if (pin.edit) edits.add(pin.edit.id);
      }
    }
    return { ids: [...ids], edits: [...edits] };
  }

  private pinEffects$(channelId: string, list: PinListRead): Observable<ChannelEffects> {
    const { ids, edits } = this.pinTargets(channelId, list);
    if (ids.length) return this.host.channels.forChannel(channelId).effects$(ids, edits);
    // Nothing to read, but a retirement still waits for fresh inputs: answer each one after the invalidation.
    return this.retired$.pipe(
      filter((id) => id === channelId),
      startWith(channelId),
      map((): ChannelEffects => ({ rumors: [], complete: true })),
    );
  }

  private canPin(): boolean {
    return this.host.editions.canDo(PERM.PIN_MESSAGES);
  }

  private privateKey(channelId: string): { epoch: number; convKey: Uint8Array } {
    const key = this.host.authority.current.material.channels.find(({ id }) => id === channelId);
    if (!key) throw new Error("missing private Channel key");
    return {
      epoch: key.epoch,
      convKey: channelGroupKey(hexToBytes(key.key), hexToBytes(channelId), key.epoch).convKey,
    };
  }

  private publish(
    channelId: string,
    content: string,
    required?: boolean | string,
    guard?: EditionGuard,
  ): Promise<void> {
    const initial = this.host.authority.current;
    const privateChannel = (view: ConcordCommunityView) =>
      view.state.channels.find(({ channel_id }) => channel_id === channelId)?.private === true;
    const writeKey = (view: ConcordCommunityView) =>
      privateChannel(view) ? view.material.channels.find(({ id }) => id === channelId) : undefined;
    const key = writeKey(initial);
    return this.host.editions.publishEdition(VSK.PINS, this.locator(channelId), content, required, {
      ...guard,
      check: () => {
        const current = this.host.authority.current;
        const currentKey = writeKey(current);
        if (
          !sameActionCoordinate(initial.material, current.material) ||
          privateChannel(initial) !== privateChannel(current) ||
          key?.epoch !== currentKey?.epoch || key?.key !== currentKey?.key
        ) throw new PinListNotReadyError(channelId, "changed");
        if (privateChannel(current)) this.host.privateWrites.assertPrivateWrite(channelId);
        guard?.check?.();
      },
    });
  }

  /**
   * Publish a deliberate whole-list replacement. A channel with no Pin List head gets version 1, but only once the
   * community is live and the list is proven absent; otherwise this throws {@link PinListNotReadyError}. A head that
   * moves while the call is signing is never overwritten. A message listed more than once is published once, at its
   * first position, from the copy whose bundled Edit is newest; an Edit its author deleted never counts as newest
   * (D-32), and a kept copy bundling one is published without its `edit` bundle (D-31). Build `entries` from
   * `pins(channelId, { showBanned: true })`: a default read omits banned authors' pins, and this call would drop them.
   */
  async setPins(channelId: string, entries: PinEntry[]): Promise<void> {
    if (this.host.phase.value !== "live") throw new PinListNotReadyError(channelId, "not-synced");
    if (!this.canPin()) throw new Error("PIN_MESSAGES required");
    const initial = this.host.authority.current;
    const channel = initial.state.channels.find((value) => value.channel_id === channelId);
    if (!channel) throw new Error("Unknown channel");
    if (entries.some((entry) => !verifyPinEntry(entry, channelId))) throw new Error("Invalid pin proof");
    const { ids, edits } = this.pinTargets(channelId, { available: true, entries });
    const evidence = ids.length
      ? await this.host.channels.forChannel(channelId).effects(ids, edits)
      : { rumors: [], complete: true };
    if (!evidence.complete) throw new Error("Pin evidence lookup is incomplete");
    const view = this.host.authority.current;
    const latestChannel = view.state.channels.find((value) => value.channel_id === channelId);
    if (
      !sameActionCoordinate(initial.material, view.material) ||
      !latestChannel || latestChannel.private !== channel.private || !this.canPin()
    ) {
      throw new PinListNotReadyError(channelId, "changed");
    }
    const { rumors } = evidence;
    // D-31: a kept copy whose bundled Edit its author deleted is published without that bundle, never republished.
    const collapsed = collapsePinEntries(entries, channelId, {
      rumors,
      verify: (entry, id) => this.cache.verify(entry, id),
    })
      .map(({ entry, pin }) =>
        pin.edit !== undefined && isAuthorDeleted(pin.edit, rumors) ? withoutEdit(entry) : entry
      );
    const eid = this.locator(channelId);
    const { state, material } = view;
    const history = () => controlRecords(this.host.authority.controlRows, material);
    const readiness = pinWriteReadiness({
      phase: this.host.phase.value,
      eid,
      verification: state.controlVerification,
      displayHeads: state.heads,
      retained: (id) => !this.host.authority.controlEvidenceReady || hasRetainedEdition(history(), id, state),
      listAvailable: this.pinList(channelId).available,
    });
    if (!readiness.ready) throw new PinListNotReadyError(channelId, readiness.reason);
    let privateKey: { epoch: number; convKey: Uint8Array } | undefined;
    if (channel.private) {
      try {
        privateKey = this.privateKey(channelId);
      } catch {
        // CORD-04 §7: a private list is sealed under the channel's current key; without it nothing can be written.
        throw new PinListNotReadyError(channelId, "unreadable");
      }
    }
    const before = this.pinnedIds(channelId);
    await this.publish(channelId, encodePinList(collapsed, privateKey), false, {
      expectedHead: readiness.head?.hash ?? null,
      headChanged: () => new PinListNotReadyError(channelId, "changed"),
      // CORD-04 §1: a first head over an edition current standing rejects climbs past it rather than tying at version 1.
      chainOver: readiness.head ? undefined : rejectedChainBase(history(), eid, state),
    });
    // The messages this call newly pinned are this client's own pins: their deletion is upkept at once (D-08). Earlier
    // own pins stay on record while the published list still carries them.
    const published = collapsed.flatMap((entry) => this.cache.verify(entry, channelId)?.rumor.id ?? []);
    this.maintainer?.notePinned(channelId, published.filter((id) => !before.has(id)), new Set(published));
  }

  /** The recomputed ids of every verified entry of a channel's current Pin List. */
  private pinnedIds(channelId: string): Set<string> {
    const list = this.pinList(channelId);
    const ids = new Set<string>();
    if (list.available) {
      for (const entry of list.entries) ids.add(this.cache.verify(entry, channelId)?.rumor.id ?? "");
    }
    ids.delete("");
    return ids;
  }

  /**
   * Publish the empty Pin List a new channel starts with, when the local user may pin. Channel creation publishes
   * nothing beyond this seed (D-05).
   */
  async seedChannel(channelId: string, isPrivate: boolean): Promise<void> {
    if (!this.canPin()) return;
    const privateKey = isPrivate ? this.privateKey(channelId) : undefined;
    await this.publish(channelId, encodePinList([], privateKey));
  }

  /**
   * Whether a channel kind-5 is a historical self-scrub that stays admissible after dissolution (CORD-02 §9: nothing
   * new is published or retained except a proven self-delete; CORD-04 §7: a pinned message's author may delete it).
   * Every target must be authored by the deleter and bound to the channel: either a retained message, or a message
   * missing from the local store that is a currently verified pinned entry whose proven author is the deleter, since
   * the proof demonstrates both existence and authorship. Only local retention changes; this never publishes a Pin List.
   */
  async isHistoricalSelfDelete(info: PlaneInfo, rumor: Pick<Rumor, "kind" | "tags" | "pubkey">): Promise<boolean> {
    if (info.type !== "channel" || !info.channelId || rumor.kind !== 5) return false;
    const targets = rumor.tags.filter((tag) => tag[0] === "e");
    if (!targets.length || rumor.tags.some((tag) => tag[0] === "a")) return false;
    // A deletion can target many messages; index this snapshot once for the whole request.
    const ids = [...new Set(targets.map(([, id]) => id))];
    if (ids.length > 64 || ids.some((id) => !/^[a-f0-9]{64}$/.test(id))) return false;
    const retained = new Map(
      (await this.host.channels.forChannel(info.channelId).retainedTargets(ids, info)).map((
        event,
      ) => [event.id, event]),
    );
    let pinned: Set<string> | undefined;
    for (const tag of targets) {
      const target = retained.get(tag[1]);
      if (target) {
        if (
          target.pubkey !== rumor.pubkey || target.kind === 5 ||
          !target.tags.some((t) => t[0] === "channel" && t[1] === info.channelId) ||
          !target.tags.some((t) => t[0] === "epoch" && t[1] === String(info.epoch))
        ) return false;
        continue;
      }
      pinned ??= this.pinnedBy(info, rumor.pubkey);
      if (!pinned.has(tag[1])) return false;
    }
    return true;
  }

  /** The recomputed ids of the verified pinned entries of a channel whose proven author is `author`. */
  private pinnedBy(info: PlaneInfo, author: string): Set<string> {
    const channelId = info.channelId!;
    const list = this.pinList(channelId);
    const ids = new Set<string>();
    if (!list.available) return ids;
    for (const entry of list.entries) {
      const verified = this.cache.verify(entry, channelId);
      for (const [target, proof] of [[verified?.rumor, entry], [verified?.edit, entry.edit]] as const) {
        if (
          !target || !proof || target.pubkey !== author ||
          !target.tags.some((t) => t[0] === "epoch" && t[1] === String(info.epoch)) ||
          rumorMs(target) >= (info.beforeMs ?? Infinity)
        ) continue;
        try {
          if (createPinProof(proof.seal, info.convKey).keys === proof.keys) ids.add(target.id);
        } catch {
          // The disclosure may prove authorship, but not on this exact origin.
        }
      }
    }
    return ids;
  }

  /**
   * Record a binding-checked channel-plane input before it is stored, so a later pin edit refresh can prove an Edit
   * from its seal (CORD-04 §7). A no-op when upkeep is off.
   */
  noteChannelInput(info: PlaneInfo, decoded: DecodedEvent, source?: string): void {
    this.maintainer?.noteChannelInput(info, decoded, source);
  }

  /** Forget the Edit seals whose signed expiry passed by `now`, in Unix seconds (CORD-08 §3). A no-op when upkeep is off. */
  forgetExpiredInputs(now: number): void {
    this.maintainer?.forgetExpiredInputs(now);
  }

  /**
   * Record that this client just rekeyed a private channel, so its Pin List reseal runs as a rotation duty (CORD-04
   * §7). A no-op when upkeep is off.
   */
  noteRotation(channelId: string): void {
    this.maintainer?.noteRotation(channelId);
  }

  /** Stop upkeep and release the verification cache. */
  dispose(): void {
    this.retirements?.unsubscribe();
    this.retired$.complete();
    this.maintainer?.dispose();
    this.cache.clear();
  }

  /** Calls {@link dispose} so `using` declarations release this at scope exit. */
  [Symbol.dispose](): void {
    this.dispose();
  }
}
