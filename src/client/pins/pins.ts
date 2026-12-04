// CORD-04 §7 Pins: the community's pin surface. Reads project through the pure projection (display rules live in
// helpers/pin-projection.ts and ./observe.ts); this module only wires state, stores and publication. Internal: it is
// not exported from any barrel.
import type { Rumor } from "applesauce-core/helpers/event";
import { WriteOperation } from "../runtime/write-operation.ts";
import { distinctUntilChanged, filter, map, of, startWith, Subject, switchMap } from "rxjs";
import type { Observable, Subscription } from "rxjs";

import { isAuthorDeleted } from "../../helpers/author-deletion.ts";
import { channelEpochOf, type ConcordKeys, type PlaneInfo, planeKeyFor } from "../../helpers/keys.ts";
import { projectPins } from "../../helpers/pin-projection.ts";
import {
  createPinProof,
  encodePinList,
  type PinEntry,
  type PinListRead,
  type VerifiedPin,
  verifyPinEntry,
} from "../../helpers/pins.ts";
import {
  canEditionEverVerify,
  collapsePinEntries,
  isEditionRejectedByStanding,
  pinWriteReadiness,
  rejectedChainBase,
  withoutEdit,
} from "../../helpers/pin-upkeep.ts";
import { rumorMs } from "../../helpers/stream.ts";
import { observePins, type PinDisplayOptions } from "./observe.ts";
import { type CommunityState, type ConcordSyncPhase, type DecodedEvent, PERM } from "../../types.ts";
import type { ControlEditionWriter } from "../administration/edition-writer.ts";
import type { DutyScope } from "../runtime/lifecycle.ts";
import { type ValueStream, valueStream } from "../runtime/value-stream.ts";
import { sameActionCoordinate } from "../runtime/community-runtime.ts";
import { type ConcordPinUpkeepStatus, PinMaintainer } from "./pin-maintainer.ts";
import { PinListNotReadyError, PinListPublisher, PinListReader } from "./pin-list.ts";
import type { ChannelEffects, ChannelEvidenceQueries } from "../channels/envelope-timeline.ts";
import type { ChannelSourceRetirement } from "../sync/channel-retirement.ts";
import type { Authority } from "../state/authority.ts";
import { controlRecords } from "../state/authority-evidence.ts";

export { PinListNotReadyError, type PinListNotReadyReason, PinVerificationCache } from "./pin-list.ts";

/** The epoch and conversation key a private channel's Pin List is sealed with, from one keys snapshot. */
export function privateChannelKeyOf(keys: ConcordKeys, channelId: string): { epoch: number; convKey: Uint8Array } {
  return {
    epoch: channelEpochOf(keys, channelId),
    convKey: planeKeyFor(keys, { plane: "channel", channelId }).convKey,
  };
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
  readonly upkeep: boolean;
}

/** Pin reads and the explicit replacement write for one community. */
export class CommunityPins {
  /** Current automatic upkeep obstacles, scoped to each channel's selected head. */
  get upkeep$(): ValueStream<readonly ConcordPinUpkeepStatus[]> {
    return this.maintainer?.status$ ?? this.disabledUpkeep$;
  }
  private readonly disabledUpkeep$: ValueStream<readonly ConcordPinUpkeepStatus[]> = valueStream(() => [], of([]));
  private readonly reader: PinListReader;
  private readonly publisher: PinListPublisher;
  private readonly maintainer?: PinMaintainer;
  private readonly retirements?: Subscription;
  /** Channels whose source retirement the maintainer was just told about, so their inputs are re-read after it. */
  private readonly retired$ = new Subject<string>();

  constructor(private readonly host: CommunityPinsOptions) {
    const reader = this.reader = new PinListReader(host.authority);
    this.publisher = new PinListPublisher({
      authority: host.authority,
      editions: host.editions,
      privateWrites: host.privateWrites,
      reader,
    });
    if (!host.upkeep) return;
    const maintainer = this.maintainer = new PinMaintainer({
      duties: () => host.duties,
      self: host.editions.pubkey,
      view: host.authority.view$,
      phase: host.phase,
      reader,
      publisher: this.publisher,
      canWrite: () =>
        host.authority.controlEvidenceReady && !!host.authority.current.baseKeys.control.signing && this.canPin(),
      channelInputs: (id) => this.pinEffects$(id, this.pinList(id)),
    });
    // Chat-derived evidence past a retired source's cutoff stops counting at once; Control Pin List proofs remain
    // independent (CORD-04 §7, CORD-06 §3).
    this.retirements = host.sourceRetirements$.subscribe(({ channelId }) => {
      maintainer.invalidateChannelInputSource(channelId);
      this.retired$.next(channelId);
    });
  }

  /** Open a verified Pin List; an absent head or unavailable private epoch is not an empty list. */
  pinList(channelId: string): PinListRead {
    return this.reader.pinList(channelId);
  }

  /** The pins a reader should see now: edited text, self-deleted, banned-author and expired pins hidden by default. */
  async pins(channelId: string, options: PinDisplayOptions = {}): Promise<VerifiedPin[]> {
    for (let attempt = 0; attempt < 3; attempt++) {
      const view = this.host.authority.current;
      const list = this.reader.readList(channelId, view);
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
        verify: (entry, id) => this.reader.verify(entry, id),
      });
    }
    throw new PinListNotReadyError(channelId, "changed");
  }

  /** Reactive {@link pins}: re-emits on a new Edit, self-deletion, Pin List head or key change, and at expiry. */
  pins$(channelId: string, options: PinDisplayOptions = {}): Observable<VerifiedPin[]> {
    const eid = this.reader.locator(channelId);
    const view$ = this.host.authority.view$;
    const list$ = view$.pipe(
      map((view) => {
        const { state } = view;
        const epochs = this.reader.keyEpochs(channelId, view);
        const head = state.controlVerification?.heads.get(eid);
        const status = state.controlVerification?.suspended.has(eid) ? "suspended" : (head?.hash ?? "none");
        return { key: `${status}|${epochs}`, view };
      }),
      distinctUntilChanged((a, b) => a.key === b.key),
      map(({ view }) => this.reader.readList(channelId, view)),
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
              verify: (entry, id) => this.reader.verify(entry, id),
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
        const pin = this.reader.verify(entry, channelId);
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

  /**
   * Publish a deliberate whole-list replacement. A channel with no Pin List head gets version 1, but only once the
   * community is live and the list is proven absent; otherwise this throws {@link PinListNotReadyError}. A head that
   * moves while the call is signing is never overwritten. A message listed more than once is published once, at its
   * first position, from the copy whose bundled Edit is newest; an Edit its author deleted never counts as newest
   * (D-32), and a kept copy bundling one is published without its `edit` bundle (D-31). Build `entries` from
   * `pins(channelId, { showBanned: true, showExpired: true })`: a default read hides pins this call would drop.
   */
  async setPins(
    channelId: string,
    entries: PinEntry[],
    options?: import("../runtime/write-operation.ts").ConcordWriteOptions,
  ): Promise<void> {
    const operation = WriteOperation.from(options);
    operation.check();
    if (this.host.phase.value !== "live") throw new PinListNotReadyError(channelId, "not-synced");
    if (!this.canPin()) throw new Error("PIN_MESSAGES required");
    const initial = this.host.authority.current;
    const channel = initial.state.channels.find((value) => value.channel_id === channelId);
    if (!channel) throw new Error("Unknown channel");
    if (entries.some((entry) => !verifyPinEntry(entry, channelId))) throw new Error("Invalid pin proof");
    const { ids, edits } = this.pinTargets(channelId, { available: true, entries });
    const evidence = ids.length
      ? await operation.wait(this.host.channels.forChannel(channelId).effects(ids, edits))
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
      verify: (entry, id) => this.reader.verify(entry, id),
    })
      .map(({ entry, pin }) =>
        pin.edit !== undefined && isAuthorDeleted(pin.edit, rumors) ? withoutEdit(entry) : entry
      );
    const eid = this.reader.locator(channelId);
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
        privateKey = this.reader.privateKey(channelId);
      } catch {
        // CORD-04 §7: a private list is sealed under the channel's current key; without it nothing can be written.
        throw new PinListNotReadyError(channelId, "unreadable");
      }
    }
    const before = this.pinnedIds(channelId);
    await this.publisher.publish(channelId, encodePinList(collapsed, privateKey), false, {
      expectedHead: readiness.head?.hash ?? null,
      headChanged: () => new PinListNotReadyError(channelId, "changed"),
      // CORD-04 §1: a first head over an edition current standing rejects climbs past it rather than tying at version 1.
      chainOver: readiness.head ? undefined : rejectedChainBase(history(), eid, state),
    }, operation);
    // The messages this call newly pinned are this client's own pins: their deletion is upkept at once (D-08). Earlier
    // own pins stay on record while the published list still carries them.
    const published = collapsed.flatMap((entry) => this.reader.verify(entry, channelId)?.rumor.id ?? []);
    this.maintainer?.notePinned(channelId, published.filter((id) => !before.has(id)), new Set(published));
  }

  /** The recomputed ids of every verified entry of a channel's current Pin List. */
  private pinnedIds(channelId: string): Set<string> {
    const list = this.pinList(channelId);
    const ids = new Set<string>();
    if (list.available) {
      for (const entry of list.entries) ids.add(this.reader.verify(entry, channelId)?.rumor.id ?? "");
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
    const privateKey = isPrivate ? this.reader.privateKey(channelId) : undefined;
    await this.publisher.publish(channelId, encodePinList([], privateKey));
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
      const verified = this.reader.verify(entry, channelId);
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
    this.reader.clear();
  }

  /** Calls {@link dispose} so `using` declarations release this at scope exit. */
  [Symbol.dispose](): void {
    this.dispose();
  }
}
