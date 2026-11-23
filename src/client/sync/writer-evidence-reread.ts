// A bounded authority reread of the evidence a channel's writer backstop decides from (CORD-03 §1 writer ledgers).
import type { EventStore } from "applesauce-core";
import type { NostrEvent } from "applesauce-core/helpers/event";
import { hexToBytes } from "@noble/hashes/utils.js";
import type { Observable } from "rxjs";
import { channelAccessGroupKey } from "../../helpers/crypto.ts";
import type { ConcordKeys, PlaneInfo } from "../../helpers/keys.ts";
import type { ConcordSyncPhase, DecodedEvent, JoinMaterial } from "../../types.ts";
import type { ValueStream } from "../runtime/value-stream.ts";
import type { SyncRead } from "./context.ts";
import { coordinateSignal } from "./coordinate-signal.ts";
import { sameMaterialCoordinate } from "./root-coordinate.ts";
import type { SyncScheduler } from "./scheduler.ts";
import { streamAuthorBatch, type StreamRouteOutcome } from "./sync-stream.ts";

/** Opens and records a channel's Access deliveries for a reread; `A` is the opened delivery. */
export interface WriterAccessEvidence<A> {
  /** Open `wrap` on `channelId`'s Access plane at the current root, or nothing when it is not a delivery there. */
  open(wrap: NostrEvent, channelId: string): A | undefined;
  /** Record an opened delivery that was durably retained while the reread is still current. */
  record(opened: A): void;
}

/** Inputs a {@link WriterEvidenceReread} reads live. */
export interface WriterEvidenceRereadOptions<T, A> {
  /** The shared sync budget the reread is scheduled on at authority priority. */
  readonly scheduler: Pick<SyncScheduler, "schedule">;
  /** The held community sync transport. */
  readonly sync: SyncRead;
  /** Wrap-level store a decoded Access delivery's wire wrap is read back from. */
  readonly wraps: Pick<EventStore, "getEvent">;
  /** The installed material; the reread stops when its root coordinate changes. */
  readonly material: ValueStream<JoinMaterial>;
  /** The current composed keys: Control, Guestbook and every held plane. */
  keys(): ConcordKeys;
  /** The Roles v2 Access, bootstrap and writer planes the reread may also decode. */
  planes(): ReadonlyMap<string, PlaneInfo>;
  /** The authority phase; leaving `live` stops the reread. */
  readonly authorityPhase: ValueStream<ConcordSyncPhase>;
  /** Re-checks liveness whenever sync phase, authority readiness or coverage moves. */
  readonly changes$: Observable<unknown>;
  /** Whether the owning writers are neither disposed nor sealed. */
  active(): boolean;
  /** Aborted when the owning writers are disposed. */
  readonly stopped: AbortSignal;
  /** Opens and records the channel's Access deliveries. */
  readonly access: WriterAccessEvidence<A>;
  /** Retain a verified Access wrap durably; resolves false when it was not retained. */
  retainAccess(wrap: NostrEvent, info: PlaneInfo): Promise<boolean>;
  /** Route any other decoded arrival through the community's plane ingress. */
  route(
    info: PlaneInfo,
    decoded: DecodedEvent,
    report?: (outcome: StreamRouteOutcome) => void,
    wire?: NostrEvent,
  ): Promise<void>;
  /** Resolves once the accepted authority view matches `material`. */
  waitForAuthorityView(material: JoinMaterial): Promise<void>;
  /** The channel's backstop snapshot judged as a complete read; nothing when it is not judgeable now. */
  snapshot(channelId: string): T | undefined;
}

/**
 * Rereads a channel's Control, Guestbook and Access evidence at the current root coordinate and returns the complete
 * read snapshot `T`, or nothing when the read was incomplete or its authority moved before it settled.
 */
export class WriterEvidenceReread<T, A> {
  /** @param options The live inputs and ingress ports. */
  constructor(private readonly options: WriterEvidenceRereadOptions<T, A>) {}

  /**
   * @param channelId The channel whose writer evidence to reread.
   * @param signal Aborts the reread.
   * @returns The complete-read snapshot, or nothing.
   */
  async reread(channelId: string, signal: AbortSignal): Promise<T | undefined> {
    const options = this.options;
    const initial = options.material.value;
    const keys = options.keys();
    const control = keys.control.pk;
    const guestbook = keys.guestbook.pk;
    const access = channelAccessGroupKey(
      hexToBytes(initial.community_root),
      hexToBytes(channelId),
      initial.root_epoch,
    );
    const planes = new Map([...keys.planes, ...options.planes()]);
    const alive = () =>
      !signal.aborted && options.active() && options.authorityPhase.value === "live" &&
      sameMaterialCoordinate(initial, options.material.value);
    if (!alive()) return;
    const { result } = await options.scheduler.schedule("authority", (jobSignal) => {
      const current = () => alive() && !jobSignal.aborted;
      // The authority phase is not signal-backed: leaving live stops the read, as the cooperative check did.
      const scope = new AbortController();
      const phase = options.changes$.subscribe(() => {
        if (!alive()) scope.abort();
      });
      if (!alive()) scope.abort();
      return streamAuthorBatch(
        {
          ...options.sync,
          signal: coordinateSignal(
            options.material,
            initial,
            AbortSignal.any([jobSignal, scope.signal, options.stopped]),
          ),
          route: async (info, decoded, report, wire) => {
            if (!current()) {
              report?.("unclassified");
              return;
            }
            if (info.type === "channel-access") {
              const wrap = wire ?? options.wraps.getEvent(decoded.wrapId);
              const opened = wrap && options.access.open(wrap, channelId);
              if (!opened || !wrap || !await options.retainAccess(wrap, info)) {
                report?.("rejected");
                return;
              }
              if (!current()) {
                report?.("unclassified");
                return;
              }
              options.access.record(opened);
              report?.("retained");
            } else await options.route(info, decoded, report, wire);
          },
        },
        [control, guestbook, access.pk],
        planes,
        {},
        { onCleanRelay: () => {} },
      ).finally(() => {
        phase.unsubscribe();
        scope.abort();
      });
    }, signal);
    const batch = await result;
    if (!batch.complete || batch.unclassified > 0 || !alive()) return;
    await options.waitForAuthorityView(initial);
    return alive() ? options.snapshot(channelId) : undefined;
  }
}
