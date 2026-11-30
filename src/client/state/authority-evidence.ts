import { combineLatest, Observable } from "rxjs";
import { CONTROL_KIND } from "../../helpers/control.ts";
import { JOIN_LEAVE_KIND, KICK_KIND, SNAPSHOT_KIND } from "../../helpers/guestbook.ts";
import { NICKNAME_KIND, TIMEOUT_KIND } from "../../helpers/guestbook-policy.ts";
import { controlPairScope, deriveBaseKeys } from "../../helpers/keys.ts";
import type { DecodedEvent, JoinMaterial } from "../../types.ts";
import type { Envelope, EnvelopeSource } from "../storage/envelopes/database.ts";
import { decodedFromEnvelope, preferredEnvelope, sourceKey } from "../storage/envelopes/evidence.ts";
import { scheduleEnvelopeTimer } from "../storage/envelopes/scheduler.ts";
import { isSettledHydration } from "../storage/envelopes/view-cache.ts";
import type { ConcordEnvelopeStore, EnvelopeEvidenceView, EnvelopeResidentBudget } from "../storage/envelopes/store.ts";
import { explicitAncestors } from "../sync/historical.ts";
import { CORRECTION_CONTROL_PARTITION, historyEnvelopeSource } from "../sync/history-evidence.ts";

/** Fast replay emits the first page, then geometrically larger snapshots; a stalled read still flushes its last page. */
function coalesceColdControl(
  source$: Observable<EnvelopeEvidenceView>,
): Observable<EnvelopeEvidenceView> {
  return new Observable((subscriber) => {
    let nextRows = 1;
    let pending: EnvelopeEvidenceView | undefined;
    let cancelTrailing: (() => void) | undefined;
    const clear = () => {
      pending = undefined;
      cancelTrailing?.();
      cancelTrailing = undefined;
    };
    const binding = source$.subscribe({
      next: (view) => {
        clear();
        if (!view.coldPage || view.rows.length >= nextRows) {
          if (view.coldPage) nextRows = view.rows.length * 2;
          subscriber.next(view);
        } else {
          pending = view;
          cancelTrailing = scheduleEnvelopeTimer(() => {
            const next = pending;
            clear();
            if (next) subscriber.next(next);
          }, 100);
        }
      },
      error: (cause) => subscriber.error(cause),
      complete: () => {
        const next = pending;
        clear();
        if (next) subscriber.next(next);
        subscriber.complete();
      },
    });
    return () => {
      clear();
      binding.unsubscribe();
    };
  });
}

/** True when an emission only changed coverage rather than the resident evidence. */
export function sameEvidenceRows(previous: EnvelopeEvidenceView | undefined, current: EnvelopeEvidenceView): boolean {
  return !!previous && (previous.rows === current.rows ||
    (previous.rowsRevision !== undefined && previous.rowsRevision === current.rowsRevision));
}

/** Observe the two independently bounded Control planes without treating either as complete by itself. */
export function observeControlEvidence(
  store: Pick<ConcordEnvelopeStore, "view$">,
  budget: EnvelopeResidentBudget,
  sources: readonly EnvelopeSource[],
): Observable<EnvelopeEvidenceView> {
  const filters = [{ kinds: [CONTROL_KIND] }];
  return new Observable((subscriber) => {
    let previousOrdinary: EnvelopeEvidenceView | undefined;
    let previousCorrection: EnvelopeEvidenceView | undefined;
    let union: Envelope[] = [];
    return combineLatest([
      coalesceColdControl(store.view$(filters, { partition: "control", sources }, { ...budget, mode: "evidence" })),
      coalesceColdControl(
        store.view$(filters, { partition: CORRECTION_CONTROL_PARTITION, sources }, { ...budget, mode: "evidence" }),
      ),
    ]).subscribe({
      next: ([ordinary, correction]) => {
        if (!sameEvidenceRows(previousOrdinary, ordinary) || !sameEvidenceRows(previousCorrection, correction)) {
          const rows = new Map<string, Envelope>();
          for (const row of [...ordinary.rows, ...correction.rows]) {
            const previous = rows.get(row.wrapId);
            if (!previous) rows.set(row.wrapId, row);
            else {
              const sources = new Map(previous.sources.map((source) => [sourceKey(source), source]));
              for (const source of row.sources) {
                const key = sourceKey(source);
                const known = sources.get(key);
                if (!known || (source.beforeMs ?? Infinity) < (known.beforeMs ?? Infinity)) sources.set(key, source);
              }
              rows.set(row.wrapId, { ...previous, sources: [...sources.values()] });
            }
          }
          union = [...rows.values()];
        }
        previousOrdinary = ordinary;
        previousCorrection = correction;
        subscriber.next({
          rows: union,
          // Report the less settled plane: either one still reading, else either one only re-reading.
          hydration: !isSettledHydration(ordinary.hydration)
            ? ordinary.hydration
            : !isSettledHydration(correction.hydration) || ordinary.hydration.status === "ready"
            ? correction.hydration
            : ordinary.hydration,
        });
      },
      error: (cause) => subscriber.error(cause),
      complete: () => subscriber.complete(),
    });
  });
}

/** The current exact Control pair and only its explicitly proven ancestor chain. */
export function acceptedControlSources(material: JoinMaterial): EnvelopeSource[] {
  return [material, ...explicitAncestors(material)].map((member) => {
    const keys = deriveBaseKeys(member);
    return historyEnvelopeSource(keys, keys.control.pk, { type: "control", convKey: keys.control.convKey });
  });
}

/** Bind the bounded Guestbook evidence view for the selected root epoch. */
export function observeGuestbookEvidence(
  store: Pick<ConcordEnvelopeStore, "view$">,
  budget: EnvelopeResidentBudget,
  partition: string,
  source: EnvelopeSource,
): Observable<EnvelopeEvidenceView> {
  return store.view$(
    [{ kinds: [JOIN_LEAVE_KIND, KICK_KIND, SNAPSHOT_KIND, TIMEOUT_KIND, NICKNAME_KIND] }],
    { partition, sources: [source] },
    { ...budget, mode: "evidence" },
  );
}

/** Retain one representative per Control rumor only after selecting its authenticated branch. */
export function controlRecords(rows: readonly Envelope[], material: JoinMaterial): DecodedEvent[] {
  const current = controlPairScope(material);
  const exact = new Set([current, ...explicitAncestors(material).map(controlPairScope)]);
  const records = new Map<string, Envelope>();
  for (const row of rows) {
    if (!row.sources.some(({ rootId }) => exact.has(rootId))) continue;
    const old = records.get(row.rumorId);
    const preferred = preferredEnvelope(old ? [old, row] : [row], ({ rootId }) => rootId === current);
    if (preferred) records.set(row.rumorId, preferred);
  }
  return [...records.values()].map((row) => decodedFromEnvelope(row));
}

/** The Guestbook uses the accepted read coordinate, not a fabricated split-Control association. */
export function guestbookRecords(rows: readonly Envelope[], book: EnvelopeSource): DecodedEvent[] {
  const events = new Map<string, DecodedEvent>();
  for (const row of rows) {
    if (events.has(row.rumorId)) continue;
    const source = row.sources.find(({ rootId, readAddress, readEpoch }) =>
      rootId === book.rootId && readAddress === book.readAddress && readEpoch === book.readEpoch
    );
    if (source) events.set(row.rumorId, decodedFromEnvelope(row, source));
  }
  return [...events.values()];
}
