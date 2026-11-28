import type { EnvelopeProjection, EnvelopeSource, EnvelopeSourceAdmission, StoredEnvelope } from "./database.ts";
import { sourceKey } from "./evidence.ts";

/** Read immutable prior admission for exactly this source. An alternate source never inherits it. */
export function sourceAdmission(envelope: StoredEnvelope, source: EnvelopeSource): EnvelopeSourceAdmission | undefined {
  return envelope.projection.sourceAdmissions?.find((state) => state.sourceKey === sourceKey(source));
}

/** Apply a source decision without overriding another source that still stands. */
export function projectSources(
  previous: StoredEnvelope | undefined,
  updates: readonly EnvelopeSourceAdmission[],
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
