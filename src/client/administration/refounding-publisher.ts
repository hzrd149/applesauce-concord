// CORD-06 §3 Refounding artifact publication: sends exact signed wraps under the actor's identity check and judges the
// common-majority relay coverage a stage needs, including coverage retained from earlier attempts.
import type { NostrEvent } from "applesauce-core/helpers/event";
import { mergeRelaySets } from "applesauce-core/helpers/relays";
import type { GroupKey } from "../../helpers/crypto.ts";
import type { RefoundingInitiatorOptions } from "./refounding-initiator.ts";
import type { RefoundingScope } from "./refounding-scope.ts";
import {
  evaluateCommonRelayCoverage,
  type RefoundingArtifact,
  type RefoundingArtifactEvidence,
  type RefoundingArtifactPublication,
  type RefoundingCoverage,
} from "./refounding.ts";

/** One signed artifact and the exact wrap that carries it. */
export type ArtifactWrap = { artifact: RefoundingArtifact; wrap: NostrEvent };

const MAX_CONCURRENT_ARTIFACTS = 8;

/** Label every wrap as an artifact of `kind`. */
export function artifacts(kind: RefoundingArtifact["kind"], wraps: NostrEvent[]): ArtifactWrap[] {
  return wraps.map((wrap) => ({ artifact: { id: wrap.id, kind }, wrap }));
}

/** The common-majority coverage of `wraps` from relay acceptances already recorded in `evidence`. */
export function retainedCoverage(
  evidence: RefoundingArtifactEvidence[],
  wraps: ArtifactWrap[],
  relays: string[],
): RefoundingCoverage {
  return evaluateCommonRelayCoverage(
    wraps.map(({ artifact }) => ({
      artifact,
      responses: (evidence.find((row) => row.artifact.id === artifact.id && row.artifact.kind === artifact.kind)
        ?.acceptedRelays ?? []).map((from) => ({ from, ok: true })),
    })),
    relays,
  );
}

/** Merge a new attempt's evidence into earlier evidence: acceptances are kept and causes accumulate. */
export function mergeEvidence(
  previous: RefoundingArtifactEvidence[],
  attempt: RefoundingArtifactEvidence[],
): RefoundingArtifactEvidence[] {
  return [
    ...previous.filter((old) => !attempt.some((row) => row.artifact.id === old.artifact.id)),
    ...attempt.map((row) => {
      const old = previous.find((candidate) => candidate.artifact.id === row.artifact.id);
      if (!old) return row;
      const relays = row.relays.map((r) =>
        old.acceptedRelays.includes(r.relay) ? { ...r, status: "accepted" as const } : r
      );
      return {
        ...row,
        relays,
        acceptedRelays: relays.filter((r) => r.status === "accepted").map((r) => r.relay),
        causes: [...old.causes, ...row.causes],
      };
    }),
  ];
}

/** Publishes Refounding artifacts as the actor and evaluates their relay coverage. */
export class RefoundingPublisher {
  /**
   * @param options The actor, its signer and the community publisher.
   * @param scope The Refounding owner's admission lifecycle.
   */
  constructor(
    private readonly options: Pick<RefoundingInitiatorOptions, "actor" | "signer" | "publisher">,
    private readonly scope: Pick<RefoundingScope, "signal" | "wait" | "ownPreparation">,
  ) {}

  /** The normalized protocol relay set a new operation captures. */
  protocolRelays(): string[] {
    return mergeRelaySets(this.options.publisher.protocolRelays());
  }

  /** The relays a publication is sent to, possibly beyond the protocol set. */
  transportRelays(): string[] {
    return this.options.publisher.transportRelays();
  }

  /** Make the publisher able to authenticate and route the given keys. */
  register(keys: GroupKey[]): void {
    this.options.publisher.register(keys);
  }

  /** Throw unless the signer is still the actor, checking `assertCurrent` before and after asking. */
  async assertActor(assertCurrent: () => void, signal: AbortSignal = this.scope.signal): Promise<void> {
    assertCurrent();
    if (
      await this.scope.wait(this.scope.ownPreparation(this.options.signer.getPublicKey()), signal) !==
        this.options.actor
    ) {
      throw new Error("refounding signer does not match actor");
    }
    assertCurrent();
  }

  /** Send each exact wrap to `transport` and evaluate common-majority coverage over `protocol`. */
  async publish(
    wraps: ArtifactWrap[],
    transport: string[],
    protocol: string[],
    assertCurrent: () => void,
    signal: AbortSignal = this.scope.signal,
    revalidate?: () => Promise<void>,
  ): Promise<RefoundingCoverage> {
    await this.assertActor(assertCurrent, signal);
    const publications: RefoundingArtifactPublication[] = [];
    let cursor = 0;
    const send = async () => {
      while (cursor < wraps.length) {
        const index = cursor++;
        const { artifact, wrap } = wraps[index];
        try {
          await revalidate?.();
          assertCurrent();
          publications[index] = {
            artifact,
            responses: await this.options.publisher.publish(transport, wrap, assertCurrent),
          };
        } catch (cause) {
          publications[index] = { artifact, responses: [], cause };
        }
      }
    };
    // Retain every ack needed for the common-majority proof without exhausting Publisher admission.
    await Promise.all(Array.from({ length: Math.min(wraps.length, MAX_CONCURRENT_ARTIFACTS) }, send));
    return evaluateCommonRelayCoverage(publications, protocol);
  }
}
