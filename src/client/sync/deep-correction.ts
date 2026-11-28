import { bytesToHex, hexToBytes } from "@noble/hashes/utils.js";
import { sha256 } from "../../helpers/crypto-provider.ts";
import type { NostrEvent } from "applesauce-core/helpers/event";
import type { ISigner } from "applesauce-signers";
import { isDissolution } from "../../helpers/control.ts";
import { epochKeyCommitment, grantLocator } from "../../helpers/crypto.ts";
import {
  classifyRotationAuthority,
  type ConcordKeys,
  controlPkFor,
  deriveConcordKeys,
  readRekey,
} from "../../helpers/keys.ts";
import { refoundAuthority, vacVerifier } from "../../helpers/permissions.ts";
import { groupRotations, parseRekeyResult, rekeyLocator, ROOT_SCOPE_HEX } from "../../helpers/rekey.ts";
import { type CommunityState, type DecodedEvent, type JoinMaterial, PERM } from "../../types.ts";
import { archiveMaterial } from "./historical.ts";
import { decodeReceivedWrap } from "./receive.ts";

const HEX = /^[0-9a-f]{64}$/;
const MAX_EDGES = 32;
const MAX_ROTATIONS_PER_EDGE = 64;

/** A structural edge of the current enrollment, not evidence of a signed rotation. */
export interface AcceptedForkEdge {
  parent: JoinMaterial;
  child: JoinMaterial;
}

/** The newest-first contiguous prefix of explicit, unambiguous accepted links. */
export function acceptedForkEdges(tip: JoinMaterial): AcceptedForkEdge[] {
  const edges: AcceptedForkEdge[] = [];
  const roots = tip.held_roots ?? [];
  const { held_roots: _heldRoots, ...anchor } = tip;
  let child: JoinMaterial = { ...anchor, channels: [] };
  if (!pair(child)) return edges;
  while (edges.length < MAX_EDGES && child.prev_root !== undefined) {
    const choices = roots.filter((root) =>
      root.candidate_id === undefined && root.epoch === child.root_epoch - 1 && root.key === child.prev_root
    ).map((root) => archiveMaterial(tip, root));
    const identities = choices.map(pair);
    if (!identities.length || !identities[0] || identities.some((identity) => identity !== identities[0])) break;
    if (new Set(choices.map((choice) => choice.prev_root)).size !== 1) break;
    const signingRoots = new Set(choices.flatMap((choice) => choice.control_root ? [choice.control_root] : []));
    if (signingRoots.size > 1) break;
    const parent = choices.find((choice) => choice.control_root !== undefined) ?? choices[0];
    edges.push({ parent, child });
    child = parent;
  }
  return edges;
}

function pair(material: JoinMaterial): string | undefined {
  if (
    !HEX.test(material.community_root) || !Number.isSafeInteger(material.root_epoch) || material.root_epoch < 0
  ) return undefined;
  try {
    return JSON.stringify([
      material.community_id,
      material.owner,
      material.owner_salt,
      material.root_epoch,
      material.community_root,
      material.control_pk,
      controlPkFor(material),
    ]);
  } catch {
    // Malformed records must not supply an authority coordinate.
    return undefined;
  }
}

/** Opaque evidence revision for one finite read or an already-authenticated local acceptance record. */
export interface ForkProof {
  /** Stable identity of the exact evidence and authority inputs used. */
  id: string;
  /** Synchronously verify that these same inputs are still current. */
  current(): boolean;
}

/** An isolated projection; callers resolve branch-qualified floors before returning `ready`. */
export type ForkProjection<T> =
  | {
    kind: "ready";
    state: CommunityState;
    value: T;
    proof: ForkProof;
    /** Optional additional authority restriction, e.g. the still-current roster at a divergence. */
    permits?: (actor: string, vac: [string, string, string] | undefined) => boolean;
  }
  | { kind: "parked" }
  | { kind: "dissolved"; wrap: NostrEvent };

/** The authenticated outgoing evidence for a projected branch coordinate. */
export interface ForkTransition {
  parent: ConcordKeys;
  successor: ConcordKeys;
  rotator: string;
  /** All exact outgoing wire evidence, for detecting changes to the ranking inputs. */
  evidence: DecodedEvent[];
  /** The independently verified signed generation that delivered this successor. */
  selectedEvidence: DecodedEvent[];
}

/** Each acquisition is independent and cancellable; no callback may install state or route into live stores. */
export interface DeepCorrectionOptions<T> {
  accepted: JoinMaterial;
  signal: AbortSignal;
  signer: ISigner;
  self: string;
  /** The captured enrollment/material and live authority revision; staged acquisitions must not advance it. */
  revision(): string | number;
  /** Prove that a structural edge belongs to the captured enrollment, not simply that both keys were once held. */
  verifyAcceptedEdge(edge: AcceptedForkEdge, signal: AbortSignal): Promise<ForkProof | undefined>;
  /**
   * Read exact Control and dissolution, project required verified floors, and return a guarded receipt.
   * `prefix` excludes the displaced suffix. `path` is empty while probing an accepted predecessor.
   */
  projectTip(input: {
    keys: ConcordKeys;
    prefix: readonly AcceptedForkEdge[];
    path: readonly ForkTransition[];
    /** Exact, authenticated outgoing candidates whose Grant citations may need resolving; not authority yet. */
    rekeys: readonly DecodedEvent[];
    signal: AbortSignal;
  }): Promise<ForkProjection<T>>;
  /** Read the exact next-rekey address for these keys. A missing or incomplete acquisition returns undefined. */
  readRekeys(input: {
    keys: ConcordKeys;
    signal: AbortSignal;
  }): Promise<{ wraps: readonly NostrEvent[]; proof: ForkProof } | undefined>;
}

/** No adoption or removal is performed here; the caller must guard and serialize a final commit. */
export type DeepCorrectionResult<T> =
  | {
    kind: "ready";
    divergence: AcceptedForkEdge;
    acceptedPath: AcceptedForkEdge[];
    path: ForkTransition[];
    final: ConcordKeys;
    projection: T;
    revision: string | number;
    evidenceDigest: string;
    proofCurrent(): boolean;
  }
  | { kind: "none" }
  | { kind: "parked"; reason: "proof" | "control" | "rekey" | "pair" | "stale" | "unavailable" }
  | { kind: "cancelled" }
  | { kind: "dissolved"; event: DecodedEvent };

function exactRekeys(keys: ConcordKeys, wraps: readonly NostrEvent[]): DecodedEvent[] {
  const author = keys.nextBaseRekey.key.pk;
  const descriptor = keys.planes.get(author)!;
  const epoch = BigInt(keys.material.root_epoch);
  const commitment = bytesToHex(epochKeyCommitment(epoch, hexToBytes(keys.material.community_root)));
  const evidence = new Map<string, DecodedEvent>();
  for (const wrap of wraps) {
    if (wrap.pubkey !== author || evidence.has(wrap.id)) continue;
    const event = decodeReceivedWrap(wrap, descriptor);
    if (!event) continue;
    const parsed = parseRekeyResult(event);
    if (
      parsed.kind === "parsed" && parsed.value.scopeIdHex === ROOT_SCOPE_HEX &&
      parsed.value.newEpoch === epoch + 1n && parsed.value.prevEpoch === epoch && parsed.value.prevCommit === commitment
    ) evidence.set(event.wrapId, event);
  }
  return [...evidence.values()];
}

/**
 * CORD-06 §2/§3: rank a strictly lower sibling at the first proven divergence and follow its
 * signed continuation in isolation, stopping after projecting Control at the captured height.
 */
export async function stageDeepCorrection<T>(options: DeepCorrectionOptions<T>): Promise<DeepCorrectionResult<T>> {
  const { accepted, signal } = options;
  const revision = options.revision();
  const proofs: ForkProof[] = [];
  const wire: string[][] = [];
  const proofCurrent = () => {
    try {
      return !signal.aborted && revision === options.revision() && proofs.every((proof) => proof.current());
    } catch {
      return false;
    }
  };
  const interrupted = (): DeepCorrectionResult<T> =>
    signal.aborted ? { kind: "cancelled" } : { kind: "parked", reason: "stale" };
  const acceptedPath: AcceptedForkEdge[] = [];
  let unprovenEdge = false;

  try {
    // Qualify from the live tip back: an older edge cannot bypass a gap in the
    // proof connecting it to the captured enrollment.
    for (const edge of acceptedForkEdges(accepted)) {
      if (!proofCurrent()) return interrupted();
      const proof = await options.verifyAcceptedEdge(edge, signal);
      if (!proofCurrent()) return interrupted();
      if (!proof) {
        unprovenEdge = true;
        break;
      }
      proofs.push(proof);
      acceptedPath.unshift(edge);
    }
    if (!proofCurrent()) return interrupted();
    const noDivergence: DeepCorrectionResult<T> = unprovenEdge ? { kind: "parked", reason: "proof" } : { kind: "none" };
    if (!acceptedPath.length) return noDivergence;

    const path: ForkTransition[] = [];
    let divergence: AcceptedForkEdge | undefined;
    let current: ConcordKeys | undefined;
    let prefix: AcceptedForkEdge[] = [];
    for (let i = 0; i < acceptedPath.length + MAX_EDGES; i++) {
      if (!proofCurrent()) return interrupted();
      const edge = divergence ? undefined : acceptedPath[i];
      if (!divergence && !edge) return noDivergence;
      if (edge) {
        prefix = acceptedPath.slice(0, i);
        const lineage = prefix.map(({ parent }) => {
          // Exact matched saved records may retain the already committed time.
          const old = (accepted.held_roots ?? []).find((record) =>
            record.candidate_id === undefined && record.epoch === parent.root_epoch &&
            record.key === parent.community_root && record.control_pk === parent.control_pk &&
            record.control_root === parent.control_root && record.prev_root === parent.prev_root
          );
          return {
            epoch: parent.root_epoch,
            key: parent.community_root,
            ...old,
            prev_root: parent.prev_root,
            control_pk: parent.control_pk,
            control_root: parent.control_root,
          };
        }).reverse();
        current = deriveConcordKeys({ ...edge.parent, held_roots: lineage }, []);
      }
      if (!current) return { kind: "parked", reason: "proof" };
      const reachedTip = divergence !== undefined && current.material.root_epoch >= accepted.root_epoch;
      const read = reachedTip ? undefined : await options.readRekeys({ keys: current, signal });
      if (!proofCurrent()) return interrupted();
      if (read) proofs.push(read.proof);
      const events = read ? exactRekeys(current, read.wraps) : [];
      const observed = await options.projectTip({ keys: current, prefix, path: [...path], rekeys: events, signal });
      if (!proofCurrent()) return interrupted();
      if (observed.kind === "dissolved") {
        const descriptor = current.planes.get(current.dissolved.pk)!;
        const event = observed.wrap.pubkey === current.dissolved.pk && decodeReceivedWrap(observed.wrap, descriptor);
        return event && isDissolution(event.rumor, accepted)
          ? { kind: "dissolved", event }
          : { kind: "parked", reason: "control" };
      }
      if (
        observed.kind !== "ready" || pair(observed.state.material) !== pair(current.material) ||
        observed.state.material.control_root !== current.material.control_root
      ) {
        return { kind: "parked", reason: "control" };
      }
      proofs.push(observed.proof);
      if (!proofCurrent()) return interrupted();
      if (reachedTip && divergence) {
        return {
          kind: "ready",
          divergence,
          acceptedPath: [...acceptedPath],
          path,
          final: deriveConcordKeys(current.material, observed.state.channels, current),
          projection: observed.value,
          revision,
          evidenceDigest: bytesToHex(sha256(new TextEncoder().encode(JSON.stringify([
            revision,
            proofs.map((proof) => proof.id),
            wire,
          ])))),
          proofCurrent,
        };
      }

      if (!read) return { kind: "parked", reason: "rekey" };
      const authority = refoundAuthority(observed.state);
      const canExcludeSelf = refoundAuthority(observed.state, PERM.BAN, options.self);
      const vac = vacVerifier(observed.state, PERM.BAN);
      const communityId = hexToBytes(current.material.community_id);
      const owner = current.material.owner;
      const citationVerdict = (actor: string, citation: [string, string, string] | undefined) => {
        if (observed.permits?.(actor, citation) === false) return false;
        const eid = grantLocator(communityId, actor);
        if (actor !== owner && citation?.[0]?.toLowerCase() !== eid) return false;
        const editions = observed.state.controlVerification?.grantHistory.get(eid)?.map((head) => head.edition) ?? [];
        return classifyRotationAuthority(
          actor,
          citation,
          owner,
          editions,
          vac,
        );
      };
      const generations = new Map<string, DecodedEvent[]>();
      for (const event of events) {
        const parsed = parseRekeyResult(event);
        if (parsed.kind === "parsed" && authority(parsed.value.rotator)) {
          const chunk = parsed.value;
          // The normal fold can coalesce a same-actor retry across different
          // times. Deep correction must not let that hide a contradictory pair.
          const id = JSON.stringify([chunk.rotator, chunk.prevCommit, chunk.ms]);
          let generation = generations.get(id);
          if (!generation) generations.set(id, generation = []);
          if (generations.size > MAX_ROTATIONS_PER_EDGE) return { kind: "parked", reason: "rekey" };
          generation.push(event);
        }
      }
      wire.push(events.map((event) => event.wrapId).sort());
      // Never offer unverified archive/candidate records as successor evidence.
      const predecessor = deriveConcordKeys({ ...current.material, held_roots: [] }, observed.state.channels);
      const verified = [];
      for (const [, generation] of [...generations].sort(([a], [b]) => a < b ? -1 : a > b ? 1 : 0)) {
        // A deep correction replaces independently verified accepted history,
        // unlike a single positive step from the current predecessor. This
        // isolated proof still requires a complete authorized generation.
        const parsedGeneration = generation.flatMap((event) => {
          const parsed = parseRekeyResult(event);
          return parsed.kind === "parsed" ? [parsed.value] : [];
        });
        const sets = groupRotations(parsedGeneration);
        if (sets.length !== 1 || !sets[0].complete) {
          if (
            parsedGeneration.some((chunk) => {
              const verdict = citationVerdict(chunk.rotator, chunk.vac);
              return verdict && (verdict.kind === "eligible" || verdict.kind === "parked");
            })
          ) return { kind: "parked", reason: "rekey" };
          continue;
        }
        const indexes = new Map<number, string>();
        const recipientBlobs = new Set<string>();
        let conflictingIndex = false;
        for (const event of generation) {
          const parsed = parseRekeyResult(event);
          if (parsed.kind !== "parsed") continue;
          const chunk = parsed.value;
          const index = chunk.chunkIndex;
          const previous = indexes.get(index);
          conflictingIndex ||= previous !== undefined && previous !== event.rumor.id;
          indexes.set(index, event.rumor.id);
          const locator = rekeyLocator(chunk.rotator, options.self, ROOT_SCOPE_HEX, chunk.newEpoch);
          for (const blob of chunk.blobs) if (blob.locator === locator) recipientBlobs.add(blob.wrapped);
        }
        if (conflictingIndex || recipientBlobs.size > 1) {
          // A rewrap or repeated identical ciphertext is harmless, but the
          // ordinary fold opens only the first blob at our locator.
          for (const event of generation) {
            const parsed = parseRekeyResult(event);
            if (parsed.kind !== "parsed") continue;
            const verdict = citationVerdict(event.author, parsed.value.vac);
            if (verdict && (verdict.kind === "eligible" || verdict.kind === "parked")) {
              return { kind: "parked", reason: "rekey" };
            }
          }
        }
        const result = await readRekey(
          predecessor,
          generation,
          authority,
          options.self,
          options.signer,
          observed.state.channels,
          canExcludeSelf,
          citationVerdict,
        );
        if (!proofCurrent()) return interrupted();
        if (result.diagnostics?.some(({ status, reason }) => status === "parked" && reason !== "continuity-gap")) {
          return { kind: "parked", reason: "rekey" };
        }
        // A complete, authorized exclusion carries no blob we can rank. The
        // normal live fold can choose a readable candidate; replacing an
        // independently accepted tip requires proving the winning branch.
        if (result.kind === "removed") return { kind: "parked", reason: "rekey" };
        if (result.kind === "adopt") verified.push({ ...result, selectedEvidence: generation });
      }
      verified.sort((a, b) => {
        const left = a.next.material.community_root;
        const right = b.next.material.community_root;
        return left < right
          ? -1
          : left > right
          ? 1
          : Number(b.next.material.control_root !== undefined) - Number(a.next.material.control_root !== undefined);
      });
      const result = verified[0];
      if (!result) {
        if (divergence) return { kind: "parked", reason: "rekey" };
        continue;
      }
      const material = result.next.material;
      const lowest = verified.filter(({ next }) => next.material.community_root === material.community_root);
      if (
        lowest.some(({ next }) => pair(next.material) !== pair(material)) ||
        new Set(lowest.flatMap(({ next }) => next.material.control_root ? [next.material.control_root] : [])).size > 1
      ) return { kind: "parked", reason: "pair" };
      if (edge && material.community_root >= edge.child.community_root) {
        if (material.community_root === edge.child.community_root && pair(material) !== pair(edge.child)) {
          return { kind: "parked", reason: "pair" };
        }
        continue;
      }
      divergence ??= edge;
      // The selected predecessor is read-only history on the replacement branch.
      // Preserve other staged ancestors, but not unselected candidates or the losing suffix.
      const prior = material.held_roots?.find((root) =>
        root.candidate_id === undefined && root.epoch === current!.material.root_epoch &&
        root.key === current!.material.community_root && root.control_pk === current!.material.control_pk
      );
      if (!prior) return { kind: "parked", reason: "proof" };
      const successor = deriveConcordKeys({
        ...material,
        held_roots: [prior, ...current.material.held_roots ?? []],
      }, []);
      path.push({
        parent: current,
        successor,
        rotator: result.rotator,
        evidence: events,
        selectedEvidence: result.selectedEvidence,
      });
      current = successor;
    }
    return { kind: "parked", reason: "rekey" };
  } catch {
    return proofCurrent() ? { kind: "parked", reason: "unavailable" } : interrupted();
  }
}
