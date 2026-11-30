import { type CommunityClock, foldAt } from "../runtime/clock.ts";
import { sha256 } from "../../helpers/crypto-provider.ts";
import { bytesToHex, hexToBytes } from "@noble/hashes/utils.js";
import type { NostrEvent } from "applesauce-core/helpers/event";
import type { ISigner } from "applesauce-signers";
import { canonicalJson } from "../../helpers/community-list.ts";
import { foldControl, isDissolution } from "../../helpers/control.ts";
import { editionBinding, epochKeyCommitment, grantLocator } from "../../helpers/crypto.ts";
import { resolveEditionPin } from "../../helpers/editions.ts";
import {
  classifyRotationAuthority,
  type ConcordKeys,
  controlPairScope,
  currentBaseRekeys,
  deriveConcordKeys,
  readRekey,
} from "../../helpers/keys.ts";
import { refoundAuthority, vacVerifier } from "../../helpers/permissions.ts";
import { parseRekeyResult, rekeyLocator, ROOT_SCOPE_HEX } from "../../helpers/rekey.ts";
import {
  type CommunityState,
  type ControlVerification,
  type DecodedEvent,
  type JoinMaterial,
  PERM,
  type VerifiedControlHead,
} from "../../types.ts";
import type { AcceptedForkEdge, DeepCorrectionOptions, ForkProof } from "./deep-correction.ts";
import { continuingControlVerification, controlFloors, mergeControlVerification } from "./historical.ts";

/** Correction state is proposal data, not part of the active Control fold until accepted by the ledger. */
export interface HistoryCorrectionStage {
  state: CommunityState;
  control: DecodedEvent[];
  verification?: ControlVerification;
  evidence?: readonly HistoryProofEvidence[];
  proofCurrent(): boolean;
}

/** Signed input and its exact opening root/Control pair, carried into the staged-evidence persistence step. */
export interface HistoryProofEvidence {
  material: JoinMaterial;
  decoded: DecodedEvent;
  wrap: NostrEvent;
}

/** A bounded, verified source read; `undefined` means the evidence budget was exceeded. */
export interface ExactHistoryRead {
  events: readonly { wrap: NostrEvent; decoded: DecodedEvent }[];
  proof: ForkProof;
  /** A source can contain useful evidence without adequate coverage for ranking. */
  complete: boolean;
}

/** Full root/Control coordinate used for proofs, not merely the epoch. */
export function sameHistoryPair(a: JoinMaterial, b: JoinMaterial): boolean {
  return a.community_id === b.community_id && a.owner === b.owner && a.owner_salt === b.owner_salt &&
    a.root_epoch === b.root_epoch && a.community_root === b.community_root && a.control_pk === b.control_pk;
}

/** Bound receipt identities to a digest even when nested across many edges. */
export function historyDigest(value: unknown): string {
  return bytesToHex(sha256(new TextEncoder().encode(canonicalJson(value))));
}

const authorityRevision = new WeakMap<CommunityState, string>();

function authorityIdentity(state: CommunityState): string {
  const old = authorityRevision.get(state);
  if (old !== undefined) return old;
  const verification = state.controlVerification;
  const ordered = (rows: Iterable<unknown>) => [...rows].map(canonicalJson).sort();
  const head = (
    { eid, vsk, hash, version, edition }: VerifiedControlHead,
  ) => [eid, vsk, hash, version, edition.rumor.id, edition.wrapAuthor, edition.seal?.id];
  const id = historyDigest([
    state.dissolved,
    state.everyone?.permissions,
    ordered(
      state.roles.map((
        { role_id, permissions, rank, position, scope, deleted },
      ) => [role_id, permissions, rank, position, scope, deleted]),
    ),
    ordered(state.grants),
    ordered(state.banlist),
    ordered(state.channels.map(({ channel_id, private: local, public_until }) => [channel_id, local, public_until])),
    verification && [
      verification.communityId,
      verification.incomplete,
      ordered(Array.from(verification.heads.values(), head)),
      ordered([...verification.grantHistory.values()].flatMap((versions) => versions.map(head))),
      ordered(verification.suspended),
      verification.activation && head(verification.activation.witness),
    ],
  ]);
  authorityRevision.set(state, id);
  return id;
}

/** Compare rotation enforcement inputs, not membership or equivalently rebuilt authority view objects. */
export function sameHistoryAuthority(left: CommunityState, right: CommunityState): boolean {
  if (left.material.community_id !== right.material.community_id || left.material.owner !== right.material.owner) {
    return false;
  }
  if (
    left === right || (left.controlVerification === right.controlVerification && left.roles === right.roles &&
      left.grants === right.grants && left.banlist === right.banlist && left.dissolved === right.dissolved &&
      left.everyone === right.everyone && left.channels === right.channels)
  ) return true;
  return authorityIdentity(left) === authorityIdentity(right);
}

/** Discard a late signer result without waiting for its external transport or prompt to settle. */
export function historicalSigner(source: ISigner, signal: AbortSignal): ISigner {
  const nip44 = source.nip44;
  if (!nip44) return source;
  return {
    getPublicKey: () => source.getPublicKey(),
    signEvent: (event) => source.signEvent(event),
    nip44: {
      encrypt: (pubkey, plaintext) => nip44.encrypt(pubkey, plaintext),
      decrypt: async (pubkey, ciphertext) => {
        signal.throwIfAborted();
        let cancel!: () => void;
        const stopped = new Promise<never>((_, reject) => {
          cancel = () => reject(signal.reason);
          signal.addEventListener("abort", cancel, { once: true });
        });
        try {
          return await Promise.race([nip44.decrypt(pubkey, ciphertext), stopped]);
        } finally {
          signal.removeEventListener("abort", cancel);
        }
      },
    },
  };
}

/** Build a single exact source for each admitted ancestor; the presented tip is always last. */
export function historyControlSources(keys: ConcordKeys, ancestors: ConcordKeys[]): ConcordKeys[] {
  const tip = controlPairScope(keys.material);
  const sources = new Map(ancestors.map((source) => [controlPairScope(source.material), source]));
  sources.delete(tip);
  return [...sources.values(), keys];
}

/** Build a replacement projection with positive exact-source support for every continuing floor. */
export function projectHistoryControl(
  keys: ConcordKeys,
  tip: readonly DecodedEvent[],
  prior: readonly DecodedEvent[],
  rekeys: readonly DecodedEvent[],
  settled: ControlVerification | undefined,
  proofCurrent: () => boolean,
  deep: boolean,
  now?: CommunityClock,
): HistoryCorrectionStage | undefined {
  const at = foldAt(now);
  const requested = new Map<string, [string, string, string]>();
  for (const event of rekeys) {
    const parsed = parseRekeyResult(event);
    if (parsed.kind !== "parsed" || !parsed.value.vac) continue;
    const { rotator, vac } = parsed.value;
    if (vac[0].toLowerCase() === grantLocator(hexToBytes(keys.material.community_id), rotator)) {
      requested.set(canonicalJson(vac), vac);
    }
  }
  const binding = editionBinding(hexToBytes(keys.material.community_id));
  const dependencies = prior.filter((event) =>
    [...requested.values()].some((pin) => resolveEditionPin([event], pin, binding).kind === "matched")
  );
  const supported = new Map([...prior, ...tip].map((event) => [event.rumor.id, event]));
  const floors = continuingControlVerification(settled, new Set(supported.keys()));
  // Missing evidence is not proof that a floor belonged only to the displaced branch.
  if (floors.unresolved.length) return;
  const carried = mergeControlVerification(
    deep && prior.length ? foldControl([...prior], keys.material, undefined, at).controlVerification : undefined,
    floors.verification,
  );
  const selected = new Map([...dependencies, ...tip].map((event) => [event.rumor.id, event]));
  if (carried) {
    for (const head of controlFloors(carried)) {
      const source = supported.get(head.edition.rumor.id);
      if (!source) return;
      selected.set(head.edition.rumor.id, source);
    }
  }
  const control = [...selected.values()];
  const state = foldControl(deep ? control : [...tip], keys.material, carried, at);
  return { state, control, verification: deep ? state.controlVerification : carried, proofCurrent };
}

/** CORD-06 §2/§3: require an independently authenticated complete generation at the exact predecessor. */
async function proveAcceptedEdge(
  edge: AcceptedForkEdge,
  keys: ConcordKeys,
  rekeys: DecodedEvent[],
  state: CommunityState,
  self: string,
  signer: ISigner,
  alive: () => boolean,
): Promise<boolean> {
  const commitment = bytesToHex(epochKeyCommitment(keys.material.root_epoch, hexToBytes(keys.material.community_root)));
  const authority = refoundAuthority(state);
  const vac = vacVerifier(state, PERM.BAN);
  const groups = new Map<string, Map<number, DecodedEvent>>();
  for (const event of currentBaseRekeys(keys.material, rekeys)) {
    const parsed = parseRekeyResult(event);
    if (
      parsed.kind !== "parsed" || parsed.value.prevCommit !== commitment ||
      parsed.value.prevEpoch !== BigInt(keys.material.root_epoch) || !authority(parsed.value.rotator)
    ) continue;
    const value = parsed.value;
    const id = canonicalJson([value.rotator, value.ms]);
    let chunks = groups.get(id);
    if (!chunks) groups.set(id, chunks = new Map());
    if (groups.size > 64) return false;
    const old = chunks.get(value.chunkIndex);
    if (old && old.rumor.id !== event.rumor.id) return false;
    chunks.set(value.chunkIndex, event);
  }
  for (const group of groups.values()) {
    const events = [...group.values()];
    const first = parseRekeyResult(events[0]);
    if (first.kind !== "parsed" || group.size !== first.value.chunkCount) continue;
    const locator = rekeyLocator(first.value.rotator, self, ROOT_SCOPE_HEX, first.value.newEpoch);
    const blobs = new Set(events.flatMap((event) => {
      const chunk = parseRekeyResult(event);
      return chunk.kind === "parsed"
        ? chunk.value.blobs.filter((blob) => blob.locator === locator).map((blob) => blob.wrapped)
        : [];
    }));
    if (blobs.size !== 1) continue;
    const matched = await readRekey(
      keys,
      events,
      authority,
      self,
      signer,
      state.channels,
      refoundAuthority(state, PERM.BAN, self),
      (actor, pin) =>
        classifyRotationAuthority(
          actor,
          pin,
          keys.material.owner,
          (state.controlVerification?.grantHistory.get(grantLocator(hexToBytes(keys.material.community_id), actor)) ??
            [])
            .map((head) => head.edition),
          vac,
          {
            settledCitation: !!state.everyone,
            editionBinding: editionBinding(hexToBytes(keys.material.community_id)),
          },
        ),
      undefined,
      state,
    );
    if (!alive()) return false;
    if (matched.kind !== "adopt" || !sameHistoryPair(matched.next.material, edge.child)) continue;
    if (
      edge.child.control_root !== undefined && matched.next.material.control_root !== undefined &&
      edge.child.control_root !== matched.next.material.control_root
    ) continue;
    if (edge.child.refounder !== undefined && edge.child.refounder !== matched.rotator) continue;
    return true;
  }
  return false;
}

/** One isolated fork walk; the caller owns cancellation, transport budgets and commit. */
export function historyForkProof(options: {
  accepted: JoinMaterial;
  edges: AcceptedForkEdge[];
  captured: CommunityState;
  settled?: ControlVerification;
  self: string;
  signer: ISigner;
  signal: AbortSignal;
  alive(): boolean;
  acquire(keys: ConcordKeys, author: string): Promise<ExactHistoryRead | undefined>;
  now?: CommunityClock;
}): DeepCorrectionOptions<HistoryCorrectionStage> {
  const { accepted, captured, settled, signal, alive, self, acquire } = options;
  const signer = historicalSigner(options.signer, signal);
  const readRekeys: DeepCorrectionOptions<HistoryCorrectionStage>["readRekeys"] = async ({ keys }) => {
    const batch = await acquire(keys, keys.nextBaseRekey.key.pk);
    if (!alive() || !batch?.complete) return;
    return { wraps: batch.events.map(({ wrap }) => wrap), proof: batch.proof };
  };
  const projectTip: DeepCorrectionOptions<HistoryCorrectionStage>["projectTip"] = async (
    { keys, prefix, path, rekeys },
  ) => {
    const dissolved = await acquire(keys, keys.dissolved.pk);
    const tombstone = dissolved?.events.find(({ decoded }) => isDissolution(decoded.rumor, accepted));
    if (tombstone) return { kind: "dissolved", wrap: tombstone.wrap };
    if (!alive() || !dissolved?.complete) return { kind: "parked" };
    const ancestors = [
      ...prefix.map(({ parent }) => deriveConcordKeys(parent, [])),
      ...path.map(({ parent }) => parent),
    ];
    const sources = historyControlSources(keys, ancestors);
    const receipts = [dissolved.proof];
    const prior: DecodedEvent[] = [];
    let tip: DecodedEvent[] = [];
    for (const source of sources) {
      const batch = await acquire(source, source.control.pk);
      if (!alive() || !batch?.complete) return { kind: "parked" };
      receipts.push(batch.proof);
      const events = batch.events.map(({ decoded }) => decoded);
      if (source === sources.at(-1)) tip = events;
      else for (const event of events) prior.push(event);
    }
    const proof = {
      id: historyDigest(receipts.map(({ id }) => id)),
      current: () => receipts.every((p) => p.current()),
    };
    const floors = keys.material.root_epoch >= accepted.root_epoch ? settled : undefined;
    const value = projectHistoryControl(keys, tip, prior, rekeys, floors, proof.current, true, options.now);
    if (!value) return { kind: "parked" };
    return {
      kind: "ready",
      state: value.state,
      value,
      proof,
      ...(!path.length
        ? { permits: (actor, pin) => refoundAuthority(captured)(actor) && vacVerifier(captured, PERM.BAN)(actor, pin) }
        : {}),
    };
  };
  type AcceptedProof = ForkProof & { prefix: AcceptedForkEdge[] };
  const proofs = new Map<string, Promise<AcceptedProof | undefined>>();
  const verifyEdge = (edge: AcceptedForkEdge): Promise<AcceptedProof | undefined> => {
    const id = controlPairScope(edge.child);
    const old = proofs.get(id);
    if (old) return old;
    const pending = (async () => {
      const keys = deriveConcordKeys(edge.parent, []);
      const batch = await acquire(keys, keys.nextBaseRekey.key.pk);
      if (!batch?.complete || !alive()) return;
      const rekeys = batch.events.map(({ decoded }) => decoded);
      let prefix: AcceptedForkEdge[] = [];
      let parent: AcceptedProof | undefined;
      let projection = await projectTip({ keys, prefix, path: [], rekeys, signal });
      if (projection.kind !== "ready") return;
      let proven = await proveAcceptedEdge(edge, keys, rekeys, projection.state, self, signer, alive);
      if (!proven && alive() && rekeys.some(({ author }) => author !== accepted.owner)) {
        // A compacted citation can only come from another independently proved accepted predecessor.
        const earlier = options.edges.find(({ child }) => sameHistoryPair(child, edge.parent));
        if (earlier) {
          parent = await verifyEdge(earlier);
          if (parent?.current() && alive()) {
            prefix = [...parent.prefix, earlier];
            projection = await projectTip({ keys, prefix, path: [], rekeys, signal });
            if (projection.kind !== "ready") return;
            proven = await proveAcceptedEdge(edge, keys, rekeys, projection.state, self, signer, alive);
          }
        }
      }
      if (!proven) return;
      const control = projection.proof;
      const current = () => batch.proof.current() && control.current();
      if (!alive() || !current()) return;
      return {
        id: historyDigest([batch.proof.id, control.id, parent?.id]),
        current: () => current() && (parent?.current() ?? true),
        prefix,
      };
    })();
    proofs.set(id, pending);
    return pending;
  };
  return {
    accepted,
    signal,
    signer,
    self,
    revision: () => alive() ? 1 : 0,
    readRekeys,
    projectTip,
    verifyAcceptedEdge: verifyEdge,
  };
}
