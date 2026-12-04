// CORD-06 §3 losing-root recovery: when a stored Refounding lost to a sibling, keep its losing root as held history and
// reissue its branch-only private channel secrets on the authenticated winning chain. The losing parent's signed base
// artifacts are never republished; material changes are only ever proposed to the ledger.
import { bytesToHex, hexToBytes } from "@noble/hashes/utils.js";
import type { ISigner } from "applesauce-signers";
import { canonicalJson } from "../../helpers/community-list.ts";
import { buildChannelRekey, deriveConcordKeys, readRekey } from "../../helpers/keys.ts";
import {
  channelRotationAuthority,
  channelRotationVac,
  refoundAuthority,
  vacVerifier,
} from "../../helpers/permissions.ts";
import {
  base64ToBytes,
  decodeWrappedKey,
  findBlob,
  groupRotations,
  parseRekeyResult,
  rekeyLocator,
} from "../../helpers/rekey.ts";
import { type JoinMaterial, PERM } from "../../types.ts";
import { acceptedPredecessor } from "../sync/capabilities.ts";
import { decodeReceivedWrap } from "../sync/receive.ts";
import type { RefoundingInitiatorOptions } from "./refounding-initiator.ts";
import { type RefoundingPlanner, sameCoordinate, stateIdentity } from "./refounding-planner.ts";
import type { RefoundingProof } from "./refounding-proof.ts";
import { artifacts, mergeEvidence, type RefoundingPublisher, retainedCoverage } from "./refounding-publisher.ts";
import type { RefoundingScope, RefoundingView } from "./refounding-scope.ts";
import { type PendingRefoundingRecord, RefoundingPublicationError, type RefoundingResult } from "./refounding.ts";

/** Recovers a stored Refounding whose root lost to a sibling (CORD-06 §3). */
export class LosingRootRecovery {
  /**
   * @param options The actor, its signers, the pending store, authority reads, the material ledger and repair ingest.
   * @param scope The Refounding owner's admission lifecycle and verified view.
   * @param planner Reads the actor's signed citations.
   * @param publisher Publishes repaired channel rekeys and evaluates their coverage.
   */
  constructor(
    private readonly options: Pick<
      RefoundingInitiatorOptions,
      "actor" | "signer" | "rekeySigner" | "store" | "authority" | "ledger" | "hooks" | "legacyRecipients"
    >,
    private readonly scope: Pick<
      RefoundingScope,
      "view" | "material" | "assertActive" | "wait" | "watchControl" | "waitHydrated"
    >,
    private readonly planner: RefoundingPlanner,
    private readonly publisher: RefoundingPublisher,
  ) {}

  private get view(): RefoundingView {
    return this.scope.view;
  }

  private get material(): JoinMaterial {
    return this.scope.material;
  }

  private assertActive(): void {
    this.scope.assertActive();
  }

  private wait<T>(value: Promise<T>, signal?: AbortSignal): Promise<T> {
    return this.scope.wait(value, signal);
  }

  private watchControl(proof: RefoundingProof): Promise<void> {
    return this.scope.watchControl(proof);
  }

  private waitHydrated(proof: RefoundingProof): Promise<void> {
    return this.scope.waitHydrated(proof);
  }

  /** CORD-06 §3: reissue authenticated branch-only secrets on the winning chain, not the losing base artifacts. */
  async recover(record: PendingRefoundingRecord, proof: RefoundingProof): Promise<RefoundingResult> {
    const { actor, signer, rekeySigner, store, authority, ledger, hooks } = this.options;
    const publisher = this.publisher;
    let pending = record;
    let authenticatedWinner = false;
    let fingerprint = stateIdentity(this.view.state);
    let material = canonicalJson(this.material);
    const bundled = pending.plan.channelRekeyWraps.length > 0;
    const assertCurrent = () => {
      this.assertActive();
      proof.assertCurrent();
      const { keys, state } = this.view;
      if (
        canonicalJson(keys.material) !== material || stateIdentity(state) !== fingerprint ||
        !refoundAuthority(state)(actor) ||
        (bundled && !channelRotationAuthority(state)(actor)) ||
        (pending.preparation?.excluded ?? []).some((target) =>
          !refoundAuthority(state, PERM.BAN, target)(actor) ||
          (bundled && !channelRotationAuthority(state, target)(actor))
        )
      ) throw new Error("losing refounding recovery changed; operation blocked");
    };
    const refresh = () => {
      const view = this.view;
      fingerprint = stateIdentity(view.state);
      material = canonicalJson(view.keys.material);
      assertCurrent();
    };
    const revalidateWinner = async () => {
      this.assertActive();
      await this.wait(proof.revalidateControl(), proof.signal);
      await this.wait(proof.revalidateWinner(), proof.signal);
      assertCurrent();
    };
    try {
      assertCurrent();
      await this.watchControl(proof);
      await this.waitHydrated(proof);
      assertCurrent();
      // Reopen the actual signed winning evidence at the parent's continuity point. Epoch/root alone is not proof.
      const priorMaterial = acceptedPredecessor(this.material);
      const signedPrior = acceptedPredecessor(pending.plan.next.material);
      if (
        !priorMaterial || !signedPrior || priorMaterial.root_epoch !== pending.priorEpoch ||
        !sameCoordinate(priorMaterial, signedPrior) || priorMaterial.control_root !== signedPrior.control_root
      ) throw new Error("losing refounding winner continuity unavailable");
      const { state } = this.view;
      // This is a fresh authentication of the installed winner, not an epoch walk. A retained
      // sibling (even one previously authenticated) must not stand in for its missing wire.
      const priorKeys = deriveConcordKeys({ ...priorMaterial, held_roots: [] }, state.channels);
      const events = await this.wait(proof.winner(priorKeys, record.plan.rekeyKey.pk), proof.signal);
      assertCurrent();
      const proofSigner: ISigner = {
        getPublicKey: () => rekeySigner.getPublicKey(),
        signEvent: (event) => rekeySigner.signEvent(event),
        nip44: rekeySigner.nip44 && {
          encrypt: (pk, content) => rekeySigner.nip44!.encrypt(pk, content),
          decrypt: async (pk, content) => {
            assertCurrent();
            const result = await this.wait(rekeySigner.nip44!.decrypt(pk, content), proof.signal);
            assertCurrent();
            return result;
          },
        },
      };
      const winner = await this.wait(
        readRekey(
          priorKeys,
          events,
          refoundAuthority(state),
          actor,
          proofSigner,
          state.channels,
          refoundAuthority(state, PERM.BAN, actor),
          vacVerifier(state, PERM.BAN),
          undefined,
          state,
        ),
        proof.signal,
      );
      await revalidateWinner();
      if (
        winner.kind !== "adopt" || !sameCoordinate(winner.next.material, this.material) ||
        winner.next.material.control_root !== this.material.control_root ||
        (this.material.refounder !== undefined && winner.next.material.refounder !== this.material.refounder)
      ) {
        throw new Error("losing refounding winner not authenticated");
      }
      authenticatedWinner = true;
      const losing = pending.plan.next.material;
      if (
        !this.material.held_roots?.some((h) =>
          h.epoch === losing.root_epoch && h.key === losing.community_root &&
          h.control_pk === losing.control_pk && h.control_root === losing.control_root
        )
      ) {
        const { keys, state } = this.view;
        const initial = keys.material;
        const next = deriveConcordKeys(
          {
            ...initial,
            held_roots: [...initial.held_roots ?? [], {
              epoch: losing.root_epoch,
              key: losing.community_root,
              ...(losing.control_pk !== undefined ? { control_pk: losing.control_pk } : {}),
              ...(losing.control_root !== undefined ? { control_root: losing.control_root } : {}),
              ...(losing.prev_root !== undefined ? { prev_root: losing.prev_root } : {}),
              ...(losing.refounder !== undefined ? { refounder: losing.refounder } : {}),
            }],
          },
          state.channels,
          keys,
        );
        await revalidateWinner();
        if (!await ledger.propose({ kind: "retain-losing-root", next, initial, assertCurrent })) {
          throw new Error("losing history commit superseded");
        }
        refresh();
      }
      const protocol = pending.protocolRelays ?? publisher.protocolRelays();
      const grouped = groupRotations(pending.plan.channelRekeyWraps.map((wrap) => {
        const key = pending.plan.channelRekeyKeys.find((key) => key.pk === wrap.pubkey);
        const decoded = key && decodeReceivedWrap(wrap, { type: "rekey", convKey: key.convKey });
        const parsed = decoded && parseRekeyResult(decoded);
        if (!parsed || parsed.kind !== "parsed") throw new Error("invalid losing channel operation");
        return parsed.value;
      }));
      const allCoverage = () => {
        const children = pending.channelRepairs ?? [];
        return retainedCoverage(
          children.flatMap(({ evidence }) => evidence),
          children.flatMap(({ wraps }) => artifacts("channel-rekey", wraps)),
          protocol,
        );
      };
      const needsCommon = !allCoverage().accepted || grouped.length !== pending.channelRepairs?.length;
      for (const set of grouped) {
        assertCurrent();
        const blob = findBlob(set, rekeyLocator(actor, actor, set.scopeIdHex, set.newEpoch));
        if (!blob) throw new Error("losing channel secret unavailable");
        const text = await this.wait(signer.nip44!.decrypt(actor, blob.wrapped), proof.signal);
        assertCurrent();
        const secret = decodeWrappedKey(base64ToBytes(text), hexToBytes(set.scopeIdHex), set.newEpoch);
        const held = this.material.channels.find((channel) => channel.id === set.scopeIdHex);
        if (!held) throw new Error("losing channel predecessor unavailable");
        let repair = pending.channelRepairs?.find((child) => child.next.id === held.id);
        if (!repair && held.key === bytesToHex(secret) && held.epoch === Number(set.newEpoch)) continue;
        if (
          repair && (!sameCoordinate(repair.winner, this.material) ||
            repair.winner.control_root !== this.material.control_root)
        ) throw new Error("channel repair winner changed");
        if (!repair) {
          const preparation = pending.preparation;
          if (!preparation) throw new Error("losing channel membership unavailable");
          const request = JSON.parse(preparation.request) as { channels: Array<[string, string[]]> };
          const membership = request.channels.find(([id]) => id === held.id)?.[1];
          if (!membership) throw new Error("losing channel membership unavailable");
          const recipients = [...new Set([actor, ...membership])].filter((pk) => !preparation.excluded.includes(pk));
          const vac = await this.wait(authority.vacFor(actor), proof.signal);
          assertCurrent();
          if (!channelRotationVac(this.view.state)(actor, vac)) {
            throw new Error("losing channel recovery authority unavailable");
          }
          const plan = await this.wait(
            buildChannelRekey(this.material, held, signer, {
              self: actor,
              recipients,
              vac,
              newKey: secret,
              assertCurrent,
            }),
            proof.signal,
          );
          assertCurrent();
          repair = {
            winner: structuredClone(this.material),
            predecessor: held,
            next: plan.next,
            rekeyKey: plan.rekeyKey,
            wraps: plan.rekeyWraps,
            evidence: [],
            stage: "prepared",
          };
          pending = {
            ...pending,
            blocked: undefined,
            protocolRelays: protocol,
            channelRepairs: [...pending.channelRepairs ?? [], repair],
          };
          await revalidateWinner();
          await store.save(pending, assertCurrent);
        }
        const savedRepair = repair;
        const saveChild = async (next: typeof savedRepair) => {
          pending = {
            ...pending,
            channelRepairs: pending.channelRepairs!.map((child) => child.next.id === held.id ? next : child),
          };
          await store.save(pending, assertCurrent);
        };
        const wraps = artifacts("channel-rekey", repair.wraps);
        if (!retainedCoverage(repair.evidence, wraps, protocol).accepted || needsCommon) {
          assertCurrent();
          // Replay the signed child's original Grant; never refresh the citation by re-signing.
          const citations = repair.wraps.map((wrap) => this.planner.rekeyCitation(wrap, savedRepair.rekeyKey));
          const assertRepair = () => {
            assertCurrent();
            if (citations.some((vac) => !channelRotationVac(this.view.state)(actor, vac))) {
              throw new Error("channel repair citation no longer current");
            }
          };
          await revalidateWinner();
          assertRepair();
          publisher.register([repair.rekeyKey]);
          const attempt = await publisher.publish(
            wraps,
            publisher.transportRelays(),
            protocol,
            assertRepair,
            proof.signal,
            revalidateWinner,
          );
          assertRepair();
          repair = { ...repair, evidence: mergeEvidence(repair.evidence, attempt.evidence) };
          await saveChild(repair);
          if (!retainedCoverage(repair.evidence, wraps, protocol).accepted) {
            throw new RefoundingPublicationError(pending.rotationId, repair.evidence);
          }
        }
        if (repair.stage === "prepared") await saveChild({ ...repair, stage: "confirmed" });
      }
      const common = allCoverage();
      if (pending.channelRepairs?.length && !common.accepted) {
        throw new RefoundingPublicationError(
          pending.rotationId,
          pending.channelRepairs.flatMap((child) => child.evidence),
        );
      }
      // Commit the entire repair set at one material barrier after proving a single common majority.
      const { keys, state: viewState } = this.view;
      const initial = keys.material;
      const channels = initial.channels.map((channel) => {
        const child = pending.channelRepairs?.find((child) => child.next.id === channel.id);
        if (!child || canonicalJson(channel) === canonicalJson(child.next)) return channel;
        if (canonicalJson(channel) !== canonicalJson(child.predecessor)) {
          throw new Error("channel repair predecessor changed");
        }
        return child.next;
      });
      if (canonicalJson(channels) !== canonicalJson(initial.channels)) {
        await publisher.assertActor(assertCurrent, proof.signal);
        const next = deriveConcordKeys({ ...initial, channels }, viewState.channels, keys);
        await revalidateWinner();
        if (!await ledger.propose({ kind: "repair-channels", next, initial, assertCurrent })) {
          throw new Error("channel repair commit superseded");
        }
        refresh();
      }
      pending = {
        ...pending,
        channelRepairs: pending.channelRepairs?.map((child) => ({ ...child, stage: "adopted" })),
      };
      await revalidateWinner();
      await store.save(pending, assertCurrent);
      assertCurrent();
      for (const child of pending.channelRepairs ?? []) {
        for (const wrap of child.wraps) hooks.ingestRepair(child.next.id, wrap);
      }
      if (this.options.legacyRecipients && !this.view.state.everyone && pending.preparation) {
        const request = JSON.parse(pending.preparation.request) as { channels: Array<[string, string[]]> };
        for (const child of pending.channelRepairs ?? []) {
          const members = request.channels.find(([id]) => id === child.next.id)?.[1];
          if (members) {
            await this.options.legacyRecipients.record(
              [child.next],
              members.filter((member) => !pending.preparation!.excluded.includes(member)),
              assertCurrent,
            );
          }
        }
      }
      await store.archive(pending, assertCurrent);
      await revalidateWinner();
      await store.remove();
      return {
        rotationId: pending.rotationId,
        epoch: initial.root_epoch,
        warnings: [],
        evidence: pending.channelRepairs?.flatMap((child) => child.evidence) ?? [],
        commonRelays: common.commonRelays,
        unrekeyedMembers: pending.unrekeyedMembers ?? [],
      };
    } catch (error) {
      if (authenticatedWinner && !proof.signal.aborted && !(error instanceof RefoundingPublicationError)) {
        await store.save({ ...pending, blocked: "stale-preparation" });
      }
      throw error;
    }
  }
}
