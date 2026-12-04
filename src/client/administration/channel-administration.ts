import type { NostrEvent } from "applesauce-core/helpers/event";
import type { ISigner } from "applesauce-signers";
import { hexToBytes } from "@noble/hashes/utils.js";
import { filter, firstValueFrom, type Observable, takeUntil, timeout } from "rxjs";
import { sealChannelMetadataV2 } from "../../helpers/channel-metadata-v2.ts";
import { canonicalJson } from "../../helpers/community-list.ts";
import { channelRekeyGroupKey } from "../../helpers/crypto.ts";
import { buildChannelRekey, type PlaneInfo, privateHistoryPlanes } from "../../helpers/keys.ts";
import {
  channelRotationAuthority,
  channelRotationVac,
  communityChannelPermissions,
  refoundAuthority,
  vacVerifier,
} from "../../helpers/permissions.ts";
import { groupRotations, type ParsedRekey, parseRekeyResult } from "../../helpers/rekey.ts";
import { type ChannelKey, type CommunityState, type JoinMaterial, PERM, VSK } from "../../types.ts";
import { requirePublishAck } from "../runtime/required-publish.ts";
import { type ActionAuthority, sameActionCoordinate } from "../runtime/community-runtime.ts";
import type { StreamSigners } from "../runtime/auth.ts";
import type { MaterialLedger } from "../runtime/material-ledger.ts";
import type { Publisher } from "../runtime/publisher.ts";
import { explicitAncestors } from "../sync/historical.ts";
import { syncAuthorBatch, type SyncBatch } from "../sync/sync-batch.ts";
import type { SyncRead } from "../sync/context.ts";
import { type ConcordWriteOptions, WriteOperation } from "../runtime/write-operation.ts";

interface ConversionEvidence {
  evidenceRecoveryKey?: string;
  persistEvidence(): Promise<void>;
  install(): void;
}

interface ChannelAdministrationOptions<S> {
  actor: string;
  signer: ISigner;
  signers: Pick<StreamSigners, "register">;
  ledger: Pick<MaterialLedger<S>, "current" | "committed$">;
  authority: ActionAuthority;
  editions: {
    vacFor(actor: string): Promise<[string, string, string] | undefined>;
    publishEdition(
      vsk: number,
      eid: string,
      content: string,
      required: boolean | string,
      guard: { expectedHead: string; check(): void },
      options?: ConcordWriteOptions,
    ): Promise<void>;
  };
  publisher: Pick<Publisher, "sendUnchanged">;
  transport(): string[];
  disposed$: Observable<unknown>;
  channelKeys: {
    assertPrivateWrite(id: string): void;
    /** Admit the published rekey to the channel engine, or persist through its key ledger if not running. */
    adoptRotation(key: ChannelKey, wraps: NostrEvent[], check: () => void): Promise<void>;
    prepareConversionEvidence?(material: JoinMaterial, key: ChannelKey): ConversionEvidence | undefined;
  };
  /** Apply a private key delta through the ledger with the corresponding derived-plane install hook. */
  proposeMaterial(
    initial: JoinMaterial,
    reconcile: (held: JoinMaterial) => JoinMaterial | undefined,
    proof: {
      validate(held: JoinMaterial): boolean;
      persistEvidence?: () => Promise<void>;
      evidenceRecoveryKey?: string;
      install?: () => void;
    },
  ): Promise<boolean>;
  /** The held community sync transport. */
  syncTransport: SyncRead;
  authorityMaterial(): JoinMaterial;
}

/** Owns channel privacy editions and channel-scoped key rotation. */
export class ChannelAdministration<S = never> {
  readonly #o: ChannelAdministrationOptions<S>;
  constructor(options: ChannelAdministrationOptions<S>) {
    this.#o = options;
  }

  /** CORD-03 §2: convert a Roles v2 channel, leaving prior capabilities readable only where already held. */
  async setChannelPrivacy(channelId: string, makePrivate: boolean, options?: ConcordWriteOptions): Promise<void> {
    const operation = WriteOperation.from(options);
    operation.check();
    const { actor, authority, ledger, editions, channelKeys } = this.#o;
    await operation.wait(authority.ready());
    authority.assertEffect();
    const initial = ledger.current.material;
    const state = authority.current();
    const current = state.channels.find((channel) => channel.channel_id === channelId);
    const head = state.controlVerification?.heads.get(channelId);
    if (!state.everyone || !current || !head || !refoundAuthority(state, PERM.MANAGE_CHANNELS)(actor)) {
      throw new Error("cannot change channel privacy without current channel management");
    }
    if (current.private === makePrivate) return;
    if (current.private && current.metadataReadable !== true) {
      throw new Error("cannot convert private metadata that was not opened");
    }
    const {
      channel_id: _id,
      private: _private,
      deleted: _deleted,
      sealedEpoch: _epoch,
      metadataReadable: _readable,
      creator: _creator,
      public_until: _publicUntil,
      prev: _prev,
      ...details
    } = current;
    const checkCoordinate = () => {
      operation.check();
      authority.assertEffect();
      if (
        !sameActionCoordinate(initial, ledger.current.material) ||
        !authority.current().everyone || !refoundAuthority(authority.current(), PERM.MANAGE_CHANNELS)(actor)
      ) throw new Error("channel privacy changed during conversion");
    };
    const guard = { expectedHead: head.hash, check: checkCoordinate };
    if (!makePrivate) {
      // Both local and remote readers retain private-era read material only after
      // folding the verified public edition. Do not erase private partitions here.
      await editions.publishEdition(
        VSK.CHANNEL,
        channelId,
        JSON.stringify({ ...details, private: false }),
        true,
        guard,
        operation,
      );
      return;
    }
    const known = initial.channels.find((held) => held.id === channelId);
    const knownKey = canonicalJson(known);
    const vac = await operation.wait(editions.vacFor(actor));
    const recipients: string[] = [];
    const projectPrivacy = (latest: CommunityState): CommunityState => ({
      ...latest,
      channels: latest.channels.map((channel) =>
        channel.channel_id === channelId ? { ...channel, private: true, creator: actor } : channel
      ),
    });
    const checkRecipients = () => {
      checkCoordinate();
      const latest = authority.current();
      const projected = projectPrivacy(latest);
      if (
        !vacVerifier(latest, PERM.MANAGE_CHANNELS)(actor, vac) ||
        recipients.some((member) =>
          (member !== actor && member !== initial.owner && !latest.members.has(member)) ||
          ((communityChannelPermissions(projected, channelId, member) ?? 0n) & PERM.VIEW_CHANNEL) === 0n
        )
      ) throw new Error("channel privacy changed during conversion");
    };
    const check = () => {
      checkRecipients();
      if (
        authority.current().controlVerification?.heads.get(channelId)?.hash !== head.hash ||
        canonicalJson(ledger.current.material.channels.find(({ id }) => id === channelId)) !== knownKey
      ) throw new Error("channel privacy changed during conversion");
    };
    check();
    let from = known?.epoch ?? 0;
    for (const plane of privateHistoryPlanes(initial).values()) {
      if (plane.channelId === channelId && plane.epoch !== undefined) from = Math.max(from, plane.epoch);
    }
    const epoch = await operation.wait(this.#latestPrivateEpoch(channelId, from, check));
    const now = Date.now();
    const latest = authority.current();
    const projected = projectPrivacy(latest);
    for (const member of new Set([initial.owner, actor, ...latest.members])) {
      if (((communityChannelPermissions(projected, channelId, member) ?? 0n) & PERM.VIEW_CHANNEL) !== 0n) {
        recipients.push(member);
      }
    }
    if (!recipients.includes(actor) || !recipients.includes(initial.owner)) {
      throw new Error("private conversion has no authorized owner or creator");
    }
    const plan = await operation.wait(buildChannelRekey(
      initial,
      {
        id: channelId,
        epoch,
        key: initial.community_root,
        name: current.name,
      },
      this.#o.signer,
      { recipients, self: actor, vac, assertCurrent: check },
    ));
    check();
    this.#o.signers.register([plan.rekeyKey]);
    for (const wrap of plan.rekeyWraps) {
      requirePublishAck(
        "private channel conversion",
        await this.#o.publisher.sendUnchanged(this.#o.transport(), wrap, check, undefined, operation),
      );
    }
    // The synthetic predecessor is the public continuity commitment, not private history.
    const next = { ...plan.next, held: known ? [known, ...known.held ?? []] : undefined };
    const evidence = channelKeys.prepareConversionEvidence?.(initial, next);
    operation.commit();
    if (
      !await this.#o.proposeMaterial(initial, (held) => ({
        ...held,
        channels: [...held.channels.filter(({ id }) => id !== channelId), next],
      }), {
        validate: (held) => {
          check();
          return canonicalJson(held.channels.find(({ id }) => id === channelId)) === knownKey;
        },
        persistEvidence: evidence?.persistEvidence,
        evidenceRecoveryKey: evidence?.evidenceRecoveryKey,
        install: evidence?.install,
      })
    ) throw new Error("private conversion superseded");
    const content = sealChannelMetadataV2({
      channel: channelId,
      epoch: next.epoch,
      key: hexToBytes(next.key),
      prevHash: head.hash,
      fields: { ...details, creator: actor, public_until: now },
    });
    await editions.publishEdition(VSK.CHANNEL, channelId, content, "private channel metadata", {
      ...guard,
      check: () => {
        checkRecipients();
        const held = ledger.current.material.channels.find(({ id }) => id === channelId);
        if (held?.key !== next.key || held.epoch !== next.epoch) throw new Error("private conversion superseded");
      },
    }, operation);
  }

  /** CORD-06 §2: rotate a private channel; excluded targets require strict rank. */
  async rotateChannel(
    channelId: string,
    opts: { keep: string[]; exclude?: string[]; signal?: AbortSignal },
    options?: ConcordWriteOptions,
  ): Promise<void> {
    const operation = WriteOperation.from(options ?? opts);
    operation.check();
    const { actor, authority, ledger, channelKeys, editions, publisher } = this.#o;
    const keep = [...opts.keep];
    const excluded = new Set(opts.exclude);
    await operation.wait(authority.ready());
    const initial = ledger.current.material;
    const state = authority.current();
    const modern = Boolean(state.everyone);
    const manage = channelRotationAuthority(state);
    const checkCoordinate = () => {
      operation.check();
      authority.assertActive();
      if (modern || authority.current().everyone) authority.assertEffect();
      channelKeys.assertPrivateWrite(channelId);
      if (
        !sameActionCoordinate(initial, ledger.current.material) || modern !== Boolean(authority.current().everyone)
      ) throw new Error("channel rotation was superseded");
    };
    checkCoordinate();
    const channelKey = initial.channels.find(({ id }) => id === channelId);
    if (!channelKey) throw new Error("not a private channel we hold a key for");
    if (!manage(actor)) throw new Error("need channel rotation authority");
    for (const target of excluded) {
      if (!channelRotationAuthority(state, target)(actor)) {
        throw new Error(`cannot exclude ${target} from the channel — you do not outrank them`);
      }
    }
    const recipients = [...new Set([actor, ...keep])].filter((pk) => !excluded.has(pk));
    const eligible = (latest: CommunityState) =>
      !modern ||
      recipients.every((pk) => ((communityChannelPermissions(latest, channelId, pk) ?? 0n) & PERM.VIEW_CHANNEL) !== 0n);
    if (!eligible(state)) throw new Error("channel rotation cannot deliver to an ineligible recipient");
    const vac = await operation.wait(editions.vacFor(actor));
    const checkAuthority = () => {
      checkCoordinate();
      const latest = authority.current();
      if (
        !channelRotationAuthority(latest)(actor) || !channelRotationVac(latest)(actor, vac) ||
        [...excluded].some((member) => !channelRotationAuthority(latest, member)(actor)) ||
        !eligible(latest) ||
        (modern && !latest.channels.some((channel) => channel.channel_id === channelId && channel.private))
      ) throw new Error("channel rotation authority changed");
    };
    const selected = () => ledger.current.material.channels.find(({ id }) => id === channelId);
    const check = () => {
      checkAuthority();
      const held = selected();
      if (held?.key !== channelKey.key || held.epoch !== channelKey.epoch) {
        throw new Error("channel rotation was superseded");
      }
    };
    const plan = await operation.wait(buildChannelRekey(initial, channelKey, this.#o.signer, {
      recipients,
      self: actor,
      vac,
      assertCurrent: check,
    }));
    check();
    this.#o.signers.register([plan.rekeyKey]);
    const relays = this.#o.transport();
    for (const wrap of plan.rekeyWraps) {
      check();
      const published = publisher.sendUnchanged(relays, wrap, check, undefined, operation);
      requirePublishAck("private channel rotation", await published);
    }
    const isSelected = () => {
      const held = selected();
      return held?.key === plan.next.key && held.epoch === plan.newEpoch;
    };
    checkAuthority();
    if (!isSelected()) {
      check();
      await channelKeys.adoptRotation(plan.next, plan.rekeyWraps, check);
    }
    if (!modern || !refoundAuthority(authority.current(), PERM.MANAGE_CHANNELS)(actor)) return;
    await firstValueFrom(
      ledger.committed$.pipe(
        filter(({ material }) => material.channels.some(({ id, epoch }) => id === channelId && epoch >= plan.newEpoch)),
        takeUntil(this.#o.disposed$),
        timeout(5_000),
      ),
      { defaultValue: undefined },
    );
    if (!isSelected()) return;
    checkCoordinate();
    const latest = authority.current();
    const head = latest.controlVerification?.heads.get(channelId);
    const current = latest.channels.find((channel) => channel.channel_id === channelId);
    if (!head || !current?.private || current.metadataReadable !== true) {
      throw new Error("cannot reseal private channel metadata that could not be read");
    }
    const {
      channel_id: _id,
      private: _private,
      deleted: _deleted,
      sealedEpoch: _epoch,
      metadataReadable: _readable,
      ...fields
    } = current;
    await editions.publishEdition(
      VSK.CHANNEL,
      channelId,
      sealChannelMetadataV2({
        channel: channelId,
        epoch: plan.newEpoch,
        key: hexToBytes(plan.next.key),
        prevHash: head.hash,
        fields,
      }),
      false,
      {
        expectedHead: head.hash,
        check: () => {
          checkCoordinate();
          if (!isSelected() || !refoundAuthority(authority.current(), PERM.MANAGE_CHANNELS)(actor)) {
            throw new Error("channel rotation was superseded");
          }
        },
      },
    );
  }

  /**
   * CORD-03 §2: the highest epoch the Channel was ever private at, read from the complete, authorized rotations its
   * rekey addresses hold under every held root (CORD-06 §2-§3).
   *
   * Each probe is streamed: a complete authorized rotation at the probed epoch is one-way evidence and advances the
   * probe as soon as any relay serves it. Only the final absence ("nothing at the next epoch") is a proof barrier, as
   * CORD-03 §2 numbers the new era from it. That barrier waits for every relay read to settle under the loader's own
   * per-relay progress timeout, and needs at least one relay to have completed (the batch refuses an all-failed read);
   * a relay that errored, timed out or was skipped as unhealthy is logged by the batch, not treated as proof.
   *
   * Remaining risk: an earlier era held only by a relay that was unreachable, or that completed without serving that
   * rotation (stale), is missed, and the new era collides with it at the same epoch; readers then rely on CORD-06 §3
   * same-epoch convergence to settle on one rotation.
   */
  async #latestPrivateEpoch(channelId: string, from: number, check: () => void): Promise<number> {
    const material = this.#o.authorityMaterial();
    const roots = [material, ...explicitAncestors(material)];
    let highest = from;
    for (let attempts = 0; attempts < 256; attempts++) {
      const epoch = highest + 1;
      const keys = roots.map((root) =>
        channelRekeyGroupKey(hexToBytes(root.community_root), hexToBytes(channelId), epoch)
      );
      const planes = new Map(keys.map((key): [string, PlaneInfo] => [
        key.pk,
        { type: "channel-bootstrap", convKey: key.convKey, channelId, epoch },
      ]));
      this.#o.signers.register(keys);
      const parse = (wire: NostrEvent, decode: SyncBatch["decode"]): ParsedRekey[] => {
        const info = planes.get(wire.pubkey);
        const decoded = info && decode(wire, info);
        const result = decoded && parseRekeyResult(decoded);
        return result?.kind === "parsed" && result.value.scopeIdHex === channelId &&
            result.value.newEpoch === BigInt(epoch) && result.value.prevEpoch === BigInt(epoch - 1)
          ? [result.value]
          : [];
      };
      const rotated = (parsed: ParsedRekey[]) =>
        groupRotations(parsed).some((rotation) =>
          rotation.complete && channelRotationVac(this.#o.authority.current())(rotation.rotator, rotation.vac)
        );
      const arrivals: ParsedRekey[] = [];
      let stopped = false;
      const batch = await syncAuthorBatch(
        this.#o.syncTransport,
        [...planes.keys()],
        planes,
        epoch,
        { until: (wire, decode) => (arrivals.push(...parse(wire, decode)), stopped = rotated(arrivals)) },
      );
      check();
      if (!rotated(batch.events.flatMap((wire) => parse(wire, batch.decode)))) {
        // The read stopped on a rotation authority no longer accepts: the early stop is not an absence read.
        if (stopped) throw new Error("channel authority changed during private conversion");
        // Absence numbers the new era, so it stands only on a read some relay actually completed.
        if (!batch.completedRelays) throw new Error("private channel rotation history could not be read");
        return highest;
      }
      highest = epoch;
    }
    throw new Error("private channel rotation discovery requires more history");
  }
}
