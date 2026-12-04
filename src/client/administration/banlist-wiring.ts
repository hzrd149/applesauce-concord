// CORD-04 §§4, 6: the per-community Banlist writer and re-heal, using exact Control evidence.

import type { ISigner } from "applesauce-signers";
import { map } from "rxjs";

import { assertBaseRotationSupported, controlPairScope, deriveConcordKeys } from "../../helpers/keys.ts";
import { type ConcordSyncPhase, PERM } from "../../types.ts";
import type { ControlAdministration } from "./admin.ts";
import type { ControlEditionWriter } from "./edition-writer.ts";
import type { RefoundingInitiator } from "./refounding-initiator.ts";
import type { Authority } from "../state/authority.ts";
import { controlRecords } from "../state/authority-evidence.ts";
import { BanlistReHealer, type BanlistReHealStatus } from "./banlist-reheal.ts";
import {
  type BanlistContext,
  type BanlistControlEvidence,
  BanlistWriter,
  type BanMembersOptions,
  type BanMembersResult,
} from "./banlist.ts";
import type { DutyScope } from "../runtime/lifecycle.ts";
import { type ValueStream, valueStream } from "../runtime/value-stream.ts";
import type { PendingRefoundingStore } from "./pending-refounding-store.ts";
import type { RefoundingActivity } from "./refounding-activity.ts";
import { refoundingRecipients, resumedRequest } from "./refounding-pending.ts";
import { RefoundingPlanner } from "./refounding-planner.ts";

/** Query only the accepted Control lineage, never the losing or archive-only candidate. */
export function banlistControlEvidence(
  authority: Pick<Authority, "current" | "controlRows">,
): BanlistControlEvidence {
  return {
    retained: () => controlRecords(authority.controlRows, authority.current.material),
    current: (record) => {
      const view = authority.current;
      const root = controlPairScope(view.material);
      return authority.controlRows.some((row) =>
        row.wrapId === record.wrapId &&
        row.sources.some((source) => source.rootId === root && source.controlAddress === view.baseKeys.control.pk)
      );
    },
  };
}

interface CommunityBanlistOptions {
  legacyRecipients?: import("../storage/key-value/legacy-channel-recipients.ts").LegacyChannelRecipients;
  authority: Pick<Authority, "current" | "view$" | "controlEvidenceReady">;
  /** The community's authority-gated sync phase. */
  phase: ValueStream<ConcordSyncPhase>;
  duties: DutyScope;
  evidence: BanlistControlEvidence;
  editions: Pick<ControlEditionWriter, "pubkey" | "canDo" | "latestEdition" | "publishEdition">;
  /** Strips a banned member's roles through the Grant operation. */
  roles: Pick<ControlAdministration, "grantRoles">;
  signer: ISigner;
  assertActive(): void;
  pending: Pick<PendingRefoundingStore, "load">;
  refounding: Pick<RefoundingInitiator, "refound" | "refusal">;
  refoundingActivity: RefoundingActivity;
}

/** The Banlist writer wired to one community. */
export class CommunityBanlist {
  /** The serial, rate-limited writer; also holds the session intent ledger. */
  readonly writer: BanlistWriter;
  private readonly reHealer: BanlistReHealer;
  /** Current background Banlist re-heal failure, separate from explicit ban/unban actions. */
  get status$(): ValueStream<BanlistReHealStatus> {
    return this.reHealer.status$;
  }

  constructor(host: CommunityBanlistOptions) {
    const { authority, phase, duties, editions, evidence, refoundingActivity } = host;
    const epoch = () => authority.current.material.root_epoch;
    const context: BanlistContext = {
      self: editions.pubkey,
      // Every projection revision, including a key-only one, re-plans: the epoch can change without a fold.
      state: valueStream(() => authority.current.state, authority.view$.pipe(map(({ state }) => state))),
      epoch,
      evidence,
    };
    this.writer = new BanlistWriter(context, {
      now: () => duties.clock.now(),
      latestEdition: (eid) => editions.latestEdition(eid),
      publishEdition: (vsk, eid, content, required, guard, options) =>
        editions.publishEdition(vsk, eid, content, required, guard, options),
      stripRoles: (member, options) => host.roles.grantRoles(member, [], options),
      assertRefoundReady: async (exclude) => {
        await host.legacyRecipients?.load();
        host.assertActive();
        assertBaseRotationSupported(authority.current.material);
        if (!host.signer.nip44) throw new Error("this signer can't rotate keys (NIP-44 unsupported)");
        const { state, material } = authority.current;
        const planner = new RefoundingPlanner(editions.pubkey, (channel) => host.legacyRecipients?.get(channel) ?? []);
        const request = {
          keep: [...state.members].filter((member) => !exclude.includes(member)),
          exclude: [...exclude],
          sever: true,
        };
        const recipients = refoundingRecipients(editions.pubkey, request);
        const bundled = planner.bundleChannelRekeys(
          { state, keys: deriveConcordKeys(material, state.channels) },
          request,
          recipients,
        );
        planner.intent(state, bundled, recipients);
      },
      pendingRefoundRecipients: async () => {
        const stored = await host.pending.load();
        if (!stored) return undefined;
        // CORD-06 §3: refound() refuses a blocked record, one from another epoch and one whose preparation changed.
        if (await host.refounding.refusal(stored)) return "blocked";
        if (!resumedRequest(stored)?.sever) return "unknown";
        // An already-installed successor cannot sever a new target's access, even when the earlier signed
        // keep list omitted them. Require explicit completion/cleanup before publishing a new ban.
        if (stored.plan.newEpoch === epoch()) return "unknown";
        return stored.preparation?.recipients.map((recipient) => recipient.pubkey.toLowerCase()) ?? "unknown";
      },
      refound: (options, write) => refoundingActivity.run(() => host.refounding.refound(options, write)),
    });
    this.reHealer = new BanlistReHealer(context, {
      duties,
      phase,
      canWrite: () =>
        !duties.disposed && authority.controlEvidenceReady &&
        !!authority.current.baseKeys.control.signing && editions.canDo(PERM.BAN),
      refounding: refoundingActivity.busy$,
      writer: this.writer,
    });
  }

  /** Stop the re-healer. */
  dispose(): void {
    this.reHealer.dispose();
  }

  /** Calls {@link dispose} so `using` declarations release this at scope exit. */
  [Symbol.dispose](): void {
    this.dispose();
  }

  /** Ban several members in one Banlist edition. */
  banMembers(members: string[], options?: BanMembersOptions): Promise<BanMembersResult> {
    return this.writer.banMembers(members, options);
  }

  /** Ban one member. */
  ban(member: string, options?: import("../runtime/write-operation.ts").ConcordWriteOptions): Promise<void> {
    return this.writer.ban(member, options);
  }

  /** Lift a ban. */
  unban(member: string, options?: import("../runtime/write-operation.ts").ConcordWriteOptions): Promise<void> {
    return this.writer.unban(member, options);
  }
}
