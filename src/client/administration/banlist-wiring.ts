// CORD-04 §§4, 6: the per-community Banlist writer and re-heal, using exact Control evidence.

import type { ISigner } from "applesauce-signers";
import { map } from "rxjs";

import { assertBaseRotationSupported } from "../../helpers/keys.ts";
import { type ConcordSyncPhase, type DecodedEvent, PERM } from "../../types.ts";
import type { ControlAdministration } from "./admin.ts";
import type { ControlEditionWriter } from "./edition-writer.ts";
import type { RefoundingInitiator } from "./refounding-initiator.ts";
import type { Authority } from "../state/authority.ts";
import { controlRecords } from "../state/authority-evidence.ts";
import { controlPairScope } from "../sync/historical.ts";
import { BanlistReHealer } from "./banlist-reheal.ts";
import { BanlistWriter, type BanMembersOptions, type BanMembersResult } from "./banlist.ts";
import type { ConcordDiagnostic } from "../runtime/diagnostics.ts";
import type { DutyScope } from "../runtime/lifecycle.ts";
import { type ValueStream, valueStream } from "../runtime/value-stream.ts";
import type { PendingRefoundingStore } from "./pending-refounding-store.ts";
import type { RefoundingActivity } from "./refounding-activity.ts";

/** Root-scoped Control history and proof of exact current-source admission. */
export interface BanlistControlEvidence {
  retained(): Iterable<DecodedEvent>;
  current(record: DecodedEvent): boolean;
}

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
  diagnostics: { report(diagnostic: ConcordDiagnostic): void };
}

/** The Banlist writer wired to one community. */
export class CommunityBanlist {
  /** The serial, rate-limited writer; also holds the session intent ledger. */
  readonly writer: BanlistWriter;
  private readonly reHealer: BanlistReHealer;

  constructor(host: CommunityBanlistOptions) {
    const { authority, phase, duties, editions, evidence, refoundingActivity } = host;
    const state = () => authority.current.state;
    const epoch = () => authority.current.material.root_epoch;
    this.writer = new BanlistWriter({
      self: editions.pubkey,
      state,
      epoch,
      now: () => duties.clock.now(),
      retained: () => evidence.retained(),
      current: (record) => evidence.current(record),
      diagnostics: host.diagnostics,
      latestEdition: (eid) => editions.latestEdition(eid),
      publishEdition: (vsk, eid, content, required, guard) =>
        editions.publishEdition(vsk, eid, content, required, guard),
      stripRoles: (member) => host.roles.grantRoles(member, []),
      assertRefoundReady: () => {
        host.assertActive();
        assertBaseRotationSupported(authority.current.material);
        if (!host.signer.nip44) throw new Error("this signer can't rotate keys (NIP-44 unsupported)");
      },
      pendingRefoundRecipients: async () => {
        const stored = await host.pending.load();
        if (!stored) return undefined;
        // CORD-06 §3: refound() refuses a blocked record, one from another epoch and one whose preparation changed.
        if (await host.refounding.refusal(stored)) return "blocked";
        // An already-installed successor cannot sever a new target's access, even when the earlier signed
        // keep list omitted them. Require explicit completion/cleanup before publishing a new ban.
        if (stored.plan.newEpoch === epoch()) return "unknown";
        return stored.preparation?.recipients.map((recipient) => recipient.pubkey.toLowerCase()) ?? "unknown";
      },
      refound: (options) => refoundingActivity.run(() => host.refounding.refound(options)),
    });
    this.reHealer = new BanlistReHealer({
      duties: () => duties,
      diagnostics: host.diagnostics,
      self: editions.pubkey,
      // Every projection revision, including a key-only one, re-plans: the epoch can change without a fold.
      state: valueStream(state, authority.view$.pipe(map(({ state }) => state))),
      phase,
      epoch,
      canWrite: () =>
        !duties.disposed && authority.controlEvidenceReady &&
        !!authority.current.baseKeys.control.signing && editions.canDo(PERM.BAN),
      refounding: refoundingActivity.busy$,
      retained: () => evidence.retained(),
      current: (record) => evidence.current(record),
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
  ban(member: string): Promise<void> {
    return this.writer.ban(member);
  }

  /** Lift a ban. */
  unban(member: string): Promise<void> {
    return this.writer.unban(member);
  }
}
