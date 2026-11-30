import type { EventTemplate } from "applesauce-core/helpers/event";
import { hexToBytes } from "@noble/hashes/utils.js";
import { channelAccessGroupKey, writerGroupKey } from "../../../helpers/crypto.ts";
import { deriveChannelKeys } from "../../../helpers/keys.ts";
import type { StreamSigners } from "../../runtime/auth.ts";
import type { SyncSigners } from "../../sync/context.ts";
import type { ChannelAccessPlane } from "../access-delivery.ts";
import type { PrivateChannelWriterChat } from "../private-channel.ts";
import {
  channelKindMoves,
  routeChannelChat,
  type RoutedChannelChat,
  writerPostingAllowed,
} from "../../../helpers/channel-chat.ts";
import type { PrivateRekeyLedger } from "./rekey-ledger.ts";
import type { PrivateChannelScope } from "./scope.ts";
import type { PrivateChannelState } from "./state.ts";
import type { PrivateSyncReads } from "./sync-workers.ts";

/** The access plane a writer-policy channel receives deliveries on, with its group key. */
export interface PrivateAccessPlane {
  readonly plane: ChannelAccessPlane;
  readonly key: ReturnType<typeof channelAccessGroupKey>;
}

/** What {@link PrivateWriterCapability} judges and signs with. */
export interface PrivateWriterCapabilityOptions
  extends Pick<PrivateChannelScope, "channelId" | "pubkey" | "authority" | "signers"> {
  /** Roles v2 restricted Chat policy; absent for a plain channel. */
  readonly writerChat?: Pick<PrivateChannelWriterChat, "policy" | "postingMaterial" | "receiveDelivery">;
  /** Rekey authority material: the root writer and access planes key on. */
  readonly ledger: Pick<PrivateRekeyLedger, "material">;
  /** The engine's lifecycle flags. */
  readonly state: Readonly<
    Pick<PrivateChannelState, "disposed" | "historical" | "removalPending" | "leaseOpen" | "readable">
  >;
  /** The plane a sync author currently opens under, so a pending revoke still answers rekey AUTH. */
  readonly reads: Pick<PrivateSyncReads, "plane">;
}

/**
 * The transient writer and access capabilities one private channel may use right now: the access plane, the active
 * writer's AUTH key, sync signers that answer AUTH with them, and Chat draft routing. Holds no state.
 */
export class PrivateWriterCapability {
  private readonly channelId: string;
  private readonly options: PrivateWriterCapabilityOptions;

  /** @param options What the capabilities are judged against and signed with. */
  constructor(options: PrivateWriterCapabilityOptions) {
    this.channelId = options.channelId;
    this.options = options;
  }

  /** The access plane, while this live channel has writer policy and receives deliveries itself. */
  accessPlane(): PrivateAccessPlane | undefined {
    const { state, writerChat, ledger } = this.options;
    if (state.historical || state.disposed || state.removalPending) return;
    if (!writerChat?.receiveDelivery || !writerChat.policy()) return;
    const material = ledger.material();
    const plane = {
      channelId: this.channelId,
      root: hexToBytes(material.community_root),
      rootEpoch: material.root_epoch,
    };
    return { plane, key: channelAccessGroupKey(plane.root, hexToBytes(this.channelId), plane.rootEpoch) };
  }

  /** The active writer's group key for `address`, only while this account may still post through it. */
  writerAuthKey(address: string): ReturnType<typeof writerGroupKey> | undefined {
    const { state, writerChat, ledger, pubkey: self } = this.options;
    if (state.historical || state.disposed || state.removalPending) return;
    const policy = writerChat?.policy();
    const posting = policy?.ledger;
    const active = posting && posting !== "unavailable" ? posting.activeWriter : undefined;
    if (!policy || !active || active.writer !== address || active.root !== ledger.material().root_epoch) return;
    if (
      self !== policy.judgment.owner &&
      (policy.judgment.isBanned(self) || !policy.judgment.isMember(self))
    ) return;
    const material = writerChat?.postingMaterial(active.epoch);
    if (!material || material.secret.length !== 32) return;
    const key = writerGroupKey(material.secret, hexToBytes(this.channelId), active.epoch);
    return key.pk === address ? key : undefined;
  }

  /** Answer AUTH with the engine's signers plus the transient writer capability. */
  readonly onWriterAuthRequired: StreamSigners["onAuthRequired"] = (ctx) => this.syncSigners.onAuthRequired(ctx);

  /** Sync jobs register into `signers` and answer AUTH with its transient writer capability too. */
  readonly syncSigners: SyncSigners = this.signersOver(() => this.options.signers());

  /**
   * A sync signer view over `held` whose AUTH answers include the active writer capability.
   * `writerAuthors` identifies this scope's writer addresses even after their policy or epoch retires.
   */
  signersOver(held: () => StreamSigners, writerAuthors: readonly string[] = []): SyncSigners {
    const writers = new Set(writerAuthors);
    return {
      get: (pubkey) => held().get(pubkey),
      register: (keys) => held().register(keys),
      onAuthRequired: (ctx) =>
        held().withTransientKey((pk) => this.writerAuthKey(pk), (address) => {
          const { state, reads } = this.options;
          if (state.disposed || state.historical || !state.leaseOpen) return false;
          // A registered snapshot key must never outlive its transient writer eligibility.
          if (writers.has(address) && !this.writerAuthKey(address)) return false;
          // Conflicting authority can still overturn a prepared revoke; Chat/access AUTH cannot.
          return state.removalPending ? reads.plane(address)?.type === "rekey" : state.readable();
        })(ctx),
    };
  }

  /** Resolve a private Chat draft with the held read key and the independent, current writer signing material. */
  routeWriterChat(draft: EventTemplate): RoutedChannelChat | undefined {
    const { state, writerChat, ledger: rekeys, authority, pubkey: self } = this.options;
    if (!state.readable() || state.historical) return;
    const policy = writerChat?.policy();
    if (!policy) return;
    const material = rekeys.material();
    const committed = authority.value.material;
    // A verified rotation can commit in the parent before this observer catches
    // up. Use the committed key so a send never returns to the retired plane.
    const held = committed.channels.find(({ id }) => id === this.channelId);
    if (!held) return;
    const keys = deriveChannelKeys(committed, held);
    const { ledger, judgment } = policy;
    const permitted = self === judgment.owner ||
      (!judgment.isBanned(self) && judgment.isMember(self) && judgment.canSend(self, draft.kind) &&
        (!channelKindMoves(draft.kind) ||
          writerPostingAllowed(ledger, self, judgment.nowMs, judgment.departures(self))));
    const writer = ledger && ledger !== "unavailable" && ledger.activeWriter
      ? writerChat?.postingMaterial(ledger.activeWriter.epoch)
      : undefined;
    return routeChannelChat(
      draft,
      material.community_id,
      this.channelId,
      material.root_epoch,
      self,
      {
        address: keys.current.pk,
        epoch: keys.epoch,
        convKey: keys.current.convKey,
        secret: keys.current.sk,
      },
      ledger,
      permitted,
      writer,
    );
  }
}
