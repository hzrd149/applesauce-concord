import { hexToBytes } from "@noble/hashes/utils.js";
import { finalizeEvent } from "../../helpers/crypto-provider.ts";
import { writerPostingAllowed } from "../../helpers/channel-chat.ts";
import { type GroupKey, writerGroupKey } from "../../helpers/crypto.ts";
import type { ChannelMetadata, JoinMaterial } from "../../types.ts";
import { StreamSigners, type StreamSignersOptions } from "../runtime/auth.ts";
import type { SyncSigners } from "../sync/context.ts";
import type { WriterCapabilityStore } from "./writer-capabilities.ts";
import type { WriterPolicy } from "./writer-policy.ts";

/** Live inputs for public writer AUTH, separate from publication's accumulating signer registry. */
export interface PublicWriterReadSignersOptions extends StreamSignersOptions {
  readonly self: string;
  material(): JoinMaterial;
  channels(): readonly ChannelMetadata[];
  active(): boolean;
  blocked(channelId: string): boolean;
  readonly policy: Pick<WriterPolicy, "writerPolicy">;
  readonly capabilities: Pick<WriterCapabilityStore, "postingMaterial">;
  /** Ordinary read registrations remain available to existing publication paths too. */
  readonly registered: Pick<StreamSigners, "register">;
}

/**
 * Public read AUTH over ordinary plane keys and dynamically eligible writer capabilities. Writer secrets never enter
 * this holder; publication's retained writer keys cannot become a fallback after revocation.
 */
export class PublicWriterReadSigners implements SyncSigners {
  private readonly reads: StreamSigners;

  /** @param options Current read authority, posting capabilities and ordinary registration sink. */
  constructor(private readonly options: PublicWriterReadSignersOptions) {
    this.reads = new StreamSigners(options);
  }

  /** Register ordinary read-plane keys without importing publication's retained writer secrets. */
  register(keys: GroupKey[]): string[] {
    this.options.registered.register(keys);
    return this.reads.register(keys);
  }

  /** Advertise an eligible transient writer to finite loaders and live route selection alike. */
  get(address: string): ReturnType<StreamSigners["get"]> {
    if (!this.options.active()) return;
    const retained = this.reads.get(address);
    if (retained) return retained;
    if (!this.writerKey(address)) return;
    return {
      getPublicKey: async () => address,
      signEvent: async (event) => {
        const key = this.writerKey(address);
        if (!key) throw new Error("public writer AUTH capability unavailable");
        return finalizeEvent(event, key.sk);
      },
    };
  }

  /** Resolve every challenged writer afresh, including after another AUTH answer awaits relay I/O. */
  readonly onAuthRequired: StreamSigners["onAuthRequired"] = (ctx) =>
    this.reads.withTransientKey((address) => this.writerKey(address), () => this.options.active())(ctx);

  private writerKey(address: string): GroupKey | undefined {
    const { options } = this;
    if (!options.active()) return;
    const material = options.material();
    for (const channel of options.channels()) {
      const id = channel.channel_id;
      if (channel.private || channel.deleted || options.blocked(id)) continue;
      const policy = options.policy.writerPolicy(id);
      const ledger = policy?.ledger;
      const active = ledger && ledger !== "unavailable" ? ledger.activeWriter : undefined;
      if (!policy || !active || active.writer !== address || active.root !== material.root_epoch) continue;
      const { judgment } = policy;
      if (
        options.self !== judgment.owner &&
        (judgment.isBanned(options.self) || !judgment.isMember(options.self) ||
          (!judgment.manages(options.self) && !judgment.canSend(options.self, 9)) ||
          !writerPostingAllowed(ledger, options.self, judgment.nowMs, judgment.departures(options.self)))
      ) return;
      const posting = options.capabilities.postingMaterial(id, active.epoch);
      if (!posting || posting.secret.length !== 32) return;
      const key = writerGroupKey(posting.secret, hexToBytes(id), active.epoch);
      return key.pk === address ? key : undefined;
    }
    return undefined;
  }
}
