import { sha256 } from "../../helpers/crypto-provider.ts";
import { bytesToHex, utf8ToBytes } from "@noble/hashes/utils.js";
import { canonicalJson } from "../../helpers/community-list.ts";
import type { JoinMaterial } from "../../types.ts";
import type { AccountCleanupCoordinator, CleanupDecision, CleanupRequest } from "../storage/cleanup-coordinator.ts";
import type { MaterialRemovalHooks } from "./material-ledger.ts";

/** Stable commitment to a canonical durable decision snapshot, not its embedded keys. */
export function materialCleanupFingerprint(value: unknown): string {
  return bytesToHex(sha256(utf8ToBytes(canonicalJson(value))));
}

/** Match one private capability transition without depending on mirror-assigned snapshot revisions. */
export function privateCapabilityCleanupFingerprint(material: JoinMaterial | undefined, channelId: string): string {
  return materialCleanupFingerprint(
    material === undefined ? null : {
      coordinate: [
        material.community_id,
        material.owner,
        material.owner_salt,
        material.community_root,
        material.root_epoch,
        material.control_pk ?? null,
      ],
      channels: material.channels.filter((channel) => channel.id === channelId),
      history: material.private_history?.filter((channel) => channel.channel_id === channelId) ?? [],
    },
  );
}

/** The private-channel removal request a material ledger proposal carries into account cleanup. */
export type PrivateCapabilityRemoval = Omit<CleanupRequest, "transition"> & {
  channelId: string;
  fence?: () => void;
};

function handoff<T>(): { promise: Promise<T>; resolve(value: T): void; reject(error: unknown): void } {
  let resolve!: (value: T) => void;
  let reject!: (error: unknown) => void;
  const promise = new Promise<T>((accept, refuse) => {
    resolve = accept;
    reject = refuse;
  });
  return { promise, resolve, reject };
}

/** Adapt the ledger's serialized removal phases to account cleanup without making the ledger wait on erasure. */
export function materialRemovalHooks(
  cleanup: Pick<AccountCleanupCoordinator, "begin" | "handOff">,
  request: PrivateCapabilityRemoval,
): MaterialRemovalHooks {
  const { fence, ...removal } = request;
  let complete: Promise<CleanupDecision> | undefined;
  let id: string | undefined;
  const prepared = handoff<void>();
  const decision = handoff<CleanupDecision>();
  const marker = handoff<void>();
  return {
    fence: () => fence?.(),
    prepare: (context, held, candidate) => {
      id = context.operationId;
      complete = cleanup.begin(
        {
          ...removal,
          transition: {
            before: privateCapabilityCleanupFingerprint(held, request.channelId),
            after: privateCapabilityCleanupFingerprint(candidate, request.channelId),
          },
        },
        () => {
          prepared.resolve();
          return decision.promise;
        },
        { id: context.operationId, markCommitted: () => marker.resolve() },
      );
      void complete.catch(prepared.reject);
      return prepared.promise.then(() => "applied");
    },
    commit: async () => {
      if (!complete) return "not-applied";
      void complete.catch(marker.reject);
      decision.resolve("committed");
      await marker.promise;
      return "applied";
    },
    abort: async () => {
      if (!complete) return "not-applied";
      decision.resolve("restored");
      await complete;
      return "applied";
    },
    handoff: () => {
      if (id !== undefined) cleanup.handOff(id);
      decision.resolve("unresolved");
    },
  };
}
