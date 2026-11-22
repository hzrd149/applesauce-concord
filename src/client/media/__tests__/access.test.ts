import { describe, it } from "@std/testing/bdd";
import { expect } from "@std/expect";
import { BehaviorSubject } from "rxjs";
import type { MediaAttachment } from "../../../helpers/imeta.ts";
import type { CommunityState, ConcordSyncPhase, JoinMaterial } from "../../../types.ts";
import { CommunityLifecycle } from "../../runtime/community-lifecycle.ts";
import type { CommunityRuntime } from "../../runtime/community-runtime.ts";
import { asValueStream } from "../../runtime/value-stream.ts";
import { createMemoryMediaStoreFactory } from "../../storage/media/memory.ts";
import { CommunityMediaAccess } from "../access.ts";

type Channel = { channel_id: string; private: boolean; deleted?: boolean };

function harness(options: { channels: Channel[]; keys: string[]; restored?: string[]; pending?: boolean }) {
  const lifecycle = new CommunityLifecycle();
  const state = (channels: Channel[]) => ({ channels, everyone: true }) as unknown as CommunityState;
  const view = new BehaviorSubject({ state: state(options.channels) });
  const material = new BehaviorSubject({ channels: options.keys.map((id) => ({ id })) } as unknown as JoinMaterial);
  const retained: string[] = [];
  let blocked = false;
  let pending = options.pending ?? false;
  const runtime = {
    authority: { view$: view },
    current: () => view.value.state,
    material: asValueStream(material),
    lifecycle,
    authorityPhase: asValueStream(new BehaviorSubject<ConcordSyncPhase>("live")),
    authorityPending: () => pending,
  } as unknown as Pick<
    CommunityRuntime,
    "authority" | "current" | "material" | "lifecycle" | "authorityPhase" | "authorityPending"
  >;
  const access = new CommunityMediaAccess({
    communityId: "00".repeat(32),
    factory: createMemoryMediaStoreFactory(),
    restoredPrivateChannels: options.restored ?? [],
    runtime,
    cleanup: { blocked: () => blocked },
    privateEras: { retainPrivateEra: (id) => retained.push(id) },
    lifecycle,
  });
  return {
    access,
    lifecycle,
    retained,
    publish: (channels: Channel[]) => view.next({ state: state(channels) }),
    block: () => blocked = true,
    settle: () => pending = false,
  };
}

// An unencrypted attachment returns before any resolver read, so the reason tells whether access resolved.
const plain = { url: "https://example.invalid/blob" } as MediaAttachment;
const reason = async (access: CommunityMediaAccess, id: string) => {
  const result = await access.channel(id).load(plain);
  return result.status === "unavailable" ? result.reason : result.status;
};

describe("CommunityMediaAccess", () => {
  it("resolves channel media only while the channel is current, keyed and unblocked", async () => {
    const h = harness({
      channels: [{ channel_id: "open", private: false }, { channel_id: "secret", private: true }],
      keys: [],
    });
    expect(await reason(h.access, "open")).toBe("unencrypted");
    expect(await reason(h.access, "secret")).toBe("retired");
    expect(await reason(h.access, "missing")).toBe("retired");
    h.publish([{ channel_id: "open", private: false, deleted: true }]);
    expect(await reason(h.access, "open")).toBe("retired");
    h.publish([{ channel_id: "open", private: false }]);
    h.block();
    expect(await reason(h.access, "open")).toBe("retired");
    h.lifecycle.dispose();
  });

  it("retains the private era of a held channel made public, including one restored private", () => {
    const h = harness({
      channels: [{ channel_id: "flip", private: true }, { channel_id: "restored", private: false }],
      keys: ["flip", "restored"],
      restored: ["restored"],
    });
    expect(h.retained).toEqual(["restored"]);
    h.publish([{ channel_id: "flip", private: false }, { channel_id: "restored", private: false }]);
    // The restored marker is spent once authority is live; only the observed private flip is retained again.
    expect(h.retained).toEqual(["restored", "flip"]);
    h.lifecycle.dispose();
  });

  it("records no channel access while authority is pending", () => {
    const h = harness({ channels: [{ channel_id: "flip", private: true }], keys: ["flip"], pending: true });
    h.publish([{ channel_id: "flip", private: false }]);
    expect(h.retained).toEqual([]);
    h.settle();
    h.access.reconcile();
    expect(h.retained).toEqual([]);
    h.lifecycle.dispose();
  });

  it("stops resolving once disposed", async () => {
    const h = harness({ channels: [{ channel_id: "open", private: false }], keys: [] });
    h.lifecycle.dispose();
    expect(await reason(h.access, "open")).toBe("retired");
    expect(await h.access.community.readImage("icon")).toEqual({ status: "unavailable", reason: "retired" });
  });
});
