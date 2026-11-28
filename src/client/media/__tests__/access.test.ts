import { describe, it } from "@std/testing/bdd";
import { expect } from "@std/expect";
import { BehaviorSubject } from "rxjs";
import type { MediaAttachment } from "@/helpers/imeta.ts";
import type { CommunityState, JoinMaterial } from "@/types.ts";
import { CommunityLifecycle } from "@/client/runtime/community-lifecycle.ts";
import type { CommunityRuntime } from "@/client/runtime/community-runtime.ts";
import { asValueStream } from "@/client/runtime/value-stream.ts";
import { createMemoryMediaStoreFactory } from "@/client/storage/media/memory.ts";
import { CommunityMediaAccess } from "@/client/media/access.ts";

type Channel = { channel_id: string; private: boolean; deleted?: boolean };

function harness(options: { channels: Channel[]; keys: string[] }) {
  const lifecycle = new CommunityLifecycle();
  const state = (channels: Channel[]) => ({ channels, everyone: true }) as unknown as CommunityState;
  const view = new BehaviorSubject({ state: state(options.channels) });
  const material = new BehaviorSubject({ channels: options.keys.map((id) => ({ id })) } as unknown as JoinMaterial);
  let blocked = false;
  const runtime = {
    authority: { view$: view },
    current: () => view.value.state,
    material: asValueStream(material),
    lifecycle,
    authorityPending: () => false,
  } as unknown as Pick<CommunityRuntime, "authority" | "current" | "material" | "lifecycle" | "authorityPending">;
  const access = new CommunityMediaAccess({
    communityId: "00".repeat(32),
    factory: createMemoryMediaStoreFactory(),
    runtime,
    cleanup: { blocked: () => blocked },
    lifecycle,
  });
  return {
    access,
    lifecycle,
    publish: (channels: Channel[]) => view.next({ state: state(channels) }),
    block: () => blocked = true,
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

  it("stops resolving once disposed", async () => {
    const h = harness({ channels: [{ channel_id: "open", private: false }], keys: [] });
    h.lifecycle.dispose();
    expect(await reason(h.access, "open")).toBe("retired");
    expect(await h.access.community.readImage("icon")).toEqual({ status: "unavailable", reason: "retired" });
  });
});
