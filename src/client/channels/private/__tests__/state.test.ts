import { expect } from "@std/expect";
import { describe, it } from "@std/testing/bdd";
import type { ChannelKey } from "@/types.ts";
import {
  PrivateChannelKeyCell,
  PrivateChannelLifecycle,
  PrivateChannelState,
} from "@/client/channels/private/state.ts";

const key: ChannelKey = { id: "08".repeat(32), key: "09".repeat(32), epoch: 2, name: "Private" };

describe("PrivateChannelState", () => {
  it("reads the facade's flags and adoption's key through one read-only view", () => {
    const lifecycle = new PrivateChannelLifecycle(false);
    const cell = new PrivateChannelKeyCell(key);
    let blocked = false;
    const state = new PrivateChannelState(lifecycle, cell, () => blocked);
    expect(state.readable()).toBe(false);
    lifecycle.leaseOpen = true;
    expect(state.readable()).toBe(true);
    cell.removalPending = true;
    expect(state.readable()).toBe(false);
    cell.removalPending = false;
    blocked = true;
    expect(state.readable()).toBe(false);
    expect(state.channelKey).toBe(key);
    cell.activeChannelKey = undefined;
    expect(() => state.channelKey).toThrow("only historical capabilities");
    // Single writers: the view has no setter, so writes fail to type-check and throw at runtime.
    // @ts-expect-error the view is read-only; only key adoption writes the key
    expect(() => state.channelKey = key).toThrow(TypeError);
    // @ts-expect-error the view is read-only; only the facade writes lifecycle flags
    expect(() => state.disposed = true).toThrow(TypeError);
    // @ts-expect-error the view is read-only; only key adoption writes the removal fence
    expect(() => state.removalPending = true).toThrow(TypeError);
  });
});
