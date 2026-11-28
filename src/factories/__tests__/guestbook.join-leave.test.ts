import { describe, it } from "@std/testing/bdd";
import { expect } from "@std/expect";

import { JoinLeaveFactory } from "@/factories/guestbook.ts";

describe("JoinLeaveFactory", () => {
  it("builds join with invite attribution and leave", async () => {
    const join = await JoinLeaveFactory.create("join", { invite: { creator: "c", label: "l" } });
    expect(join.content).toBe("join");
    expect(join.tags).toContainEqual(["invite", "c", "l"]);
    const leave = await JoinLeaveFactory.create("leave");
    expect(leave.content).toBe("leave");
  });
});
