import { describe, it } from "@std/testing/bdd";
import { expect } from "@std/expect";

import { KICK_KIND } from "@/helpers/guestbook.ts";
import { KickFactory } from "@/factories/guestbook.ts";

describe("KickFactory", () => {
  it("carries the vac proof", async () => {
    const kick = await KickFactory.create("member", ["eid", "1", "h"]);
    expect(kick.kind).toBe(KICK_KIND);
    expect(kick.tags).toContainEqual(["p", "member"]);
    expect(kick.tags).toContainEqual(["vac", "eid", "1", "h"]);
  });
});
