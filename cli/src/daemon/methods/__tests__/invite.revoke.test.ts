import { expect } from "@std/expect";
import type { ConcordInviteLink } from "@applesauce/concord/client";
import { CliError } from "../../../rpc/errors.ts";
import { findInviteLink } from "../invite.ts";

const link = (signerPubkey: string, label?: string) =>
  ({ signerPubkey, label, token: `tok-${signerPubkey}`, url: `https://x/#${signerPubkey}` }) as ConcordInviteLink;
const links = [link("ab12" + "0".repeat(60), "agents"), link("ab34" + "0".repeat(60)), link("cd56" + "0".repeat(60))];

Deno.test("findInviteLink takes the printed id prefix, the label, or the full token or URL", () => {
  expect(findInviteLink(links, "cd56").signerPubkey).toBe(links[2].signerPubkey);
  expect(findInviteLink(links, "agents")).toBe(links[0]);
  expect(findInviteLink(links, links[1].token)).toBe(links[1]);
  expect(findInviteLink(links, links[1].url)).toBe(links[1]);
  expect(() => findInviteLink(links, "ab")).toThrow(); // too short to be a prefix, and no label matches
  expect(() => findInviteLink(links, "ef78")).toThrow(CliError);
});
