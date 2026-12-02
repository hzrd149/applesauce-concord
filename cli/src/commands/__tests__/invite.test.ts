import { expect } from "@std/expect";
import { parseExpiry } from "../invite.ts";

Deno.test("parseExpiry reads durations and ISO dates as unix seconds", () => {
  const now = Date.UTC(2026, 0, 1);
  expect(parseExpiry("30m", now)).toBe(now / 1000 + 1800);
  expect(parseExpiry("7d", now)).toBe(now / 1000 + 7 * 86400);
  expect(parseExpiry("2026-02-01T00:00:00Z", now)).toBe(Date.UTC(2026, 1, 1) / 1000);
  expect(() => parseExpiry("soon", now)).toThrow("Unrecognized expiry");
});
