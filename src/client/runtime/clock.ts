import type { ControlFoldOptions } from "../../helpers/control.ts";

/** The Unix-ms time source a community judges time-bounded evidence against; one per community, shared by its folds. */
export type CommunityClock = () => number;

/** The wall clock: every community's default. */
export const wallClock: CommunityClock = () => Date.now();

/**
 * Control fold options at `clock`'s current time, so every fold a community runs agrees with its Authority near a
 * time bound (such as the one-hour Writers ledger skew).
 *
 * @param clock The community clock; the wall clock when omitted.
 * @returns Options for `foldControl`.
 */
export function foldAt(clock: CommunityClock = wallClock): ControlFoldOptions {
  return { nowMs: clock() };
}
