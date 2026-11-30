import { expect } from "@std/expect";
import { it } from "@std/testing/bdd";
import { Subject } from "rxjs";
import type { PlaneInfo } from "@/helpers/keys.ts";
import type { DecodedEvent } from "@/types.ts";
import { type ChannelAdmission, ChannelAdmissions } from "@/client/channels/channel-admissions.ts";

const admission = (channelId: string): ChannelAdmission => ({
  channelId,
  info: { type: "channel", channelId, epoch: 0 } as unknown as PlaneInfo,
  decoded: { rumor: { id: channelId } } as unknown as DecodedEvent,
});

it("delivers public and private admissions synchronously, in order, to every consumer", () => {
  const privateAdmissions = new Subject<ChannelAdmission>();
  const admissions = new ChannelAdmissions(privateAdmissions, () => {});
  const pins: string[] = [];
  const membership: string[] = [];
  const subs = [
    admissions.admitted$.subscribe(({ channelId }) => pins.push(channelId)),
    admissions.admitted$.subscribe(({ channelId }) => membership.push(channelId)),
  ];

  admissions.admit(admission("public"));
  expect(pins).toEqual(["public"]);
  privateAdmissions.next(admission("private"));
  expect(pins).toEqual(["public", "private"]);
  expect(membership).toEqual(["public", "private"]);

  for (const sub of subs) sub.unsubscribe();
  admissions.complete();
  privateAdmissions.complete();
});

it("reports a throwing consumer without stopping the producer or other consumers", () => {
  const privateAdmissions = new Subject<ChannelAdmission>();
  const errors: unknown[] = [];
  const admissions = new ChannelAdmissions(privateAdmissions, (error) => errors.push(error));
  const seen: string[] = [];
  const subs = [
    admissions.admitted$.subscribe(() => {
      throw new Error("consumer bug");
    }),
    admissions.admitted$.subscribe(({ channelId }) => seen.push(channelId)),
  ];

  admissions.admit(admission("public"));
  privateAdmissions.next(admission("private"));
  expect(seen).toEqual(["public", "private"]);
  expect(errors.map((error) => (error as Error).message)).toEqual(["consumer bug", "consumer bug"]);

  for (const sub of subs) sub.unsubscribe();
  admissions.complete();
  privateAdmissions.complete();
});
