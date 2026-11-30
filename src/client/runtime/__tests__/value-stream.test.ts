import { describe, it } from "@std/testing/bdd";
import { expect } from "@std/expect";
import { BehaviorSubject, map } from "rxjs";

import { asValueStream, deriveValueStream, valueStream } from "@/client/runtime/value-stream.ts";

describe("ValueStream", () => {
  it("asValueStream replays the subject, reads it synchronously and cannot write it", () => {
    const subject = new BehaviorSubject(1);
    const stream = asValueStream(subject);
    const seen: number[] = [];
    const subscription = stream.subscribe((value) => seen.push(value));
    subject.next(2);
    expect(seen).toEqual([1, 2]);
    expect(stream.value).toBe(2);
    expect(stream.getValue()).toBe(2);
    expect("next" in stream).toBe(false);
    subscription.unsubscribe();
    expect(subject.observed).toBe(false);
  });

  it("valueStream replays the current value, reads through on each access and emits each announced change", () => {
    let current = "a";
    const changes = new BehaviorSubject<void>(undefined);
    const stream = valueStream(() => current, changes.pipe(map(() => current)));
    const seen: string[] = [];
    stream.subscribe((value) => seen.push(value));
    expect(seen).toEqual(["a"]);
    current = "b";
    // Between a write and its announcement, .value already reads ahead of the last emission.
    expect(stream.value).toBe("b");
    expect(seen).toEqual(["a"]);
    changes.next();
    expect(seen).toEqual(["a", "b"]);
  });

  it("deriveValueStream projects the value and drops unchanged projections", () => {
    const source = new BehaviorSubject({ epoch: 1, name: "a" });
    const epoch = deriveValueStream(asValueStream(source), (value) => value.epoch);
    const seen: number[] = [];
    epoch.subscribe((value) => seen.push(value));
    source.next({ epoch: 1, name: "b" });
    source.next({ epoch: 2, name: "b" });
    expect(seen).toEqual([1, 2]);
    expect(epoch.value).toBe(2);
  });

  it("deriveValueStream honors a custom comparison", () => {
    const source = new BehaviorSubject<number[]>([1]);
    const sorted = deriveValueStream(
      asValueStream(source),
      (value) => [...value].sort(),
      (a, b) => a.join() === b.join(),
    );
    const seen: number[][] = [];
    sorted.subscribe((value) => seen.push(value));
    source.next([1]);
    source.next([2, 1]);
    expect(seen).toEqual([[1], [1, 2]]);
    expect(sorted.value).toEqual([1, 2]);
  });
});
