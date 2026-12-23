import { describe, expect, it } from "vitest";

import { Throttle } from "./throttle";

function fakeTime() {
  let now = 0;
  const timers: { at: number; run: () => void }[] = [];
  return {
    now: () => now,
    later: (run: () => void, ms: number) => {
      timers.push({ at: now + ms, run });
      return timers.length as unknown as ReturnType<typeof setTimeout>;
    },
    cancel: () => {
      timers.length = 0;
    },
    advance(ms: number) {
      now += ms;
      for (const t of timers.splice(0).sort((a, b) => a.at - b.at)) {
        if (t.at <= now) t.run();
        else timers.push(t);
      }
    },
  };
}

describe("Throttle", () => {
  it("passes the first call, then holds a burst to one trailing call", () => {
    const t = fakeTime();
    const throttle = new Throttle(100, t.now, t.later, t.cancel);
    let calls = 0;
    const run = () => calls++;
    throttle.offer(run);
    expect(calls).toBe(1);
    for (let i = 0; i < 10; i++) {
      t.advance(5);
      throttle.offer(run);
    }
    expect(calls).toBe(1);
    t.advance(50);
    expect(calls).toBe(2);
    t.advance(500);
    expect(calls).toBe(2);
  });

  it("lets 60 Hz frames through when the interval is close to a frame", () => {
    const t = fakeTime();
    const throttle = new Throttle(20, t.now, t.later, t.cancel);
    let calls = 0;
    for (let frame = 0; frame < 60; frame++) {
      throttle.offer(() => calls++);
      t.advance(1000 / 60);
    }
    // 60 frames a second; a strict 20 ms gate would let only every other one
    // through. With the slack every frame that is >= 16 ms later passes.
    expect(calls).toBeGreaterThanOrEqual(58);
  });

  it("passes everything with no interval, and cancels on dispose", () => {
    const t = fakeTime();
    let calls = 0;
    const open = new Throttle(0, t.now, t.later, t.cancel);
    open.offer(() => calls++);
    open.offer(() => calls++);
    expect(calls).toBe(2);
    const held = new Throttle(100, t.now, t.later, t.cancel);
    held.offer(() => calls++);
    held.offer(() => calls++);
    held.dispose();
    t.advance(200);
    expect(calls).toBe(3);
  });

  it("calls the timer functions unbound, as the browser's setTimeout needs", () => {
    // A browser's setTimeout throws "Illegal invocation" when called as a
    // method of another object; this stands in for it.
    const pending: (() => void)[] = [];
    function later(this: unknown, run: () => void) {
      if (this !== undefined && this !== globalThis) throw new TypeError("Illegal invocation");
      pending.push(run);
      return 1 as unknown as ReturnType<typeof setTimeout>;
    }
    function cancel(this: unknown) {
      if (this !== undefined && this !== globalThis) throw new TypeError("Illegal invocation");
    }
    let now = 0;
    const throttle = new Throttle(100, () => now, later, cancel);
    let calls = 0;
    throttle.offer(() => calls++);
    now = 10;
    throttle.offer(() => calls++);
    expect(pending).toHaveLength(1);
    pending[0]!();
    expect(calls).toBe(2);
    throttle.offer(() => calls++);
    throttle.dispose();
  });
});
