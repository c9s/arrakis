/**
 * Limits how often a subscriber is told about changes: at most once per
 * `minMs`, and never drops the last one (a trailing call follows a burst, so
 * what is finally shown is the newest state). `minMs` 0 passes every call
 * through (the client already batches them to one per animation frame).
 */
export class Throttle {
  private last = -Infinity;
  private timer: ReturnType<typeof setTimeout> | undefined;

  constructor(
    private readonly minMs: number,
    private readonly now: () => number = () => performance.now(),
    private readonly later: (run: () => void, ms: number) => ReturnType<typeof setTimeout> = (run, ms) =>
      setTimeout(run, ms),
    private readonly cancel: (timer: ReturnType<typeof setTimeout>) => void = (timer) => clearTimeout(timer),
  ) {}

  /** Calls `run` now if allowed, else once when the interval has passed. */
  offer(run: () => void): void {
    if (this.timer !== undefined) return;
    // A few ms of slack, so an interval near a frame (16.7 ms) is not rounded
    // up to two frames.
    const wait = this.minMs - (this.now() - this.last) - SLACK_MS;
    if (wait <= 0) {
      this.last = this.now();
      run();
      return;
    }
    // Called unbound: the browser's setTimeout throws as a method of another object.
    const later = this.later;
    this.timer = later(() => {
      this.timer = undefined;
      this.last = this.now();
      run();
    }, wait);
  }

  dispose(): void {
    const cancel = this.cancel;
    if (this.timer !== undefined) cancel(this.timer);
    this.timer = undefined;
  }
}

const SLACK_MS = 4;
