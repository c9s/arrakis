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
    private readonly later: (run: () => void, ms: number) => ReturnType<typeof setTimeout> = setTimeout,
    private readonly cancel: (timer: ReturnType<typeof setTimeout>) => void = clearTimeout,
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
    this.timer = this.later(() => {
      this.timer = undefined;
      this.last = this.now();
      run();
    }, wait);
  }

  dispose(): void {
    if (this.timer !== undefined) this.cancel(this.timer);
    this.timer = undefined;
  }
}

const SLACK_MS = 4;
