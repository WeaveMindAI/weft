// When a view that follows a stream of events reads its list again.
//
// Each event books a read, and a read answers for every event before it,
// so events that come close together share one: the first books it, the
// rest find it booked. Reads start at least `apartMs` apart however the
// events are spaced, and the last event is always followed by one.

export class RefreshPacer {
  private timer: ReturnType<typeof setTimeout> | undefined;
  private lastAt = -Infinity;

  /** `refresh` reads the list again. The first event after a quiet
   *  stretch is read `settleMs` later (what it changed has landed by
   *  then); no two reads start less than `apartMs` apart. */
  constructor(
    private readonly refresh: () => void,
    private readonly settleMs = 250,
    private readonly apartMs = 1000,
    private readonly now: () => number = Date.now,
  ) {}

  /** An event arrived. */
  note(): void {
    if (this.timer !== undefined) return;
    const wait = Math.max(this.settleMs, this.lastAt + this.apartMs - this.now());
    this.timer = setTimeout(() => {
      this.timer = undefined;
      this.lastAt = this.now();
      this.refresh();
    }, wait);
  }

  dispose(): void {
    if (this.timer !== undefined) clearTimeout(this.timer);
    this.timer = undefined;
  }
}
