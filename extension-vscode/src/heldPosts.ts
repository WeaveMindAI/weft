// Messages held for one turn of the event loop and handed on together.
//
// A run's stream sends its whole history first, and the reader hands every
// event of a chunk on in one go. Posted one by one, each event is a task
// of its own in the webview, which redraws the graph after every one. Held
// until the turn ends, a chunk's events arrive as one message and the graph
// redraws once. A live event is alone in its turn and waits for nothing
// but the end of it.

export class HeldPosts<M> {
  private held: M[] = [];
  private booked = false;

  /** `send` gets what was held, in the order it came, never empty.
   *  `later` runs its argument once the turn of the event loop ends. */
  constructor(
    private readonly send: (held: M[]) => void,
    private readonly later: (run: () => void) => void = setImmediate,
  ) {}

  hold(msg: M): void {
    this.held.push(msg);
    if (this.booked) return;
    this.booked = true;
    this.later(() => {
      this.booked = false;
      this.flush();
    });
  }

  /** Hand on what is held now: what is sent after this call lands after it. */
  flush(): void {
    if (this.held.length === 0) return;
    const held = this.held;
    this.held = [];
    this.send(held);
  }
}
