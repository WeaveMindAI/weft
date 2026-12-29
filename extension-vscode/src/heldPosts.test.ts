import { describe, expect, it } from 'vitest';
import { HeldPosts } from './heldPosts';

/** The end of a turn, run by hand. */
function turns() {
  const booked: (() => void)[] = [];
  return { later: (run: () => void) => void booked.push(run), end: () => booked.splice(0).forEach((run) => run()), booked };
}

describe('HeldPosts', () => {
  it('hands on everything held in one turn together, in order, once', () => {
    const sent: number[][] = [];
    const turn = turns();
    const posts = new HeldPosts<number>((held) => sent.push(held), turn.later);
    for (let n = 0; n < 1000; n++) posts.hold(n);
    expect(sent).toEqual([]);
    // A thousand events booked one hand-over.
    expect(turn.booked).toHaveLength(1);
    turn.end();
    expect(sent).toHaveLength(1);
    expect(sent[0]).toHaveLength(1000);
    expect(sent[0].slice(0, 3)).toEqual([0, 1, 2]);
  });

  it('hands on a message that is alone in its turn at the end of it', () => {
    const sent: string[][] = [];
    const turn = turns();
    const posts = new HeldPosts<string>((held) => sent.push(held), turn.later);
    posts.hold('a');
    turn.end();
    posts.hold('b');
    turn.end();
    expect(sent).toEqual([['a'], ['b']]);
  });

  it('flushed early, sends what it holds then and nothing twice', () => {
    const sent: string[][] = [];
    const turn = turns();
    const posts = new HeldPosts<string>((held) => sent.push(held), turn.later);
    posts.hold('a');
    posts.flush();
    posts.hold('b');
    turn.end();
    expect(sent).toEqual([['a'], ['b']]);
    turn.end();
    posts.flush();
    expect(sent).toEqual([['a'], ['b']]);
  });

  it('waits for the end of the real turn by default', async () => {
    const sent: string[][] = [];
    const posts = new HeldPosts<string>((held) => sent.push(held));
    posts.hold('a');
    await Promise.resolve();
    posts.hold('b');
    expect(sent).toEqual([]);
    await new Promise((done) => setImmediate(done));
    expect(sent).toEqual([['a', 'b']]);
  });
});
