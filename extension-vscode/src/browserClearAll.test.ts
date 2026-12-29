// The browser extension has no test runner of its own, so the reading
// of a clear-all answer it shows is tested here.
import { describe, expect, it } from 'vitest';
import { readClearAllAnswer, sayStayed } from '../../extension-browser/src/lib/clearAll';

describe("a clear-all answer in the browser extension", () => {
  it('reads the counts and each project that stayed, as the install sends them with 409 or 500', () => {
    const answer = readClearAllAnswer({
      runIdsCancelled: 5,
      entrySignalsDropped: 4,
      failures: [{ project: 'shop', error: 'cannot take triggers down: project is building; cancel the build first' }],
    });
    expect(answer).toEqual({
      runsCancelled: 5,
      entrySignalsDropped: 4,
      stayed: [{ project: 'shop', error: 'cannot take triggers down: project is building; cancel the build first' }],
    });
    expect(sayStayed(answer!.stayed)).toBe(
      ' The triggers of one project are still up: shop (cannot take triggers down: project is building; cancel the build first).',
    );
  });

  it('names every project when several stayed, and says nothing when none did', () => {
    expect(sayStayed([{ project: 'shop', error: 'building' }, { project: 'blog', error: 'no answer' }])).toBe(
      ' The triggers of 2 projects are still up: shop (building); blog (no answer).',
    );
    expect(readClearAllAnswer({ runIdsCancelled: 1, entrySignalsDropped: 2, failures: [] })).toEqual({
      runsCancelled: 1,
      entrySignalsDropped: 2,
      stayed: [],
    });
    expect(sayStayed([])).toBe('');
  });

  it('reads a run whose cancel failed beside a project that stayed, and names both', () => {
    const answer = readClearAllAnswer({
      runIdsCancelled: 2,
      entrySignalsDropped: 0,
      failures: [
        { run: '0b9c1f0e-5a3d-4c1e-9d2a-7f6e5d4c3b2a', error: 'cancel: the database is busy' },
        { project: 'shop', error: 'building' },
      ],
    });
    expect(answer?.stayed).toEqual([
      { run: '0b9c1f0e-5a3d-4c1e-9d2a-7f6e5d4c3b2a', error: 'cancel: the database is busy' },
      { project: 'shop', error: 'building' },
    ]);
    expect(sayStayed(answer!.stayed)).toBe(
      ' The triggers of one project are still up: shop (building).'
        + ' One run could not be cancelled: 0b9c1f0e-5a3d-4c1e-9d2a-7f6e5d4c3b2a (cancel: the database is busy).',
    );
    expect(sayStayed([{ run: 'a', error: 'no' }, { run: 'b', error: 'no' }])).toBe(' 2 runs could not be cancelled: a (no); b (no).');
  });

  it('takes a body of any other shape for no clear-all answer', () => {
    for (const other of [null, 'bad gateway', { error: 'forbidden' }, { runIdsCancelled: 1, entrySignalsDropped: 2 }, { runIdsCancelled: 1, entrySignalsDropped: 2, failures: ['shop'] }, { runIdsCancelled: 1, entrySignalsDropped: 2, failures: [{ error: 'neither a project nor a run' }] }]) {
      expect(readClearAllAnswer(other)).toBeUndefined();
    }
  });
});
