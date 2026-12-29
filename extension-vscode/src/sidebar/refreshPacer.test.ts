import { afterEach, beforeEach, describe, expect, it, vi } from 'vitest';
import { RefreshPacer } from './refreshPacer';

describe('RefreshPacer', () => {
  beforeEach(() => vi.useFakeTimers());
  afterEach(() => vi.useRealTimers());

  it('reads once for a burst of events, after the last of them', () => {
    let reads = 0;
    const pacer = new RefreshPacer(() => reads++);
    for (let n = 0; n < 50; n++) {
      pacer.note();
      vi.advanceTimersByTime(4);
    }
    // 200ms of events, all inside the first one's wait.
    expect(reads).toBe(0);
    vi.advanceTimersByTime(50);
    expect(reads).toBe(1);
    vi.advanceTimersByTime(10_000);
    expect(reads).toBe(1);
  });

  it('reads at most once a second while events keep coming, and once more after the last', () => {
    let reads = 0;
    const pacer = new RefreshPacer(() => reads++);
    // An event every 100ms for five seconds: the old 250ms wait, restarted
    // by each event, read nothing until they stopped.
    for (let n = 0; n < 50; n++) {
      pacer.note();
      vi.advanceTimersByTime(100);
    }
    expect(reads).toBe(5);
    vi.advanceTimersByTime(1000);
    expect(reads).toBe(6);
    vi.advanceTimersByTime(10_000);
    expect(reads).toBe(6);
  });

  it('reads an event that comes alone a quarter of a second later', () => {
    let reads = 0;
    const pacer = new RefreshPacer(() => reads++);
    pacer.note();
    vi.advanceTimersByTime(249);
    expect(reads).toBe(0);
    vi.advanceTimersByTime(1);
    expect(reads).toBe(1);
    // Events 400ms apart used to read every time: now the second waits its turn.
    vi.advanceTimersByTime(150);
    pacer.note();
    vi.advanceTimersByTime(250);
    expect(reads).toBe(1);
    vi.advanceTimersByTime(600);
    expect(reads).toBe(2);
  });

  it('reads nothing once disposed', () => {
    let reads = 0;
    const pacer = new RefreshPacer(() => reads++);
    pacer.note();
    pacer.dispose();
    vi.advanceTimersByTime(10_000);
    expect(reads).toBe(0);
  });
});
