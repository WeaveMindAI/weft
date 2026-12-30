import { describe, it, expect } from 'vitest';
import { shortRunId } from './run-id';

describe('shortRunId', () => {
  it('keeps the part of an id that tells apart runs born in the same minute', () => {
    const a = '0195a3b2-7c4d-7a1f-8c3e-5f6a7b8c9d0e';
    const b = '0195a3b2-7c4d-7b20-9c3e-5f6a7b8c9d0e';
    expect(shortRunId(a)).toBe('0195a3b2-7c4d-7a1f');
    expect(shortRunId(a)).not.toBe(shortRunId(b));
    expect(a.startsWith(shortRunId(a))).toBe(true);
  });
});
