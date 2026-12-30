import { describe, expect, it } from 'vitest';
import { nodeRetry, retryConfigValue, retryLine, takesRetry, waitingLine } from './node-retry';

describe('a node retry in its config', () => {
  it('reads the bare number as extra tries with the default longest wait', () => {
    expect(nodeRetry({ config: { _retry: 3 } })).toEqual({ times: 3, longestWaitSecs: 300 });
  });

  it('reads the record, with or without its longest wait', () => {
    expect(nodeRetry({ config: { _retry: { times: 2, longestWaitSecs: 600 } } })).toEqual({ times: 2, longestWaitSecs: 600 });
    expect(nodeRetry({ config: { _retry: { times: 2 } } })).toEqual({ times: 2, longestWaitSecs: 300 });
  });

  it('reads nothing where the compiler would refuse the value', () => {
    for (const bad of [0, 11, 1.5, '3', [3], { times: 0 }, { times: 2, longestWaitSecs: 0 }, null, undefined]) {
      expect(nodeRetry({ config: { _retry: bad } })).toBeNull();
    }
    expect(nodeRetry({ config: {} })).toBeNull();
  });

  it('writes the bare number unless the longest wait was changed, and removes the key for none', () => {
    expect(retryConfigValue({ times: 3, longestWaitSecs: 300 })).toBe(3);
    expect(retryConfigValue({ times: 3, longestWaitSecs: 900 })).toEqual({ times: 3, longestWaitSecs: 900 });
    expect(retryConfigValue(null)).toBeUndefined();
  });
});

describe('where a retry can be set', () => {
  // SYNC: these cases <-> crates/weft-compiler/tests/integration/validate_tests.rs retry_is_refused_where_a_second_run_is_never_right, retry_on_a_group_or_a_loop_says_where_it_goes
  it('is offered on a node that calls something', () => {
    expect(takesRetry({ nodeType: 'HttpRequest', features: {} })).toBe(true);
  });

  it('is not offered where the compiler refuses it', () => {
    expect(takesRetry({ nodeType: 'Text', features: { pure: true } })).toBe(false);
    expect(takesRetry({ nodeType: 'Reply', features: { answersCaller: 'whole' } })).toBe(false);
    expect(takesRetry({ nodeType: 'Route', features: { isTrigger: true } })).toBe(false);
    expect(takesRetry({ nodeType: 'PostgresDatabase', features: {}, requiresInfra: true })).toBe(false);
    for (const nodeType of ['Group', 'Loop', 'IncludedGroup']) expect(takesRetry({ nodeType, features: {} })).toBe(false);
    expect(takesRetry(undefined)).toBe(false);
  });
});

describe('what a firing says of its tries', () => {
  const tried = { attempt: 2, tries: 4, waitMs: 30_000, error: 'the service is busy', atUnix: 1 };

  // SYNC: this line <-> crates/weft-core/src/retry.rs waiting_line (its own test pins the same words)
  it('says which try failed and when the next one comes while it waits', () => {
    expect(waitingLine(tried)).toBe('try 2 of 4 failed, next try in 30 s: the service is busy');
    expect(retryLine('waiting', tried)).toBe(waitingLine(tried));
    expect(waitingLine({ ...tried, waitMs: 750 })).toContain('next try in 750 ms');
    expect(waitingLine({ ...tried, waitMs: 300_000 })).toContain('next try in 5 min');
  });

  it('says which try is running, and nothing once the firing ended', () => {
    expect(retryLine('running', tried)).toBe('try 3 of 4 (try 2 failed: the service is busy)');
    expect(retryLine('failed', tried)).toBeUndefined();
    expect(retryLine('completed', tried)).toBeUndefined();
    expect(retryLine('waiting', undefined)).toBeUndefined();
  });
});
