import { describe, expect, it } from 'vitest';
import type { FetchTasksResult, PendingTask } from './api';
import { badgeCount, waitingCount } from './badge';

const task = (token: string, isResume?: boolean): PendingTask =>
  ({ token, nodeId: 'n', kind: 'form', title: token, isResume }) as PendingTask;
const result = (tasks: PendingTask[], anyReachable: boolean): FetchTasksResult =>
  ({ tasks, anyReachable, configured: [], failed: [] }) as unknown as FetchTasksResult;

describe('the number on the icon', () => {
  it('counts the runs waiting for an answer, and no trigger', () => {
    expect(waitingCount([task('a', true), task('b'), task('t', false)])).toBe(2);
  });
  it('drops by one when a task is answered in the task page', () => {
    const left = [task('a', true), task('t', false)];
    expect(waitingCount(left.filter(t => t.token !== 'a'))).toBe(0);
  });
  it('is zero when no install answered: the count is not known', () => {
    expect(badgeCount(result([task('a', true)], false))).toBe(0);
    expect(badgeCount(result([task('a', true)], true))).toBe(1);
  });
});
