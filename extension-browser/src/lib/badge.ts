import { isTrigger, type FetchTasksResult, type PendingTask } from './api';

/// The paused runs waiting for an answer among `tasks`. Triggers stay out
/// (they are listed in the popup, they wait for nobody).
export function waitingCount(tasks: readonly PendingTask[]): number {
  return tasks.filter((t) => !isTrigger(t)).length;
}

/// The number on the extension's icon after a fetch: the paused runs
/// waiting for an answer. Zero when no install answered: the count is unknown then, and
/// a stale number would contradict the popup's Offline card. (With SOME
/// installs unreached the count is partial; the popup's per-token banner
/// is where that is said.)
export function badgeCount(result: FetchTasksResult): number {
  return result.anyReachable ? waitingCount(result.tasks) : 0;
}

/// Put `count` on the icon. Called after every fetch of the list, whoever
/// made it (the background, the popup, the task page), and when the task
/// page settles a task, so the number is right whenever somebody has just
/// looked or answered, with no request of its own.
export async function showBadge(count: number): Promise<void> {
  try {
    // MV3 exposes `action`, MV2 (Firefox, Safari) exposes
    // `browserAction`; WXT's `browser` is a plain namespace pick, not
    // a polyfill, so both spellings are read here.
    const badgeApi = browser.action ?? browser.browserAction;
    if (!badgeApi) {
      console.error('[weft] No badge API on this browser; the count cannot be shown');
      return;
    }

    if (count > 0) {
      await badgeApi.setBadgeText({ text: count.toString() });
      await badgeApi.setBadgeBackgroundColor({ color: '#6366f1' });
    } else {
      await badgeApi.setBadgeText({ text: '' });
    }
  } catch (error) {
    console.error('[weft] Badge error:', error);
  }
}
