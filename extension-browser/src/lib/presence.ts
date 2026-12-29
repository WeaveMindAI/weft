// When the background asks the installs for waiting tasks.
//
// Each ask is a request to every install the person added, and on a cloud
// install a database read: one that never stops keeps an install nobody uses
// awake for as long as a browser is open somewhere. So the asking follows the
// person. The timer that asks exists only while somebody is using the
// browser: the computer has had input lately, and a browser window has the
// focus.

/// Whether somebody is using the browser.
/// - `active`: the computer has had input lately and a browser window has
///   the focus.
/// - `elsewhere`: somebody is at the computer, in another program.
/// - `idle`: no key pressed and no pointer moved for a while.
/// - `locked`: the screen is locked. Chrome says so at once; Firefox never
///   does, and reports `idle` once the while has passed.
/// - `unknown`: the browser cannot say (no idle API: Safari).
export type Presence = 'active' | 'elsewhere' | 'idle' | 'locked' | 'unknown';

/** The browser's two answers as one. `idle` is its idle state for the whole
 *  computer (`idle.queryState`), undefined when it has no such API.
 *  `windowFocused` is whether any of its windows has the focus, undefined
 *  when it cannot say (Firefox for Android has no windows API; there the
 *  idle state alone decides). */
export function presenceOf(idle: 'active' | 'idle' | 'locked' | undefined, windowFocused: boolean | undefined): Presence {
  if (idle === undefined) return 'unknown';
  if (idle !== 'active') return idle;
  return windowFocused === false ? 'elsewhere' : 'active';
}

/// What made the background look: it started (the browser opened, the
/// extension was installed, or the browser woke the worker for an event),
/// the timer fired, or something about the person changed (they left, came
/// back, or the focus moved to or from a browser window).
export type Moment = 'wake' | 'timer' | 'presence-changed';

export interface PollStep {
  /// What to do with the timer that asks again every interval.
  timer: 'arm' | 'clear' | 'leave';
  /// Whether to ask right now.
  ask: boolean;
}

/** The one rule for the timer and for each ask.
 *
 *  Somebody is using the browser: the timer runs. While it runs, only the
 *  timer asks, so focus moving between two browser windows asks nothing.
 *  When it is not running (they just came back, a window just got the
 *  focus, the browser just started), it is armed, and they are asked for at
 *  once unless the last ask is younger than one interval (`sinceLastAskMs`,
 *  undefined when nothing was asked yet). Switching away and back again and
 *  again therefore never asks more often than the timer would.
 *
 *  Nobody is using it (away, locked, or in another program): no timer, and
 *  nothing is asked, whatever the moment. A timer still armed (the browser
 *  never said they left) takes itself down the first time it fires.
 *
 *  A browser that cannot say gets no timer either, since it could never be
 *  stopped. It asks once when it starts; the popup and the task page ask
 *  for themselves when they open. */
export function pollStep(
  moment: Moment,
  presence: Presence,
  timerArmed: boolean,
  sinceLastAskMs: number | undefined,
  intervalMs: number,
): PollStep {
  if (presence === 'active') {
    if (timerArmed) return { timer: 'leave', ask: moment === 'timer' };
    return { timer: 'arm', ask: sinceLastAskMs === undefined || sinceLastAskMs >= intervalMs };
  }
  return {
    timer: timerArmed ? 'clear' : 'leave',
    ask: presence === 'unknown' && moment === 'wake',
  };
}
