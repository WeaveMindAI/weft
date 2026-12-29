import { describe, expect, it } from 'vitest';
import { pollStep, presenceOf, type Moment, type Presence } from './presence';

const MOMENTS: Moment[] = ['wake', 'timer', 'presence-changed'];
const AWAY: Presence[] = ['idle', 'locked', 'elsewhere'];
const EVERY = 30_000;
const step = (moment: Moment, presence: Presence, armed: boolean, since?: number) =>
  pollStep(moment, presence, armed, since, EVERY);

describe('whether somebody is using the browser', () => {
  it('needs input on the computer and a focused browser window', () => {
    expect(presenceOf('active', true)).toBe('active');
    expect(presenceOf('active', false)).toBe('elsewhere');
  });
  it('away or locked is that, whatever the windows say', () => {
    expect(presenceOf('idle', true)).toBe('idle');
    expect(presenceOf('locked', true)).toBe('locked');
  });
  it('goes by the idle state alone where the browser has no windows to ask about', () => {
    expect(presenceOf('active', undefined)).toBe('active');
  });
  it('is unknown where the browser has no idle state', () => {
    expect(presenceOf(undefined, true)).toBe('unknown');
  });
});

describe('asking the installs for waiting tasks', () => {
  it('asks nothing while nobody is using the browser, and takes the timer down', () => {
    for (const presence of AWAY) {
      for (const moment of MOMENTS) {
        expect(step(moment, presence, true, 60_000)).toEqual({ timer: 'clear', ask: false });
        expect(step(moment, presence, false, 60_000)).toEqual({ timer: 'leave', ask: false });
      }
    }
  });

  it('asks at once when the person comes back, and starts the timer again', () => {
    expect(step('presence-changed', 'active', false, 60_000)).toEqual({ timer: 'arm', ask: true });
    expect(step('presence-changed', 'active', false, undefined)).toEqual({ timer: 'arm', ask: true });
  });

  it('coming back within one interval of the last ask starts the timer and asks nothing', () => {
    // Switching to another program and back, again and again: the timer
    // is the only thing that asks more than once per interval.
    expect(step('presence-changed', 'active', false, 5_000)).toEqual({ timer: 'arm', ask: false });
    expect(step('wake', 'active', false, 5_000)).toEqual({ timer: 'arm', ask: false });
  });

  it('asks each time the timer fires while the person is there', () => {
    expect(step('timer', 'active', true, EVERY)).toEqual({ timer: 'leave', ask: true });
  });

  it('with the timer running, nothing else asks: not a wake, not the focus moving between windows', () => {
    expect(step('wake', 'active', true, 60_000)).toEqual({ timer: 'leave', ask: false });
    expect(step('presence-changed', 'active', true, 60_000)).toEqual({ timer: 'leave', ask: false });
  });

  it('the first wake with the person there arms the timer and asks', () => {
    expect(step('wake', 'active', false)).toEqual({ timer: 'arm', ask: true });
  });

  it('a browser that cannot say who is there never runs a timer, and asks once when it starts', () => {
    expect(step('wake', 'unknown', false)).toEqual({ timer: 'leave', ask: true });
    expect(step('wake', 'unknown', true)).toEqual({ timer: 'clear', ask: true });
    expect(step('timer', 'unknown', true)).toEqual({ timer: 'clear', ask: false });
    expect(step('presence-changed', 'unknown', false)).toEqual({ timer: 'leave', ask: false });
  });
});
