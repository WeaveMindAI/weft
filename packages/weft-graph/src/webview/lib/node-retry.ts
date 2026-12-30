// The one place that knows how a node's `_retry` lives in its config and
// how a failed try reads. `_retry` is a reserved config key: a number
// (`_retry: 3`, up to 3 more tries after a failure that may pass by
// itself) or `{ times, longestWaitSecs }`. The compiler and the engine
// read it through `weft_core::retry::Policy`; the editor reads and writes
// it through here so the shape never forks.
//
// SYNC: RETRY_CONFIG_KEY, bounds, value shape, waitingLine <-> crates/weft-core/src/retry.rs (CONFIG_KEY, MAX_TIMES, DEFAULT_LONGEST_WAIT_SECS, MAX_LONGEST_WAIT_SECS, Policy::parse, waiting_line, human_wait)

import type { RetryWait } from '../../protocol';
import { isContainerNodeType, isIncludeNodeType, type NodeInstance } from './types';

export const RETRY_CONFIG_KEY = '_retry';
export const RETRY_MAX_TIMES = 10;
export const RETRY_DEFAULT_LONGEST_WAIT_SECS = 300;
export const RETRY_MAX_LONGEST_WAIT_SECS = 86_400;

/// What a node's `_retry` asks for.
export interface RetryPolicy {
  /// How many more tries after the first one fails.
  times: number;
  /// The longest wait before a try, in seconds.
  longestWaitSecs: number;
}

/// A node's `_retry`, or `null` when it sets none (or one the compiler
/// would refuse, which the diagnostics already say).
export function nodeRetry(node: Pick<NodeInstance, 'config'>): RetryPolicy | null {
  const raw = node.config?.[RETRY_CONFIG_KEY];
  if (typeof raw === 'number') {
    return validTimes(raw) ? { times: raw, longestWaitSecs: RETRY_DEFAULT_LONGEST_WAIT_SECS } : null;
  }
  if (raw === null || typeof raw !== 'object' || Array.isArray(raw)) return null;
  const { times, longestWaitSecs } = raw as { times?: unknown; longestWaitSecs?: unknown };
  if (typeof times !== 'number' || !validTimes(times)) return null;
  if (longestWaitSecs === undefined) return { times, longestWaitSecs: RETRY_DEFAULT_LONGEST_WAIT_SECS };
  if (typeof longestWaitSecs !== 'number' || !validLongestWait(longestWaitSecs)) return null;
  return { times, longestWaitSecs };
}

export function validTimes(times: number): boolean {
  return Number.isInteger(times) && times >= 1 && times <= RETRY_MAX_TIMES;
}

export function validLongestWait(secs: number): boolean {
  return Number.isInteger(secs) && secs >= 1 && secs <= RETRY_MAX_LONGEST_WAIT_SECS;
}

/// Whether a node can take `_retry`, so the editor offers it only where
/// the compiler accepts it: not on a group, a loop or an included file,
/// nor on a trigger, an infra node, a node that answers its run's caller,
/// or one that calls no service. A node whose own library weft does not
/// see through is offered it all the same: the compiler's refusal carries
/// the line its author adds.
// SYNC: takesRetry <-> crates/weft-compiler/src/validate.rs check_retry, crates/weft-compiler/src/weft_compiler.rs retry_on_container_message
export function takesRetry(node: Pick<NodeInstance, 'nodeType' | 'features' | 'requiresInfra'> | undefined): boolean {
  if (!node || isContainerNodeType(node.nodeType) || isIncludeNodeType(node.nodeType)) return false;
  return !node.requiresInfra && !node.features?.isTrigger && !node.features?.answersCaller && !node.features?.pure;
}

/// The value to write for `policy`: the bare number when the longest
/// wait is the default one (`_retry: 3`), the record otherwise, and
/// `undefined` (remove the key) for no retry.
export function retryConfigValue(policy: RetryPolicy | null): number | RetryPolicy | undefined {
  if (!policy) return undefined;
  return policy.longestWaitSecs === RETRY_DEFAULT_LONGEST_WAIT_SECS ? policy.times : policy;
}

/// A wait as a person reads it: `750 ms`, `30 s`, `5 min`.
export function humanWait(waitMs: number): string {
  if (waitMs < 1_000) return `${waitMs} ms`;
  if (waitMs < 120_000) return `${Math.ceil(waitMs / 1_000)} s`;
  return `${Math.ceil(waitMs / 60_000)} min`;
}

/// What a firing between two tries says: which try failed, when the
/// next one comes, and why.
export function waitingLine(tried: RetryWait): string {
  return `try ${tried.attempt} of ${tried.tries} failed, next try in ${humanWait(tried.waitMs)}: ${tried.error}`;
}

/// What a firing with a failed try behind it says while it stands at
/// `status`: waiting for the next try, or running it. Nothing once it
/// ended: its own ending says how.
export function retryLine(status: string, tried: RetryWait | undefined): string | undefined {
  if (!tried) return undefined;
  if (status === 'waiting' || status === 'paused') return waitingLine(tried);
  if (status === 'running') return `try ${tried.attempt + 1} of ${tried.tries} (try ${tried.attempt} failed: ${tried.error})`;
  return undefined;
}
