<script lang="ts">
  // Edit a node's `_retry`: how many more times it is tried after a
  // failure that may pass by itself (a busy service, a network that
  // dropped), and the longest it waits before a try. Pure and
  // host-agnostic like `NodeTagsEditor`: it takes the current policy and
  // an `onChange`, and never touches config.

  import {
    RETRY_DEFAULT_LONGEST_WAIT_SECS,
    RETRY_MAX_LONGEST_WAIT_SECS,
    RETRY_MAX_TIMES,
    validLongestWait,
    validTimes,
    type RetryPolicy,
  } from '../../node-retry';

  let {
    policy,
    onChange,
  }: {
    policy: RetryPolicy | null;
    /// `null` turns the retry off.
    onChange: (next: RetryPolicy | null) => void;
  } = $props();

  let error = $state<string | null>(null);

  function setTimes(text: string) {
    const times = text.trim() === '' ? 0 : Number(text);
    if (times === 0) {
      error = null;
      onChange(null);
      return;
    }
    if (!validTimes(times)) {
      error = `Between 1 and ${RETRY_MAX_TIMES} more tries, or empty for none.`;
      return;
    }
    error = null;
    onChange({ times, longestWaitSecs: policy?.longestWaitSecs ?? RETRY_DEFAULT_LONGEST_WAIT_SECS });
  }

  function setLongestWait(text: string) {
    if (!policy) return;
    const secs = text.trim() === '' ? RETRY_DEFAULT_LONGEST_WAIT_SECS : Number(text);
    if (!validLongestWait(secs)) {
      error = `Between 1 second and ${RETRY_MAX_LONGEST_WAIT_SECS} (a day).`;
      return;
    }
    error = null;
    onChange({ times: policy.times, longestWaitSecs: secs });
  }

  const field =
    'w-20 rounded border border-zinc-200 bg-white px-2 py-1 text-xs text-zinc-700 placeholder-zinc-400 focus:border-indigo-400 focus:outline-none focus:ring-1 focus:ring-indigo-400';
</script>

<div class="flex flex-col gap-2">
  <label class="flex items-center justify-between gap-2 text-xs text-zinc-700">
    <span>More tries after a failure</span>
    <input
      class={field}
      type="number"
      min="0"
      max={RETRY_MAX_TIMES}
      placeholder="none"
      value={policy?.times ?? ''}
      onchange={(e) => setTimes(e.currentTarget.value)}
    />
  </label>
  {#if policy}
    <label class="flex items-center justify-between gap-2 text-xs text-zinc-700">
      <span>Longest wait before a try (s)</span>
      <input
        class={field}
        type="number"
        min="1"
        max={RETRY_MAX_LONGEST_WAIT_SECS}
        placeholder={String(RETRY_DEFAULT_LONGEST_WAIT_SECS)}
        value={policy.longestWaitSecs}
        onchange={(e) => setLongestWait(e.currentTarget.value)}
      />
    </label>
  {/if}
  {#if error}
    <p class="text-[10px] text-red-500">{error}</p>
  {:else}
    <p class="text-[10px] leading-tight text-zinc-400">
      Only a failure that may pass by itself is tried again: a busy service, a rate limit, a network that dropped.
      A wrong request fails at once. The wait starts at a second and doubles, and the run pauses during it.
    </p>
  {/if}
</div>
