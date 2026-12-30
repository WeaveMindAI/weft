<script lang="ts">
	/// The retry badge: a node's `_retry`, drawn on the right edge under
	/// the error dock, because it answers the question that dock raises
	/// (what happens when this node fails). Unset, it is a faint small
	/// circular arrow that only offers the editor; set, it is a pill
	/// with the number of extra tries. During a run it reads the try the
	/// node is on.
	import { RETRY_CONFIG_KEY, type RetryPolicy } from '../../node-retry';

	let { top, policy, line, onEdit }: {
		/// Distance from the top of the node, in pixels.
		top: number;
		/// The node's `_retry`, `null` when it sets none.
		policy: RetryPolicy | null;
		/// What the latest firing says of its tries, while it is between
		/// two or on a later one.
		line?: string;
		/// Open the retry editor at the pointer. Absent on a read-only
		/// view, where the badge only shows.
		onEdit?: (at: { x: number; y: number }) => void;
	} = $props();

	/// The amber the graph uses for what the runtime decides (the gate).
	const COLOR = '#f59e0b';

	const title = $derived(
		line ??
			(policy
				? `${RETRY_CONFIG_KEY}: tried up to ${policy.times} more time${policy.times === 1 ? '' : 's'} after a failure that may pass by itself, waiting at most ${policy.longestWaitSecs} s before a try`
				: `${RETRY_CONFIG_KEY}: not set. A failure of this node is final. Click to have it tried again`),
	);
</script>

{#if policy || onEdit}
	<button
		type="button"
		class="retry-badge nodrag nopan {policy ? 'set' : 'unset'} {line ? 'trying' : ''}"
		style="top: {top}px; --retry-color: {COLOR};"
		{title}
		aria-label={title}
		disabled={!onEdit}
		onclick={(e) => { e.stopPropagation(); onEdit?.({ x: e.clientX, y: e.clientY }); }}
	>
		<svg width="9" height="9" viewBox="0 0 12 12" aria-hidden="true">
			<path d="M10 6a4 4 0 1 1-1.3-2.95" fill="none" stroke="currentColor" stroke-width="1.6" stroke-linecap="round" />
			<path d="M9.6 1.2v2.6H7" fill="none" stroke="currentColor" stroke-width="1.6" stroke-linecap="round" stroke-linejoin="round" />
		</svg>
		{#if policy}<span>{policy.times}</span>{/if}
	</button>
{/if}

<style>
	.retry-badge {
		position: absolute;
		right: -9px;
		z-index: 6;
		display: flex;
		align-items: center;
		gap: 2px;
		height: 14px;
		padding: 0 4px;
		border-radius: 9999px;
		font-size: 9px;
		font-weight: 600;
		line-height: 1;
		cursor: pointer;
	}
	.retry-badge:disabled {
		cursor: default;
	}
	.retry-badge.set {
		color: white;
		background: var(--retry-color);
		border: 1px solid var(--retry-color);
	}
	/* Unset: small and faint, there for whoever looks for it. */
	.retry-badge.unset {
		right: -6px;
		padding: 0 2px;
		color: #a1a1aa;
		background: white;
		border: 1px solid #e4e4e7;
		opacity: 0.45;
	}
	.retry-badge.unset:hover {
		opacity: 1;
		color: var(--retry-color);
		border-color: var(--retry-color);
	}
	.retry-badge.trying {
		box-shadow: 0 0 0 2px color-mix(in srgb, var(--retry-color) 35%, transparent);
	}
</style>
