<script lang="ts">
	import { retryLine } from '../../node-retry';
	import { Search } from '@lucide/svelte';
	import type { RunTerminal, NodeFiring } from '../../types';
	import { frameText, type FileEditWire, type BusInspectorEvent, type BusMeta, type CorruptionSite, type Frame, type LoopInspectorEvent, type ValueRef } from '../../../../protocol';
	import { displayStatus, getStatusIcon, skipReasonText } from '../../utils/status';
	import { shortRunId } from '../../../../run-id';
	import { busClosedLine, busLeftLine, formatClockTime, formatStreamBody } from '../../utils/stream-log';
	import PayloadCards from './PayloadCards.svelte';
	import { runValues } from '../../utils/run-values.svelte';
	import { refKey } from '../../utils/value-ref';
	import { outputWeightNote } from '../../utils/output-weight';
	import CopyButton from '../ui/CopyButton.svelte';
	import * as Dialog from '../ui/dialog';

	let {
		firings = [],
		busLogs = [],
		journalCorruptions = [],
		runTags = [],
		runTerminal = undefined,
		loopEvents = [],
		label = 'Node',
	}: {
		firings: NodeFiring[];
		busLogs?: Array<{ busId: string; events: BusInspectorEvent[]; meta?: BusMeta }>;
		journalCorruptions?: Array<{ site: CorruptionSite; reason: string }>;
		/// The tags the RUN put on itself (`ctx.tag_run`), the
		/// same for every node of the run. Shown in the footer so a
		/// person can see what a sibling's `ctx.stop_tagged` would
		/// select this run by.
		runTags?: string[];
		/// How the RUN ended, the same for every node of the run. The
		/// footer names a cancel's cause from it: a sibling's stop by
		/// tag shows the run and the tag (the structured cause), any
		/// other cancel shows its reason text.
		runTerminal?: RunTerminal;
		/// Loop lifecycle events for the loop group this inspector
		/// belongs to. Empty for non-loop nodes (ordinary groups and
		/// catalog nodes). The inspector renders a per-instance card
		/// keyed by `(groupId, parentFrames)` so nested loops and
		/// parallel sibling iterations each get their own section.
		loopEvents?: LoopInspectorEvent[];
		label: string;
	} = $props();

	let corruptionsOpen = $state(false);

	/// Pretty-print a payload for the IRC `from: <text>` line. Strings
	/// render verbatim (the demo uses string payloads); other JSON
	/// values render as compact JSON. Wire payloads arrive as parsed
	/// JSON so `JSON.stringify` cannot fail on the data path; a circular
	/// reference would mean the wire was corrupted upstream, and the
	/// user wants to see that loud rather than have it stringified.
	// The bus panel and the caller panel show the same kind of line and
	// obey the same rules about saying what was really sent, so those
	// rules live in one place (`utils/stream-log`) and both read them.
	const formatBusTime = formatClockTime;

	/// Short human label for a bus id ("bus #" + first 4 chars of the
	/// uuid). The full id is just noise in the header; the first chars
	/// are enough to tell two buses apart in the rare case a node has
	/// more than one.
	function shortBusId(busId: string): string {
		return `bus ${busId.slice(0, 4)}`;
	}

	/// Short label that names the bus mode for the panel header. Empty
	/// string for journaled (the default; no badge clutter), `[ephemeral]`
	/// otherwise. Ephemeral panels render per-window rollup lines
	/// (count + bytes per sender/kind) instead of message payloads, so
	/// the header tag tells the user up front why.
	function modeBadge(meta: BusMeta | undefined): string {
		if (!meta) return '';
		return meta.ephemeral ? ' [ephemeral]' : '';
	}

	/// Format one message-kind line for either the on-screen IRC panel
	/// or the copy-text. A JSON payload renders its value (which may
	/// legitimately be null); a message the journal did not write down
	/// renders its size instead, which is all there is to show.
	function formatMessageBody(event: BusInspectorEvent & { kind: 'message' }): string {
		return formatStreamBody(event.payload, event.payloadByteSize, event.trimmed, event.msgKind);
	}

	/// Format an ephemeral window's rollup line: what flew in one
	/// journal-aggregation window, without the payloads (they never
	/// reached the journal).
	function formatWindowBody(event: BusInspectorEvent & { kind: 'window' }): string {
		return event.totals
			.map((t) => `${t.count} ${t.msgKind} message${t.count === 1 ? '' : 's'} (${t.bytes} bytes) from ${t.from}`)
			.join(', ');
	}

	/// Linearize every bus log into copy-friendly text. Output mirrors
	/// what the on-screen IRC panels render: one section per bus, each
	/// section headed by the short bus id (with mode badge), each line
	/// prefixed with the same `HH:MM:SS` stamp the panel shows. Returns
	/// `null` when there are no buses on this firing (so `fullCopyText`
	/// can skip the section header entirely).
	function formatBusLogsForCopy(
		logs: Array<{ busId: string; events: BusInspectorEvent[]; meta?: BusMeta }> | undefined,
	): string | null {
		if (!logs || logs.length === 0) return null;
		const sections = logs.map(({ busId, events, meta }) => {
			const header = `[${shortBusId(busId)}${modeBadge(meta)}]`;
			if (events.length === 0) return `${header}\n(no traffic yet)`;
			const lines = events.map((e) => {
				const ts = formatBusTime(e.atUnix);
				if (e.kind === 'joined') return `${ts}  * ${e.name} joined`;
				if (e.kind === 'left') return `${ts}  ${busLeftLine(e.name, e.end).text}`;
				if (e.kind === 'closed') return `${ts}  ${busClosedLine(e.end).text}`;
				if (e.kind === 'window') return `${ts}  * ${formatWindowBody(e)}`;
				return `${ts}  ${e.from}: ${formatMessageBody(e)}`;
			});
			return [header, ...lines].join('\n');
		});
		return sections.join('\n\n');
	}

	/// Group loop events by their parentFrames stack so nested or
	/// parallel-sibling loop instances each render under their own
	/// card. Key is the JSON-stringified parentFrames; the events
	/// within preserve arrival order.
	function groupLoopEventsByInstance(
		events: LoopInspectorEvent[],
	): Array<{ key: string; parentFrames: Frame[]; events: LoopInspectorEvent[] }> {
		const byKey = new Map<string, { parentFrames: Frame[]; events: LoopInspectorEvent[] }>();
		for (const ev of events) {
			const key = JSON.stringify(ev.parentFrames);
			let bucket = byKey.get(key);
			if (!bucket) {
				bucket = { parentFrames: ev.parentFrames, events: [] };
				byKey.set(key, bucket);
			}
			bucket.events.push(ev);
		}
		return Array.from(byKey.entries()).map(([key, v]) => ({ key, ...v }));
	}

	/// The versions one file edit moved between: `v4 → v5`, or `→ v5`
	/// for an overwrite that never read the file first.
	function fileEditVersions(edit: FileEditWire): string {
		return edit.fromVersion === null ? `→ v${edit.toVersion}` : `v${edit.fromVersion} → v${edit.toVersion}`;
	}

	/// How one diff line reads: added, removed, a block header, the note
	/// saying what was cut, or plain context.
	function diffLineClass(line: string): string {
		if (line.startsWith('+')) return 'text-green-700 bg-green-50';
		if (line.startsWith('-')) return 'text-red-700 bg-red-50';
		if (line.startsWith('@@')) return 'text-purple-600';
		if (line.startsWith('... ')) return 'text-zinc-400 italic';
		return 'text-zinc-600';
	}

	/// The file edits for the copy text, one section per edit. `null`
	/// when the firing edited no file.
	function formatFileEditsForCopy(edits: FileEditWire[] | undefined): string | null {
		if (!edits || edits.length === 0) return null;
		return edits.map((e) => `${e.filename} (${fileEditVersions(e)})\n${e.diff}`).join('\n');
	}

	/// Linearize the loop activity for the copy text, one section per
	/// loop instance, mirroring the on-screen cards. `null` when this
	/// firing had no loop (so the section is skipped entirely).
	function formatLoopEventsForCopy(events: LoopInspectorEvent[]): string | null {
		if (events.length === 0) return null;
		return groupLoopEventsByInstance(events)
			.map((inst) =>
				[`[${parentFramesLabel(inst.parentFrames)}]`, ...inst.events.map(loopEventLine)].join('\n'),
			)
			.join('\n\n');
	}

	/// The values shown, as the copy text and the copy buttons carry
	/// them; null when there are none (yet).
	function shownJson(shown: { values: Record<string, unknown>; reading: boolean } | undefined): string | null {
		if (!shown || shown.reading || Object.keys(shown.values).length === 0) return null;
		return JSON.stringify(shown.values, null, 2);
	}

	/// How an input port got its value when no node of this run made
	/// it: a value the run was given (handed to this input, or sent by a
	/// node upstream standing in for itself), or a value reused from the
	/// seed run. `null` for an ordinary wired value. `short` cuts the
	/// origin run's id to what the banner shows; the copy text keeps the
	/// whole id.
	function portOrigin(
		firing: {
			providedPorts?: string[];
			inheritedPorts?: Record<string, string>;
		},
		port: string,
		short: boolean,
	): string | null {
		const origin = firing.inheritedPorts?.[port];
		const how = firing.providedPorts?.includes(port)
			? 'given to the run'
			: origin
				? 'reused input'
				: null;
		if (!how) return null;
		return origin ? `${how} from run ${short ? shortRunId(origin) : origin}` : how;
	}

	/// How an output came out too heavy for a wire, or nearly.
	function weightNote(firing: NodeFiring, port: string): string | undefined {
		const weight = firing.outputWeights?.[port];
		return weight && outputWeightNote(port, weight);
	}

	function parentFramesLabel(frames: Frame[]): string {
		if (!frames || frames.length === 0) return 'root';
		return frames.map(frameText).join(' / ');
	}

	function loopEventLine(ev: LoopInspectorEvent): string {
		// Exhaustive switch over the closed union: a new Rust-side
		// variant added to LoopInspectorEvent without a matching case
		// here is a TS compile error, not a silent blank line.
		switch (ev.kind) {
			case 'instantiated':
				return `instantiated (${ev.parallel ? 'parallel' : 'sequential'}, ${
					ev.iterCap === null ? 'uncapped' : `cap ${ev.iterCap}`
				})`;
			case 'iteration_launched':
				return `iter ${ev.index} launched`;
			case 'out_fired': {
				const v = ev.doneVote;
				const tail = v === true ? ' (done=true)' : '';
				return `iter ${ev.index} completed${tail}`;
			}
			case 'terminated':
				return `terminated: ${ev.reason}`;
		}
	}

	let selectedIndex = $state(0);
	let open = $state(false);

	// Auto-follow the newest run ONLY while the user is pinned to the latest.
	// The old effect force-snapped selectedIndex to count-1 on EVERY new run,
	// which yanked the user back to the newest mid-read whenever a run streamed in.
	// `pinnedToLatest` stays true while they're viewing the last item (so a new one
	// follows) and flips false the moment they navigate to an older one (so their
	// place is held); navigating back to the last re-pins.
	let pinnedToLatest = $state(true);
	const count = $derived(firings.length);
	$effect(() => {
		// Clamp UNCONDITIONALLY, not only when pinned: if `firings` shrinks
		// (a reload resetting the list) while the user is viewing an older one
		// unpinned, `selectedIndex` could point past the end and `selected`
		// would go undefined. Snap to the latest when pinned; otherwise just
		// keep the index inside range.
		if (count === 0) return;
		if (pinnedToLatest) selectedIndex = count - 1;
		else if (selectedIndex > count - 1) selectedIndex = count - 1;
	});
	function goToIndex(i: number): void {
		selectedIndex = i;
		pinnedToLatest = i >= count - 1;
	}
	const selected = $derived(firings[selectedIndex]);
	/// The values the open inspector shows, read back from the run's
	/// record while it is open (a firing's events name them by where the
	/// record keeps them), and let go of once it closes or shows another.
	const inputShown = $derived(open && selected ? runValues.shownPorts(selected.input) : undefined);
	const outputShown = $derived(open && selected ? runValues.shownPorts(selected.output) : undefined);
	/// The references the inspector shows now, by `refKey`. Every event of
	/// the firing rebuilds its row, so only what the new selection no
	/// longer shows is let go of: a value still shown stays read.
	const held = new Map<string, ValueRef>();
	$effect(() => {
		const showing = new Map<string, ValueRef>();
		if (open && selected) {
			for (const at of [...Object.values(selected.input ?? {}), ...Object.values(selected.output ?? {})]) showing.set(refKey(at), at);
		}
		runValues.release([...held].filter(([key]) => !showing.has(key)).map(([, at]) => at));
		held.clear();
		for (const [key, at] of showing) held.set(key, at);
	});
	$effect(() => () => runValues.release(held.values()));

	// The stamps are the journal's, in whole seconds, so the readout
	// claims no finer resolution than the data has.
	function formatDuration(startMs: number, endMs?: number): string {
		if (!endMs) return 'running...';
		const secs = Math.round((endMs - startMs) / 1000);
		if (secs < 1) return '<1s';
		if (secs < 60) return `${secs}s`;
		return `${Math.floor(secs / 60)}m ${secs % 60}s`;
	}

	function formatCost(usd: number): string {
		if (usd === 0) return '$0';
		if (usd < 0.001) return `$${usd.toFixed(6)}`;
		if (usd < 0.01) return `$${usd.toFixed(4)}`;
		return `$${usd.toFixed(2)}`;
	}

	/// The firing's cost line, honest about unresolved records: a firing
	/// with only an unknown cost says "unknown" (never looks free), one
	/// mixing resolved and unknown records says both, and the line names
	/// whose key spent. Empty = no cost.
	function costLabel(firing: {
		costUsd: number;
		costUnknown?: boolean;
		inheritedFrom?: string;
		inheritedCostUsd?: number;
		inheritedCostUnknown?: boolean;
		credentialOwner?: import('../../../../protocol').CredentialOwnerKind | 'mixed';
	}): string {
		let amount: string;
		if (firing.costUnknown) {
			amount = firing.costUsd > 0 ? `${formatCost(firing.costUsd)} + unknown` : 'cost unknown';
		} else if (firing.costUsd > 0) {
			amount = formatCost(firing.costUsd);
		} else {
			return '';
		}
		const origin =
			firing.credentialOwner === 'author'
				? ' (own key)'
				: firing.credentialOwner === 'instance'
					? " (instance's key)"
					: firing.credentialOwner === 'platform'
						? ' (platform key)'
						: firing.credentialOwner === 'mixed'
							? ' (mixed keys)'
							: '';
		if (firing.inheritedFrom) return amount + origin + ' (reused, no new charge)';
		const reused = firing.inheritedCostUsd ?? 0;
		if (reused > 0 || firing.inheritedCostUnknown) {
			const historical = firing.inheritedCostUnknown
				? (reused > 0 ? formatCost(reused) + ' + unknown' : 'unknown cost')
				: formatCost(reused);
			return amount + origin + '; includes ' + historical + ' reused';
		}
		return amount + origin;
	}

	/// A short label for one firing so the user can correlate it across
	/// nodes when following a single pulse. The record's `framesKey` is
	/// the frame stack serialized as JSON. Renders
	/// e.g. `frames 5·2`; empty when the firing is at the root frame stack.
	function firingLabel(framesKey: string | undefined): string {
		if (!framesKey) return '';
		// framesKey is JSON produced by the engine; a parse failure
		// means the wire shape drifted, which the user wants to see.
		const frames = JSON.parse(framesKey) as Frame[];
		if (frames.length === 0) return '';
		return frames.map(frameText).join('/');
	}
</script>

<!-- Inline: navigator + inspect button. Render inside the node header. -->
{#if count > 1}
	{@const selFiring = firings[selectedIndex]}
	{@const statusColor = selFiring?.status === 'failed' ? 'text-red-500' : selFiring?.status === 'completed' ? 'text-green-600' : selFiring?.status === 'running' ? 'text-blue-500' : 'text-muted-foreground'}
	{@const firing = firingLabel(selFiring?.framesKey)}
	<div class="inline-flex items-center gap-0.5 ml-1.5 text-[9px] select-none {statusColor}" title={firing}>
		<button class="px-0.5 hover:text-foreground disabled:opacity-30 transition-colors" disabled={selectedIndex === 0} onclick={(e) => { e.stopPropagation(); goToIndex(Math.max(0, selectedIndex - 1)); }}>‹</button>
		<span class="font-mono tabular-nums">{selectedIndex + 1}/{count}</span>
		{#if firing}<span class="font-mono opacity-70">{firing}</span>{/if}
		<button class="px-0.5 hover:text-foreground disabled:opacity-30 transition-colors" disabled={selectedIndex >= count - 1} onclick={(e) => { e.stopPropagation(); goToIndex(Math.min(count - 1, selectedIndex + 1)); }}>›</button>
	</div>
{/if}
{#if count > 0}
	<button
		class="w-5 h-5 flex items-center justify-center rounded hover:bg-black/5 cursor-pointer transition-colors text-zinc-400 nodrag"
		onclick={(e) => { e.stopPropagation(); open = true; }}
		title="Inspect run"
	>
		<Search class="w-3 h-3" />
	</button>
{/if}

<!-- Modal -->
{#if selected}
{@const inputJson = shownJson(inputShown)}
{@const outputJson = shownJson(outputShown)}
{@const inheritedText = selected.inheritedFrom
	? `Inherited from run ${selected.inheritedFrom}: this firing was reused, not run again`
	: ''}
{@const statusText = selected.error ?? (selected.status === 'completed' ? 'Completed successfully' : displayStatus(selected.status))}
{@const detailsText = [inheritedText, statusText].filter(Boolean).join('\n')}
{@const portOriginsText = Object.keys(selected.input ?? {})
	.map((port) => [port, portOrigin(selected, port, false)] as const)
	.filter(([, origin]) => origin)
	.map(([port, origin]) => `${port}: ${origin}`)
	.join('\n')}
{@const closedPortsText = (selected.closedPorts && selected.closedPorts.length > 0)
	? selected.closedPorts.map((p) => `${p}: (closed)`).join('\n')
	: null}
{@const weightsText = Object.keys(selected.outputWeights ?? {})
	.map((port) => `${port}: ${weightNote(selected, port)}`)
	.join('\n')}
{@const inputSection = [inputJson, portOriginsText, closedPortsText].filter(Boolean).join('\n') || '(none)'}
{@const busSection = formatBusLogsForCopy(busLogs)}
{@const loopSection = formatLoopEventsForCopy(loopEvents)}
{@const fileEditSection = formatFileEditsForCopy(selected.fileEdits)}
<!-- The copy text reads in the same order as the modal: values first,
     then everything about how the firing went. -->
{@const fullCopyText = [
	`--- Input ---`, inputSection, ``,
	`--- Output ---`, [outputJson, weightsText].filter(Boolean).join('\n') || '(none)', ``,
	`--- Details ---`, detailsText, ``,
	...(busSection ? [`--- Bus Communication ---`, busSection, ``] : []),
	...(loopSection ? [`--- Loop Activity ---`, loopSection, ``] : []),
	...(fileEditSection ? [`--- Files Edited ---`, fileEditSection, ``] : []),
	`Status: ${selected.status} | Duration: ${formatDuration(selected.startedAt, selected.completedAt)}${costLabel(selected) ? ` | Cost: ${costLabel(selected)}` : ''} | ${new Date(selected.startedAt).toLocaleString()} | ${selected.id}`,
].join('\n')}
<Dialog.Root bind:open>
	<Dialog.Content class="sm:max-w-[92vw] w-[92vw] min-w-[min(48rem,94vw)] h-[85vh] max-h-[85vh] overflow-hidden p-0 gap-0 [&>button:last-child]:hidden nodrag nopan flex flex-col">
		<div class="flex items-center justify-between px-4 py-2.5 border-b border-zinc-200 shrink-0">
			<div class="flex items-center gap-3">
				<span class="{selected.status === 'failed' ? 'text-red-600' : selected.status === 'completed' ? 'text-green-600' : 'text-zinc-500'}">{getStatusIcon(selected.status)}</span>
				<span class="text-sm font-semibold text-zinc-800">{label}</span>
				{#if count > 1}
					<div class="flex items-center gap-1 text-xs text-zinc-500">
						<button class="px-1 hover:text-zinc-800 disabled:opacity-30" disabled={selectedIndex === 0} onclick={() => { goToIndex(Math.max(0, selectedIndex - 1)); }}>‹</button>
						<span class="font-mono tabular-nums">{selectedIndex + 1}/{count}</span>
						<button class="px-1 hover:text-zinc-800 disabled:opacity-30" disabled={selectedIndex >= count - 1} onclick={() => { goToIndex(Math.min(count - 1, selectedIndex + 1)); }}>›</button>
						{#if firingLabel(selected?.framesKey)}
							<span class="ml-1 font-mono text-zinc-400">{firingLabel(selected?.framesKey)}</span>
						{/if}
					</div>
				{/if}
			</div>
			<div class="flex items-center gap-2">
				<CopyButton text={fullCopyText} />
				<button
					class="w-6 h-6 flex items-center justify-center rounded hover:bg-zinc-100 text-zinc-400 hover:text-zinc-700 transition-colors"
					onclick={() => open = false}
				>✕</button>
			</div>
		</div>

		<!-- Top half: what went in, left; what came out, right. Nothing
		     else competes for that space, because reading the values is
		     what the inspector is for. Everything else stacks below. -->
		<div class="grid grid-cols-2 min-h-0 overflow-hidden flex-1 divide-x divide-zinc-200">
			<div class="flex flex-col min-h-0">
				<div class="flex items-center justify-between px-3 py-1.5 bg-zinc-50 border-b border-zinc-200 shrink-0">
					<span class="text-[10px] font-medium text-zinc-500 uppercase tracking-wider">Input</span>
					{#if inputJson}
						<CopyButton text={inputJson} />
					{/if}
				</div>
				<div class="overflow-auto flex-1 p-2.5 bg-zinc-50/40">
					<PayloadCards
						payload={inputShown?.values}
						closedPorts={selected.closedPorts ?? []}
						errors={inputShown?.errors}
						noteFor={(port) => inputShown?.gone[port] ?? portOrigin(selected, port, true) ?? undefined}
						empty={inputShown?.reading ? 'Reading...' : 'No input data'}
					/>
				</div>
			</div>

			<div class="flex flex-col min-h-0">
				<div class="flex items-center justify-between px-3 py-1.5 bg-zinc-50 border-b border-zinc-200 shrink-0">
					<span class="text-[10px] font-medium text-zinc-500 uppercase tracking-wider">Output</span>
					{#if outputJson}
						<CopyButton text={outputJson} />
					{/if}
				</div>
				<div class="overflow-auto flex-1 p-2.5 bg-zinc-50/40">
					<PayloadCards
						payload={outputShown?.values}
						errors={outputShown?.errors}
						noteFor={(port) => outputShown?.gone[port] ?? weightNote(selected, port)}
						empty={outputShown?.reading ? 'Reading...' : 'No output'}
					/>
				</div>
			</div>
		</div>

		<!-- Everything that is NOT a value, stacked in reading order and
		     bounded: details first, then whatever this firing had (a
		     bus, a loop, corrupted rows). Capped and scrollable so a
		     chatty bus can never squeeze the values out of the top. -->
		<div class="shrink-0 max-h-[45%] overflow-auto border-t border-zinc-200 bg-white">
		<!-- Details. A line, not a column: on a completed firing it says
		     one word, and a third of the modal was being spent on it.
		     It only grows when something went wrong, and then it is the
		     first thing under the values. -->
		<div class="px-4 py-2 space-y-2">
			{#if selected.inheritedFrom}
				<div class="rounded-md border border-sky-200 bg-sky-50 p-2.5 text-[11px] text-sky-800">
					Inherited from run <span class="font-mono">{shortRunId(selected.inheritedFrom)}</span>: this firing was reused, not run again.
				</div>
			{/if}
			{#if retryLine(selected.status, selected.retry)}
				<div class="rounded-md border border-amber-200 bg-amber-50 p-2.5 text-[11px] text-amber-800">
					{retryLine(selected.status, selected.retry)}
				</div>
			{/if}
			{#if selected.error}
				<div class="rounded-md border border-red-200 bg-red-50 p-2.5">
					<div class="text-[10px] font-semibold text-red-700 mb-1">Error</div>
					<pre class="m-0 text-[11px] text-red-600 whitespace-pre-wrap break-words font-mono max-h-48 overflow-auto">{selected.error}</pre>
				</div>
			{:else if selected.status === 'completed'}
				<div class="flex items-center gap-1.5 text-[11px] text-green-600">
					<span>{getStatusIcon('completed')}</span> Completed successfully
				</div>
			{:else if selected.status === 'running' || selected.status === 'waiting'}
				<div class="text-[11px] text-blue-600 animate-pulse">
					{selected.status === 'waiting' ? 'Waiting for input...' : 'Running...'}
				</div>
			{:else if selected.status === 'paused'}
				<div class="text-[11px] text-zinc-500">Paused with its run: it waits on nothing of its own and carries on when the run does</div>
			{:else if selected.status === 'skipped'}
				<div class="text-[11px] text-zinc-500">Skipped: {skipReasonText(selected.skipReason)}</div>
			{:else}
				<div class="text-[11px] text-zinc-500">{displayStatus(selected.status)}</div>
			{/if}
		</div>

		<!-- Bus communication section. One scrollable IRC-style panel
		     per bus this node participated in. Hidden entirely when
		     the node has touched no bus. Works on replay because the
		     events come from the journal-projected `DispatcherEvent`
		     stream the host feeds to the webview either way. -->
		{#if busLogs.length > 0}
			<div class="border-t border-zinc-200 bg-zinc-50/50">
				<div class="px-4 py-1.5 text-[10px] font-medium text-zinc-400 uppercase tracking-wider">
					Bus Communication
				</div>
				<div class="grid gap-2 px-3 pb-3" style="grid-template-columns: repeat({Math.min(busLogs.length, 2)}, minmax(0, 1fr));">
					{#each busLogs as { busId, events, meta } (busId)}
						<div class="flex flex-col border border-zinc-200 rounded bg-white overflow-hidden">
							<div class="flex items-center justify-between px-2 py-1 border-b border-zinc-200 bg-zinc-50">
								<span class="text-[10px] font-mono text-zinc-500">{shortBusId(busId)}{modeBadge(meta)}</span>
								<span class="text-[9px] text-zinc-400">{events.length} {events.length === 1 ? 'line' : 'lines'}</span>
							</div>
							<div class="overflow-auto font-mono text-[11px] leading-tight px-2 py-1 max-h-40 min-h-16">
								{#if events.length === 0}
									<div class="text-zinc-400 italic">(no traffic yet)</div>
								{:else}
									{#each events as e, idx (idx)}
										<div class="flex items-baseline gap-1.5">
											<span class="text-[9px] text-zinc-300 tabular-nums shrink-0">{formatBusTime(e.atUnix)}</span>
											{#if e.kind === 'joined'}
												<span class="text-emerald-600">* {e.name} joined</span>
											{:else if e.kind === 'left'}
												{@const leftLine = busLeftLine(e.name, e.end)}
												<span class="{leftLine.failed ? 'text-red-600 break-words' : 'text-zinc-400'}">{leftLine.text}</span>
											{:else if e.kind === 'closed'}
												{@const closedLine = busClosedLine(e.end)}
												<span class="{closedLine.failed ? 'text-red-600 break-words' : 'text-zinc-400'} italic">{closedLine.text}</span>
											{:else if e.kind === 'window'}
												<span class="text-zinc-500 italic">* {formatWindowBody(e)}</span>
											{:else}
												<span class="text-blue-700 shrink-0">{e.from}:</span>
												<span class="text-zinc-800 break-words">{formatMessageBody(e)}</span>
											{/if}
										</div>
									{/each}
								{/if}
							</div>
						</div>
					{/each}
				</div>
			</div>
		{/if}

		{#if loopEvents.length > 0}
			{@const loopInstances = groupLoopEventsByInstance(loopEvents)}
			<div class="border-t border-zinc-200 bg-zinc-50/50">
				<div class="px-4 py-1.5 text-[10px] font-medium text-zinc-400 uppercase tracking-wider">
					Loop Activity
				</div>
				<div class="grid gap-2 px-3 pb-3" style="grid-template-columns: repeat({Math.min(loopInstances.length, 2)}, minmax(0, 1fr));">
					{#each loopInstances as inst (inst.key)}
						<div class="flex flex-col border border-zinc-200 rounded bg-white overflow-hidden">
							<div class="flex items-center justify-between px-2 py-1 border-b border-zinc-200 bg-zinc-50">
								<span class="text-[10px] font-mono text-purple-600">{parentFramesLabel(inst.parentFrames)}</span>
								<span class="text-[9px] text-zinc-400">{inst.events.length} {inst.events.length === 1 ? 'event' : 'events'}</span>
							</div>
							<div class="overflow-auto font-mono text-[11px] leading-tight px-2 py-1 max-h-40 min-h-16">
								{#each inst.events as ev, idx (idx)}
									<div class="flex items-baseline gap-1.5">
										<span class="text-zinc-800 break-words">{loopEventLine(ev)}</span>
									</div>
								{/each}
							</div>
						</div>
					{/each}
				</div>
			</div>
		{/if}

		<!-- Files edited: one entry per change this firing made to a
		     stored file, with the versions it moved between and the
		     readable diff the journal kept (already cut to a readable
		     size, so it always fits a scroll box). -->
		{#if selected.fileEdits && selected.fileEdits.length > 0}
			<div class="border-t border-zinc-200 bg-zinc-50/50">
				<div class="px-4 py-1.5 text-[10px] font-medium text-zinc-400 uppercase tracking-wider">
					Files edited
				</div>
				<div class="flex flex-col gap-2 px-3 pb-3">
					{#each selected.fileEdits as edit (`${edit.key}:${edit.toVersion}`)}
						<div class="flex flex-col border border-zinc-200 rounded bg-white overflow-hidden">
							<div class="flex items-center justify-between px-2 py-1 border-b border-zinc-200 bg-zinc-50">
								<span class="text-[10px] font-mono text-zinc-600 truncate">{edit.filename}</span>
								<span class="text-[9px] font-mono text-zinc-400 shrink-0">{fileEditVersions(edit)}</span>
							</div>
							<div class="overflow-auto font-mono text-[11px] leading-tight py-1 max-h-60">
								{#each edit.diff.split('\n').filter((l, i, all) => l !== '' || i < all.length - 1) as line, idx (idx)}
									<div class="px-2 whitespace-pre {diffLineClass(line)}">{line}</div>
								{/each}
							</div>
						</div>
					{/each}
				</div>
			</div>
		{/if}

		{#if journalCorruptions.length > 0}
			<div class="px-4 py-1.5 border-t border-zinc-200 bg-zinc-50 text-[10px] text-zinc-500 shrink-0">
				<button
					type="button"
					class="flex items-center gap-1.5 text-zinc-500 hover:text-zinc-700 transition-colors"
					onclick={() => (corruptionsOpen = !corruptionsOpen)}
					aria-expanded={corruptionsOpen}
					aria-controls="journal-corruptions-list"
				>
					<span class="text-zinc-400">{corruptionsOpen ? '▾' : '▸'}</span>
					<span>{journalCorruptions.length} journal row{journalCorruptions.length === 1 ? '' : 's'} corrupted</span>
				</button>
				{#if corruptionsOpen}
					<div id="journal-corruptions-list" class="mt-1 pl-4 space-y-0.5 font-mono text-zinc-500">
						{#each journalCorruptions as c}
							<div><span class="text-zinc-400">{c.site}:</span> {c.reason}</div>
						{/each}
					</div>
				{/if}
			</div>
		{/if}

		</div>

		<div class="flex items-center gap-4 px-4 py-1.5 border-t border-zinc-200 bg-zinc-50 text-[10px] text-zinc-500 shrink-0">
			<span class="font-medium {selected.status === 'failed' ? 'text-red-600' : selected.status === 'completed' ? 'text-green-600' : ''}">{selected.status}</span>
			<span class="font-mono">{formatDuration(selected.startedAt, selected.completedAt)}</span>
			{#if costLabel(selected)}
				<span class="font-mono">{costLabel(selected)}</span>
			{/if}
			<span>{new Date(selected.startedAt).toLocaleString()}</span>
			{#if runTags.length > 0}
				<span class="font-mono" title="Tags the run put on itself (ctx.tag_run)">tags: {runTags.join(', ')}</span>
			{/if}
			{#if runTerminal?.state === 'cancelled'}
				{#if runTerminal.cause?.kind === 'run'}
					<!-- The structured cause: the run that asked is a run a
					     person can look up, the tag is what it matched on
					     (none when that run took this one's triggers down). -->
					{#if runTerminal.cause.tag !== undefined}
						<span title="Stopped by run {runTerminal.cause.by} (a sibling run's stop_tagged)">
							stopped by run <span class="font-mono">{shortRunId(runTerminal.cause.by)}</span> on tag <span class="font-mono">{runTerminal.cause.tag}</span>
						</span>
					{:else}
						<span title="Stopped by run {runTerminal.cause.by}, which took this run's triggers down">
							stopped by run <span class="font-mono">{shortRunId(runTerminal.cause.by)}</span>, which took its triggers down
						</span>
					{/if}
				{:else if runTerminal.reason}
					<span title="How this run ended (the cancel's cause)">ended: {runTerminal.reason}</span>
				{/if}
			{/if}
		</div>
	</Dialog.Content>
</Dialog.Root>
{/if}
