<script lang="ts">
	import { SvelteFlowProvider } from "@xyflow/svelte";
	import ProjectEditorInner from "./ProjectEditorInner.svelte";
	import type { ProjectDefinition } from "../../types";
	import type { RunCheck, SourceLocation } from "../../../../protocol";

	// The bound inner instance's public API this wrapper forwards. Typed (not
	// `any`) so a signature drift between wrapper and inner is a compile error,
	// the arity bug this interface was added to prevent.
	interface InnerApi {
		flushAllPendingSaves(): void;
		applyExternalSource(project: ProjectDefinition, weftCode: string, layoutCode: string): void;
		setCodeEditTouched(): void;
		setGraphLogicLock(locked: boolean, reason?: string): void;
	}
	let inner: InnerApi | undefined = $state();

	/// Flush every pending debounced save. Called by App.svelte
	/// before posting runProject so the host sees the user's
	/// freshest edits in the build.
	export function flushAllPendingSaves(): void {
		inner?.flushAllPendingSaves();
	}

	export function applyExternalSource(project: ProjectDefinition, weftCode: string, layoutCode: string): void {
		inner?.applyExternalSource(project, weftCode, layoutCode);
	}

	/// An external change landed on the watched `.weft` doc: slide the editor's
	/// 1s auto-lock forward (source-mutating graph gestures pause).
	export function setCodeEditTouched(): void {
		inner?.setCodeEditTouched();
	}

	/// Engage/release the explicit graph-logic lock (AI assistant, UI toggle).
	export function setGraphLogicLock(locked: boolean, reason?: string): void {
		inner?.setGraphLogicLock(locked, reason);
	}

	let {
		project,
		onSave,
		onPersistLayout,
		onApplyEdits,
		onApplyTextEdit,
		onResyncSource,
		onRun,
		onBranchTo,
		onStop,
		onDismissError,
		onOpenLocation,
		onCancelActivate,
		onCancelBuild,
		onCancelInfra,
		onResumeResync,
		onLifecycle,
		checkRun,
		actionBarState,
		status,
		hasInfraInGraph = false,
		hasTriggersInGraph = false,
		runState,
		displayByNode,
		onOpenInclude = () => {},
		callPath = [],
		interactive = true,
		fileContents = {},
		installView,
		onSwitchInstall,
	}: {
		project: ProjectDefinition;
		onSave: (data: { fileRef?: { path: string; content: string } }) => void;
		onPersistLayout: (layoutCode: string) => Promise<void>;
		onApplyEdits: (ops: import('../../../../protocol').EditOp[]) => Promise<import('../../projection/types').EditRpcResult>;
		onApplyTextEdit: (edit: import('../../../../protocol').TextEdit) => Promise<import('../../projection/types').EditRpcResult>;
		onResyncSource: () => Promise<{ project: ProjectDefinition; weftCode: string } | null>;
		onOpenInclude?: (path: string, alias: string) => void;
		callPath?: string[];
		interactive?: boolean;
		fileContents?: Record<string, import('../../../../protocol').FileContent>;
		installView?: import('../../../../protocol').InstallView;
		onSwitchInstall?: (install: string) => void;
		onRun?: (targets: [string, ...string[]]) => void;
		onBranchTo?: (reference: string) => void;
		onStop?: () => void;
		onDismissError?: () => void;
		onOpenLocation: (location: SourceLocation) => void;
		onCancelActivate?: () => void;
		onCancelBuild?: () => void;
		onCancelInfra?: () => void;
		onResumeResync?: () => void;
		/// A lifecycle verb from the contextual bar, on the selected
		/// triggers or infra; the host runs it through the CLI.
		onLifecycle?: (action: import('../../../../protocol').LifecycleAction) => void;
		/// The walk's refusal for a run of these targets, or `null`.
		checkRun?: (targets: [string, ...string[]]) => Promise<RunCheck>;
		actionBarState: import('../../../../protocol').ActionBarState;
		status: import('../../../../protocol').ActionAvailability | undefined;
		hasInfraInGraph?: boolean;
		hasTriggersInGraph?: boolean;
		runState?: import('../../types').RunState;
		/// What each node is showing, keyed by node id. Consumed by the
		/// nodes that have a display: an infra node serving `/live`, and
		/// a trigger (its kind serves one through the listener).
		displayByNode?: Record<string, import('../../../../protocol').NodeFeedState>;
	} = $props();
</script>

<SvelteFlowProvider>
	<ProjectEditorInner
		bind:this={inner}
		{project}
		{onSave}
		{onPersistLayout}
		{onApplyEdits}
		{onApplyTextEdit}
		{onResyncSource}
		{onRun}
		{onBranchTo}
		{onStop}
		{onDismissError}
		{onOpenLocation}
		{onCancelActivate}
		{onCancelBuild}
		{onCancelInfra}
		{onResumeResync}
		{onLifecycle}
		{checkRun}
		{actionBarState}
		{status}
		{hasInfraInGraph}
		{hasTriggersInGraph}
		{runState}
		{displayByNode}
		{onOpenInclude}
		{callPath}
		{interactive}
		{fileContents}
		{installView}
		{onSwitchInstall}
	/>
</SvelteFlowProvider>
