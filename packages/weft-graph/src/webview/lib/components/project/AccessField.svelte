<script lang="ts">
	// The `access` widget: the CONNECTION PICKER on an ACCESS NODE. The
	// picker itself is the connect library's (one set of components for
	// the editor and an instance's connect page); here it talks through the
	// host bridge, and what it picks is the small `{id, identity}` handle
	// the node's config holds. Pasted values go editor -> store directly
	// and are never written into node config.
	import { ConnectPicker } from '@weft/connect/svelte';
	import type { AccessSpecWire, AppRegistration, ConnectionHandle } from '../../../../protocol';
	import { editorConnect } from './editor-connect';

	let {
		spec,
		projectApp,
		nodeType = null,
		value,
		optional,
		projects,
		onUpdate,
		onShare,
		onUnshare,
	}: {
		spec: AccessSpecWire;
		/// The access node's type, named in the permission picker's
		/// add-your-own hint.
		nodeType?: string | null;
		/// The project's declared PUBLIC app for this service.
		projectApp: AppRegistration | undefined;
		/// The connection picked for this node itself, if any.
		value: ConnectionHandle | undefined;
		/// Whether the node runs with no connection too: it never uses the
		/// project's.
		optional: boolean;
		/// The project's connection to the service, if any, which the node
		/// uses while nothing is picked for it.
		projects: ConnectionHandle | undefined;
		onUpdate: (v: ConnectionHandle | null) => void;
		/// Make this node's connection the project's to the service.
		onShare: (v: ConnectionHandle) => void;
		/// Forget the project's connection to the service.
		onUnshare: () => void;
	} = $props();
</script>

<div class="nodrag nopan">
	<ConnectPicker transport={editorConnect} {spec} {projectApp} {nodeType} {value} {onUpdate} />
	{#if !value && projects}
		<div class="mt-1 text-[10px] text-muted-foreground">
			Uses the project's connection{projects.identity ? `, ${projects.identity}` : ''}. Pick one here to give this node its own.
			<button
				type="button"
				class="underline hover:text-foreground"
				title="Every node that uses the project's connection then needs one picked for it"
				onclick={onUnshare}>Remove it from the project</button>
		</div>
	{:else if value && !optional && projects?.id !== value.id}
		<button
			type="button"
			class="mt-1 text-[10px] text-muted-foreground underline hover:text-foreground"
			title="Every node of the project that needs this service and has no connection of its own uses it"
			onclick={() => onShare(value)}>Use it for the whole project</button>
	{/if}
</div>
