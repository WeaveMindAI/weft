// Which connection a node uses, out of what the install keeps for the
// project. Pure, so the canvas's store (`install-picks.svelte.ts`) and its
// tests read the one rule.
import type { ConnectionHandle, InstallPicks } from '../../../protocol';
import type { PortDefinition } from '../types';

/// The project's connection to the service `input` connects to, which a
/// node with no pick of its own uses. An optional connection never uses
/// it: left unpicked, its node runs with no credential.
export function projectsPick(picks: InstallPicks, input: PortDefinition): ConnectionHandle | undefined {
	const widget = input.widget;
	if (widget?.kind !== 'access' || widget.optional || !widget.service) return undefined;
	return picks.services[widget.service];
}

/// The connection `input` of the node at `place` uses: its own pick, else
/// the project's.
// SYNC: pickFor <-> crates/weft-core/src/picks.rs InstallPicks::handle
export function pickFor(picks: InstallPicks, place: string, input: PortDefinition): ConnectionHandle | undefined {
	return picks.nodes[place]?.[input.name] ?? projectsPick(picks, input);
}
