// What a gesture writes into the layout: only what the gesture changed. A
// move writes a place and keeps the size and the fold the layout had; a
// fold, a resize or a config strip toggled keeps the place the layout had.
// The box on screen can be somewhere else than the layout says (in a
// reorganised picture) and at another size (grown to hold its children),
// and none of that is the person's.

import { parseLayoutCode, updateLayoutEntry, type LayoutVerb } from '../layout';

/** The box was moved to `at`. */
export function writePlace(layout: string, key: string, at: { x: number; y: number }, verb: LayoutVerb): string {
	return updateLayoutEntry(layout, key, at.x, at.y, undefined, undefined, undefined, undefined, verb);
}

export interface BoxChange {
	/** A new size. `null` clears the saved one. */
	size?: { w: number; h: number } | null;
	/** Open or closed. `null` clears the flag (back to the box's default). */
	expanded?: boolean | null;
	/** A loop's config strip open or closed. */
	configOpen?: boolean | null;
	/** Set when the gesture also moved the box (a resize pulled from its
	 *  top or left edge). */
	movedTo?: { x: number; y: number };
}

/** The box changed without being moved: it keeps the place the layout has
 *  for it. `drawnAt` is used only when the layout has none. */
export function writeBoxChange(
	layout: string,
	key: string,
	drawnAt: { x: number; y: number },
	change: BoxChange,
	verb: LayoutVerb,
): string {
	const at = change.movedTo ?? parseLayoutCode(layout, verb)[key] ?? drawnAt;
	return updateLayoutEntry(
		layout, key, at.x, at.y,
		change.size === undefined ? undefined : change.size?.w ?? null,
		change.size === undefined ? undefined : change.size?.h ?? null,
		change.expanded,
		change.configOpen,
		verb,
	);
}
