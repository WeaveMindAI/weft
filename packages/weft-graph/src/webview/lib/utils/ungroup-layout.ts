// What removing a group or a loop does to the layout: every node under it
// climbs out, so its entry is re-keyed and shifted to stay where it was.
//
// Pure over the layout text it is given and the picture on screen. A box
// or a group the layout has no place for (nobody arranged it) is taken
// where it is drawn, so the boxes of a group nobody arranged stay where
// they were when it dissolves.

import {
	LAYOUT_VERB,
	SIMPLIFIED_LAYOUT_VERB,
	type LayoutVerb,
	parseLayoutCode,
	removeLayoutEntryEveryView,
	renameLayoutSubtree,
	updateLayoutEntry,
	type LayoutEntry,
} from '../layout';

/** The one scoped-layout-key idiom: a node/group is keyed by its enclosing
 *  scope + its local id. The single place this string is shaped, so the
 *  position writer and the scope-move rename can never disagree on it. */
export function scopedLayoutKey(localId: string, parentId: string | undefined): string {
	return parentId ? `${parentId}.${localId}` : localId;
}

export interface UngroupMove { oldKey: string; newKey: string; dx: number; dy: number }

/** The layout re-key moves for ungrouping `removed` containers: for every
 *  node that climbs out, its FINAL new scoped id (removed-container segments
 *  stripped) and the cumulative position offset (sum of each dissolved
 *  ancestor's place, as `placeOf` gives it). Mirrors apply.ts's ungroup id
 *  semantics. Moves are returned DEEPEST-key-first so subtree renames don't
 *  clobber. A node in `deleted` goes with the gesture: it climbs nowhere,
 *  so it has no move (one would write a place under an id that is either
 *  dead or another node's). */
export function ungroupMoves(
	removed: ReadonlySet<string>,
	nodes: ReadonlyArray<{ id: string; parentId?: string }>,
	placeOf: (id: string) => { x: number; y: number } | undefined,
	deleted: ReadonlySet<string> = new Set(),
): UngroupMove[] {
	const byId = new Map(nodes.map(n => [n.id, n] as const));
	const moves: UngroupMove[] = [];
	for (const node of nodes) {
		if (removed.has(node.id)) continue; // the container itself is dropped, not re-keyed
		if (deleted.has(node.id)) continue;
		// Walk up from the node's parent collecting the CONTIGUOUS removed
		// ancestors (the ones whose frames the node falls through), stopping
		// at the first surviving ancestor. Removed ancestors ABOVE a
		// surviving intermediate parent don't move THIS node (its surviving
		// parent does), so they must not count toward its offset.
		const dissolved: string[] = [];
		let pid = node.parentId;
		while (pid && removed.has(pid)) {
			dissolved.push(pid);
			pid = byId.get(pid)?.parentId;
		}
		if (dissolved.length === 0) continue; // direct parent survived: no climb
		const newKey = scopedLayoutKey(node.id.split('.').pop()!, pid);
		// Offset: sum of the fallen-through frames' parent-relative positions.
		let dx = 0, dy = 0;
		for (const anc of dissolved) {
			const at = placeOf(anc);
			dx += at?.x ?? 0;
			dy += at?.y ?? 0;
		}
		moves.push({ oldKey: node.id, newKey, dx, dy });
	}
	// Deepest old key first (more dots = deeper) so a renameLayoutSubtree of
	// an ancestor doesn't pre-empt a descendant's own move.
	moves.sort((a, b) => b.oldKey.split('.').length - a.oldKey.split('.').length);
	return moves;
}

/** The picture on screen in one view: each drawn box's place, relative to
 *  its parent. */
export interface DrawnIn { verb: LayoutVerb; places: ReadonlyMap<string, { x: number; y: number }> }

/** `layout` after the nodes `dropKeys` are deleted and the containers
 *  `removed` dissolve: the dropped entries go (in both views), and each node
 *  that climbs out keeps its place on the canvas under its new id.
 *
 *  A place is the saved one, else, in the view `drawn` is the picture of,
 *  the drawn one: a box nobody placed is saved where it was drawn, shifted
 *  by where its dissolved group was (saved, else drawn). The other view
 *  has no picture, so only its saved entries move. */
export function ungroupLayout(
	layout: string,
	removed: ReadonlySet<string>,
	nodes: ReadonlyArray<{ id: string; parentId?: string }>,
	dropKeys: readonly string[],
	drawn?: DrawnIn,
): string {
	const verbs = [LAYOUT_VERB, SIMPLIFIED_LAYOUT_VERB] as const;
	// Read before anything is removed: the shift is the dissolved
	// containers' own places.
	const before = verbs.map(verb => parseLayoutCode(layout, verb));
	const placeIn = (v: number) => (id: string): { x: number; y: number } | undefined =>
		before[v][id] ?? (drawn?.verb === verbs[v] ? drawn.places.get(id) : undefined);
	const deleted = new Set(dropKeys);
	const movesOf = verbs.map((_, v) => ungroupMoves(removed, nodes, placeIn(v), deleted));
	let next = layout;
	// A deleted node is gone in BOTH views: sweep every verb's block, or the
	// inactive view keeps an orphan line for a dead node forever.
	for (const key of dropKeys) next = removeLayoutEntryEveryView(next, key);
	// The keys are the same in both views; only the shift differs.
	movesOf[0].forEach((m, i) => {
		next = renameLayoutSubtree(next, m.oldKey, m.newKey);
		verbs.forEach((verb, v) => {
			const { dx, dy } = movesOf[v][i];
			const e: LayoutEntry | undefined = parseLayoutCode(next, verb)[m.newKey];
			const from = e ?? placeIn(v)(m.oldKey);
			if (!from || (e && dx === 0 && dy === 0)) return;
			next = updateLayoutEntry(next, m.newKey, from.x + dx, from.y + dy, e?.w, e?.h, e?.expanded ?? null, e?.configOpen ?? null, verb);
		});
	});
	return next;
}
