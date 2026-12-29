// What a finished gesture saves. One pure function for every gesture a
// person makes on a box (a drag of one or several, a resize from any edge,
// a fold, a loop's settings strip, a group removed): from the picture as it
// was before the gesture, what the gesture reports, and the saved layout,
// it gives the change to the layout and the boxes that change group.
//
// The picture before is the only thing it reads about the screen. Nothing
// here asks the live nodes where they are: at the moment a gesture ends
// they may already have been rebuilt, without a measured size and back at
// their old places.
//
// Three rules hold for every kind of gesture. A gesture that changed
// nothing (a box let go where it was, a handle pressed and released) saves
// nothing. Nothing is saved for a box that is not in the picture: the
// person did not see it, so they did not place it. And only what the
// gesture changed is written: a move the place, a resize the size, a fold
// the fold.

import { parseLayoutCode, renameLayoutSubtree, updateLayoutEntry, type LayoutVerb } from '../layout';
import { writeBoxChange, writePlace } from './layout-writes';
import { scopedLayoutKey, ungroupLayout } from './ungroup-layout';

export interface Point { x: number; y: number }

/** One drawn box as the picture had it before the gesture. */
export interface DrawnBox {
	/** Its place, relative to the container it is drawn in. */
	x: number;
	y: number;
	/** The size it is drawn at. */
	w: number;
	h: number;
	/** The open container it is drawn in. Absent at the top level. */
	parent?: string;
	/** A group or a loop, open or closed. */
	container?: boolean;
	/** An open container: a box can be dropped into it. */
	open?: boolean;
}

/** The picture before the gesture: every drawn box, by id. A box hidden in
 *  a closed container is not in it. */
export type PictureBefore = ReadonlyMap<string, DrawnBox>;

export type Gesture =
	/** One or several boxes were dragged. `at` is where each was dropped,
	 *  relative to the container it was in. `wired` are the top-level boxes
	 *  that cannot be taken into a group a drag put over them, because
	 *  they are still connected where they are. */
	| { kind: 'move'; boxes: ReadonlyArray<{ id: string; at: Point }>; wired?: ReadonlySet<string> }
	/** A box was resized. `at` and `size` are what the resize handle
	 *  reported at release: the place moves when it was pulled from the
	 *  top or the left. */
	| { kind: 'resize'; id: string; at: Point; size: { w: number; h: number } }
	/** A box was opened or closed. `null` puts it back to its default. */
	| { kind: 'fold'; id: string; expanded: boolean | null }
	/** A loop's settings strip was opened or closed. */
	| { kind: 'strip'; id: string; configOpen: boolean | null }
	/** Containers were removed (their boxes climb out) and nodes deleted. */
	| { kind: 'ungroup'; removed: ReadonlySet<string>; nodes: ReadonlyArray<{ id: string; parentId?: string }>; dropped: readonly string[] };

/** A box that changes group with the gesture. `into` is the container it
 *  ends up in, absent for the top level. Both are ids as they are when
 *  this move is applied, the moves taken in order. */
export interface ScopeMove { id: string; into: string | undefined }

export interface GesturePlan {
	/** The boxes that change group, in the order to apply them: a box
	 *  that goes into a container which itself moves comes first. */
	scopeMoves: ScopeMove[];
	/** Boxes a dragged group covers and could not take in. */
	blocked: string[];
	/** The change to the layout, run on the layout as it stands. */
	layout: (layout: string) => string;
}

// A box let go where it was, or a handle that did not move it, can still
// report a place off by a fraction of a pixel.
const MOVED_PX = 0.5;
// The picture keeps sizes in whole pixels, so a size the handle reports is
// the one drawn when it is within a pixel of it.
const RESIZED_PX = 1;

/** What `gesture` saves in the view `verb`. */
export function planGesture(before: PictureBefore, gesture: Gesture, verb: LayoutVerb): GesturePlan {
	switch (gesture.kind) {
		case 'move': return planMove(before, gesture.boxes, gesture.wired ?? new Set(), verb);
		case 'resize': return planResize(before, gesture.id, gesture.at, gesture.size, verb);
		case 'fold': {
			const { id, expanded } = gesture;
			const was = before.get(id);
			// A container asked to be as it is drawn: nothing changed.
			if (!was || (was.container && expanded !== null && !!was.open === expanded)) return NOTHING;
			return layoutOnly(layout => writeBoxChange(layout, id, was, { expanded }, verb));
		}
		case 'strip': {
			const { id, configOpen } = gesture;
			const was = before.get(id);
			if (!was) return NOTHING;
			return layoutOnly(layout => writeBoxChange(layout, id, was, { configOpen }, verb));
		}
		case 'ungroup': {
			const { removed, nodes, dropped } = gesture;
			return layoutOnly(layout => ungroupLayout(layout, removed, nodes, dropped, { verb, places: before }));
		}
	}
}

const NOTHING: GesturePlan = { scopeMoves: [], blocked: [], layout: layout => layout };
const layoutOnly = (layout: (layout: string) => string): GesturePlan => ({ ...NOTHING, layout });

function planResize(before: PictureBefore, id: string, at: Point, size: { w: number; h: number }, verb: LayoutVerb): GesturePlan {
	const was = before.get(id);
	if (!was) return NOTHING;
	const dx = at.x - was.x;
	const dy = at.y - was.y;
	const moved = Math.abs(dx) > MOVED_PX || Math.abs(dy) > MOVED_PX;
	const resized = Math.abs(size.w - was.w) > RESIZED_PX || Math.abs(size.h - was.h) > RESIZED_PX;
	// A handle pressed and let go: the size it reports is the one drawn,
	// which nobody chose.
	if (!moved && !resized) return NOTHING;
	// Pulled from the top or the left, an open container moves its origin
	// under the boxes inside it, which the screen keeps where they are.
	// Their places are counted from that origin, so each is saved moved
	// back by as much. An edge pulled past a box takes the box with it:
	// it is saved on the edge, where it is then drawn, never outside.
	const inside = moved && was.open
		? [...before].filter(([, b]) => b.parent === id).map(([child, b]) => ({ id: child, drawn: { x: b.x, y: b.y } }))
		: [];
	return layoutOnly((layout) => {
		let next = writeBoxChange(layout, id, was, { size, ...(moved ? { movedTo: at } : {}) }, verb);
		const saved = parseLayoutCode(layout, verb);
		for (const child of inside) {
			const from = saved[child.id] ?? child.drawn;
			next = writePlace(next, child.id, { x: Math.max(0, from.x - dx), y: Math.max(0, from.y - dy) }, verb);
		}
		return next;
	});
}

function planMove(
	before: PictureBefore,
	boxes: ReadonlyArray<{ id: string; at: Point }>,
	wired: ReadonlySet<string>,
	verb: LayoutVerb,
): GesturePlan {
	const droppedAt = new Map(boxes.map(b => [b.id, b.at]));
	const ancestors = (id: string): string[] => {
		const chain: string[] = [];
		for (let p = before.get(id)?.parent; p !== undefined && !chain.includes(p); p = before.get(p)?.parent) chain.push(p);
		return chain;
	};
	// A box whose container was dragged too moved with it: it is not a
	// box the person placed. Nor is one the picture does not have (hidden
	// in a closed group, and only selected), or one let go where it was.
	const movedIds = new Set(boxes.filter((b) => {
		const was = before.get(b.id);
		return was !== undefined && (Math.abs(b.at.x - was.x) > MOVED_PX || Math.abs(b.at.y - was.y) > MOVED_PX);
	}).map(b => b.id));
	const dragged = boxes.filter(b => movedIds.has(b.id) && !ancestors(b.id).some(a => movedIds.has(a)));
	const draggedIds = new Set(dragged.map(b => b.id));
	// Where a box is on the canvas once the dragged ones are where they
	// were dropped.
	const abs = (id: string): Point => {
		const b = before.get(id)!;
		const at = (draggedIds.has(id) ? droppedAt.get(id) : undefined) ?? b;
		const p = b.parent !== undefined && before.has(b.parent) ? abs(b.parent) : { x: 0, y: 0 };
		return { x: p.x + at.x, y: p.y + at.y };
	};
	const centreIn = (id: string, group: string): boolean => {
		const b = before.get(id)!;
		const g = before.get(group)!;
		const at = abs(id);
		const corner = abs(group);
		const cx = at.x + b.w / 2;
		const cy = at.y + b.h / 2;
		return cx >= corner.x && cx <= corner.x + g.w && cy >= corner.y && cy <= corner.y + g.h;
	};
	/// The container a dropped box ends up in: the deepest, then the
	/// smallest, open one its centre is in, itself and what is inside it
	/// left out.
	const dropGroup = (id: string): string | undefined => {
		let best: string | undefined;
		let bestDepth = -1;
		let bestArea = Infinity;
		for (const [g, box] of before) {
			if (!box.container || !box.open || g === id || ancestors(g).includes(id)) continue;
			if (!centreIn(id, g)) continue;
			const depth = ancestors(g).length;
			const area = box.w * box.h;
			if (depth > bestDepth || (depth === bestDepth && area < bestArea)) {
				best = g;
				bestDepth = depth;
				bestArea = area;
			}
		}
		return best;
	};

	interface Move extends ScopeMove { at: Point }
	const moves: Move[] = [];
	const relativeTo = (id: string, group: string | undefined): Point => {
		const a = abs(id);
		const g = group !== undefined ? abs(group) : { x: 0, y: 0 };
		return { x: a.x - g.x, y: a.y - g.y };
	};
	for (const b of dragged) {
		const into = dropGroup(b.id);
		if (into !== before.get(b.id)!.parent) moves.push({ id: b.id, into, at: relativeTo(b.id, into) });
	}
	// A dragged open group takes in the top-level boxes it now covers,
	// unless they are still wired where they are.
	const blocked: string[] = [];
	for (const g of dragged) {
		const group = before.get(g.id)!;
		if (!group.container || !group.open) continue;
		for (const [id, b] of before) {
			if (b.parent !== undefined || b.container || id === g.id || draggedIds.has(id)) continue;
			if (!centreIn(id, g.id)) continue;
			if (wired.has(id)) blocked.push(id);
			else moves.push({ id, into: g.id, at: relativeTo(id, g.id) });
		}
	}
	// A box going into a container that itself changes group goes first,
	// while that container still has the id the move names.
	const moving = new Map(moves.map(m => [m.id, m]));
	const depthAfter = (id: string, seen: string[] = []): number => {
		const parent = moving.has(id) ? moving.get(id)!.into : before.get(id)?.parent;
		return parent === undefined || seen.includes(parent) ? 0 : 1 + depthAfter(parent, [...seen, id]);
	};
	const ordered = moves
		.map((m, i) => ({ m, i, depth: depthAfter(m.id) }))
		.sort((a, b) => b.depth - a.depth || a.i - b.i)
		.map(e => e.m);
	const placed = dragged.filter(b => !moving.has(b.id));
	const keyOf = (m: Move): string => scopedLayoutKey(m.id.split('.').pop()!, m.into);

	return {
		scopeMoves: ordered.map(({ id, into }) => ({ id, into })),
		blocked,
		layout: (layout) => {
			let next = layout;
			for (const m of ordered) {
				// The box and everything inside it take their new ids, in
				// both views; its place is set in this one.
				const newKey = keyOf(m);
				next = renameLayoutSubtree(next, m.id, newKey);
				const e = parseLayoutCode(next, verb)[newKey];
				next = updateLayoutEntry(next, newKey, m.at.x, m.at.y, e?.w, e?.h, e?.expanded ?? null, undefined, verb);
			}
			for (const b of placed) next = writePlace(next, b.id, b.at, verb);
			return next;
		},
	};
}
