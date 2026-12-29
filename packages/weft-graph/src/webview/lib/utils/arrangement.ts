// The picture for the places a level's boxes are given: each box at its
// place, each open container at the size that holds what is inside it. The
// places come from somewhere else (the saved layout, or the reorganised
// picture the layout engine made); nothing here moves a box off its place
// because of another. Nothing is stored: the same places and sizes always
// give the same picture.

export interface ArrangeBox {
	id: string;
	/** The open container it is drawn inside. Absent at the top level. */
	parent?: string;
	/** Its place, relative to its parent. Absent when it has none: it goes
	 *  below its siblings. */
	x?: number;
	y?: number;
	/** The size it draws at. For an open container, the smallest it may
	 *  draw at (its saved size, its ports, its own minimum): it grows from
	 *  there to hold its children. */
	w: number;
	h: number;
	/** An open container, sized to hold its children. */
	open?: boolean;
	/** For an open container: its children sit at or below this line (its
	 *  header and config strip are above it). */
	top?: number;
	/** An annotation: it may sit over other boxes, and anywhere in its
	 *  container, which still grows to hold it. */
	free?: boolean;
}

export interface Arranged {
	x: number;
	y: number;
	w: number;
	h: number;
}

export interface ArrangeOptions {
	/** The room left between the boxes that have no place. */
	gap: number;
	/** The room an open container keeps past its last child. */
	margin: { right: number; bottom: number };
	/** Where the first box of an otherwise empty level goes. */
	first: { root: { x: number; y: number }; inside: { x: number; y: number } };
}

// Boxes that touch, or share a pixel of border, do not overlap.
const SLACK_PX = 1;

function overlaps(a: Arranged, b: Arranged): boolean {
	return a.x < b.x + b.w - SLACK_PX && b.x < a.x + a.w - SLACK_PX
		&& a.y < b.y + b.h - SLACK_PX && b.y < a.y + a.h - SLACK_PX;
}

/** The drawn place and size of every box.
 *
 *  One level at a time, the deepest first: the boxes inside a container
 *  are placed, the container takes the size that holds them, and only
 *  then is it placed among its own siblings.
 *
 *  A box is drawn where it was given. A place given above a container's
 *  `top` line or left of its left edge (a negative one) is drawn on that
 *  line or edge, so a box is never drawn out of its container, whatever
 *  was saved for it. A box with no place goes below the placed ones of
 *  its level, for the moment it takes the editor to reorganise the view. */
export function arrange(boxes: ArrangeBox[], opts: ArrangeOptions): Map<string, Arranged> {
	const byId = new Map<string, ArrangeBox>();
	for (const b of boxes) {
		if (byId.has(b.id)) throw new Error(`arrange: '${b.id}' is given twice`);
		byId.set(b.id, b);
	}
	const childrenOf = new Map<string, ArrangeBox[]>();
	const ROOT = '';
	for (const b of boxes) {
		const parent = b.parent !== undefined ? byId.get(b.parent) : undefined;
		if (b.parent !== undefined && !parent?.open) {
			throw new Error(`arrange: '${b.id}' is inside '${b.parent}', which is not an open container here`);
		}
		const key = b.parent ?? ROOT;
		const list = childrenOf.get(key);
		if (list) list.push(b);
		else childrenOf.set(key, [b]);
	}

	const out = new Map<string, Arranged>();
	const sizing = new Set<string>();

	/// The size a box draws at: its own, or for an open container the one
	/// that holds its settled children.
	const sizeOf = (b: ArrangeBox): { w: number; h: number } => {
		if (!b.open) return { w: b.w, h: b.h };
		if (sizing.has(b.id)) throw new Error(`arrange: '${b.id}' is inside itself`);
		sizing.add(b.id);
		const extent = settle(b.id, b.top ?? 0, 0, opts.first.inside);
		sizing.delete(b.id);
		return { w: Math.max(b.w, extent.w), h: Math.max(b.h, extent.h) };
	};

	/// Settles one level and returns the room its boxes need.
	const settle = (level: string, top: number, left: number, first: { x: number; y: number }): { w: number; h: number } => {
		const all = childrenOf.get(level) ?? [];
		const sized = all.map(b => ({ box: b, size: sizeOf(b) }));
		const placed = sized.filter(s => s.box.x !== undefined && s.box.y !== undefined);
		const unplaced = sized.filter(s => s.box.x === undefined || s.box.y === undefined);
		const settled: Arranged[] = [];
		for (const { box, size } of placed) {
			const at: Arranged = box.free
				? { x: box.x!, y: box.y!, w: size.w, h: size.h }
				: { x: Math.max(box.x!, left), y: Math.max(box.y!, top), w: size.w, h: size.h };
			if (!box.free) settled.push(at);
			out.set(box.id, at);
		}
		// A box with no place goes below everything settled, in the order
		// given, in one column.
		if (unplaced.length > 0) {
			let x = first.x;
			let y = Math.max(first.y, top);
			if (settled.length > 0) {
				x = Math.min(...settled.map(s => s.x));
				y = Math.max(...settled.map(s => s.y + s.h)) + opts.gap;
			}
			for (const { box, size } of unplaced) {
				const at: Arranged = { x, y, w: size.w, h: size.h };
				out.set(box.id, at);
				y += size.h + opts.gap;
			}
		}
		let w = 0;
		let h = 0;
		for (const { box } of sized) {
			const at = out.get(box.id)!;
			w = Math.max(w, at.x + at.w + opts.margin.right);
			h = Math.max(h, at.y + at.h + opts.margin.bottom);
		}
		return { w, h };
	};

	settle(ROOT, Number.NEGATIVE_INFINITY, Number.NEGATIVE_INFINITY, opts.first.root);
	if (out.size !== boxes.length) {
		// Only a ring of containers each inside the next is never reached
		// from the top level.
		const lost = boxes.filter(b => !out.has(b.id)).map(b => b.id);
		throw new Error(`arrange: no way down to ${lost.join(', ')} from the top level`);
	}
	return out;
}

/** Whether two boxes of one level overlap in the picture `out` of `boxes`
 *  (annotations left out): the places do not fit the sizes on screen. */
export function anyOverlap(boxes: ArrangeBox[], out: ReadonlyMap<string, Arranged>): boolean {
	const levels = new Map<string, Arranged[]>();
	for (const b of boxes) {
		const at = out.get(b.id);
		if (b.free || !at) continue;
		const level = levels.get(b.parent ?? '');
		if (level) {
			if (level.some(other => overlaps(at, other))) return true;
			level.push(at);
		} else levels.set(b.parent ?? '', [at]);
	}
	return false;
}

/** Whether two results of `arrange` draw the same picture. */
export function sameArrangement(a: Map<string, Arranged>, b: Map<string, Arranged>): boolean {
	if (a.size !== b.size) return false;
	for (const [id, p] of a) {
		const q = b.get(id);
		if (!q || q.x !== p.x || q.y !== p.y || q.w !== p.w || q.h !== p.h) return false;
	}
	return true;
}

/** Whether two inputs of `arrange` are the same, box for box: the picture
 *  made for one is then the picture for the other, with nothing to work
 *  out. */
export function sameBoxes(a: ArrangeBox[], b: ArrangeBox[]): boolean {
	if (a.length !== b.length) return false;
	for (let i = 0; i < a.length; i++) {
		const p = a[i];
		const q = b[i];
		if (p.id !== q.id || p.parent !== q.parent || p.x !== q.x || p.y !== q.y || p.w !== q.w || p.h !== q.h
			|| !!p.open !== !!q.open || (p.top ?? 0) !== (q.top ?? 0) || !!p.free !== !!q.free) return false;
	}
	return true;
}

/** A picture, and what it was made from. */
export interface PictureMemo {
	/** The boxes of the first pass, each container's chrome at its own width. */
	first: ArrangeBox[];
	/** The boxes the picture was made from: the chrome at the widths the
	 *  first pass drew. */
	final: ArrangeBox[];
	/** The width the first pass drew each box at, in step with `first`. */
	widths: number[];
	picture: Map<string, Arranged>;
}

/** The picture for `sized`, where an open container's chrome (its floor,
 *  the line its children stay below) depends on the width it draws at,
 *  and that width comes out of the picture. `chromeAt(box, i, width)` is
 *  the box with its chrome at `width`.
 *
 *  Two passes, always the same two: the chrome at each container's own
 *  width, then at the width that first pass drew it at, and that second
 *  picture is the answer. It is a function of the boxes and the chrome
 *  alone.
 *
 *  `memo` is the last answer. It only saves work: it is given back when
 *  both passes start from the same boxes, and the first pass is skipped
 *  when it would start from the same ones (it would draw the same
 *  widths). What comes back is what a call without it gives. */
export function pictureWithChrome(
	sized: ArrangeBox[],
	chromeAt: (box: ArrangeBox, index: number, width: number) => ArrangeBox,
	opts: ArrangeOptions,
	memo: PictureMemo | null,
): PictureMemo {
	const first = sized.map((box, i) => chromeAt(box, i, box.w));
	const same = memo !== null && sameBoxes(first, memo.first);
	const firstPicture = same ? null : arrange(first, opts);
	const widths = same ? memo!.widths : sized.map(box => firstPicture!.get(box.id)!.w);
	const final = sized.map((box, i) => chromeAt(box, i, widths[i]));
	if (same && sameBoxes(final, memo!.final)) return memo!;
	// The first pass is the answer when the second starts from its boxes.
	const picture = firstPicture && sameBoxes(first, final) ? firstPicture : arrange(final, opts);
	return { first, final, widths, picture };
}
