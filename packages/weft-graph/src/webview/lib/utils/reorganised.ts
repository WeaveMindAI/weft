// Which picture the editor draws: the saved places, or a reorganised one.
//
// The saved places were made for boxes of some size. When a box is another
// size now (a preview appeared, a run made it taller, it got more ports),
// the layout engine lays the whole view out again and that picture is
// drawn. It is kept in memory only: the layout file changes for what a
// person does, never for this. When every box is back at the size the
// saved places were made for, the saved places are drawn again.
//
// Everything is kept by the saved layout text it belongs to, so an undo
// that brings a text back brings back what was drawn over it.

import { parseLayoutCode, updateLayoutEntry, type LayoutEntry, type LayoutVerb } from '../layout';

/** The size of each drawn box the screen sizes (a node, a closed group),
 *  as `WxH`. An open container is left out: it takes the size that holds
 *  what is inside it. */
export type Sizes = ReadonlyMap<string, string>;

/** A picture the layout engine made of the whole view. */
export interface Reorganised {
	/** Each drawn box's place, relative to the container it is in. */
	places: ReadonlyMap<string, { x: number; y: number }>;
	/** The size of each open container: what it is drawn at while this
	 *  picture is on screen. Never saved (`savePicture`). */
	groupSizes: ReadonlyMap<string, { width: number; height: number }>;
	/** The sizes it was made for. */
	sizes: Sizes;
}

/** What the editor knows about one saved layout text. */
export interface Known {
	/** The sizes its saved places were made for. Absent when nobody here
	 *  made them and they did not fit the screen when first seen. */
	madeFor?: Sizes;
	/** The reorganised picture drawn in place of its saved places. */
	picture?: Reorganised;
}

/** Whether a box has another size in `now` than in `base`. A box only one
 *  of them has does not count: a new one has no size to differ from, and
 *  one that is gone leaves nothing to make room for. */
export function resized(base: Sizes, now: Sizes): boolean {
	for (const [id, size] of now) {
		const was = base.get(id);
		if (was !== undefined && was !== size) return true;
	}
	return false;
}

export type Choice =
	/** The saved places are on screen and are the right picture. */
	| 'saved'
	/** The same, seen for the first time: nobody here made them, and they
	 *  fit the sizes on screen, so they are taken as made for those. */
	| 'saved-first-seen'
	/** A reorganised picture is on screen and every box is back at the
	 *  size the saved places were made for: the saved places come back. */
	| 'back-to-saved'
	/** The reorganised picture on screen is the one for these sizes. */
	| 'keep'
	/** The view has to be laid out again, drawn and not written. */
	| 'reorganise';

/** The picture to draw, from what is known about the saved text, the
 *  sizes on screen, the drawn boxes, the ones with a saved place, and
 *  whether the saved places fit those sizes (`fits`: no two boxes of a
 *  level overlap; asked only for a text seen for the first time). */
export function choosePicture(
	known: Known | undefined,
	now: Sizes,
	drawn: readonly string[],
	saved: ReadonlySet<string>,
	fits: () => boolean,
): Choice {
	const allSaved = drawn.every(id => saved.has(id));
	const picture = known?.picture;
	const madeFor = known?.madeFor;
	if (madeFor && allSaved && !resized(madeFor, now)) return picture ? 'back-to-saved' : 'saved';
	if (picture) {
		return !resized(picture.sizes, now) && drawn.every(id => picture.places.has(id)) ? 'keep' : 'reorganise';
	}
	if (!madeFor && allSaved && fits()) return 'saved-first-seen';
	return 'reorganise';
}

/** What is known, by saved layout text. The oldest texts are forgotten
 *  past `limit`: a text nobody can come back to costs nothing to lose,
 *  and one that is come back to after that is judged as first seen. */
export class PictureMemory {
	private readonly known = new Map<string, Known>();
	constructor(private readonly limit = 300) {}

	get(key: string): Known | undefined {
		return this.known.get(key);
	}
	private put(key: string, next: Known): void {
		this.known.delete(key);
		this.known.set(key, next);
		for (const oldest of this.known.keys()) {
			if (this.known.size <= this.limit) break;
			this.known.delete(oldest);
		}
	}
	/** The saved places of `key` were made for `sizes`. */
	setMadeFor(key: string, sizes: Sizes): void {
		this.put(key, { ...this.known.get(key), madeFor: sizes });
	}
	/** `picture` is drawn in place of the saved places of `key`. */
	setPicture(key: string, picture: Reorganised): void {
		this.put(key, { ...this.known.get(key), picture });
	}
	/** The saved places of `key` are drawn again. */
	dropPicture(key: string): void {
		const known = this.known.get(key);
		if (known?.picture) this.put(key, known.madeFor ? { madeFor: known.madeFor } : {});
	}
	/** Look at what is on screen over the saved text `key` (the arguments
	 *  are `choosePicture`'s) and say what the editor has to do: nothing,
	 *  draw again (the saved places come back), or reorganise the view
	 *  and give the picture to `setPicture`. */
	look(key: string, now: Sizes, drawn: readonly string[], saved: ReadonlySet<string>, fits: () => boolean): 'nothing' | 'redraw' | 'reorganise' {
		const known = this.known.get(key);
		switch (choosePicture(known, now, drawn, saved, fits)) {
			case 'keep': return 'nothing';
			case 'saved': {
				// A box that has a saved place since (the person added it)
				// is taken at the size it has now, and a box that is gone is
				// forgotten: its id can be given to another box later.
				const madeFor = known!.madeFor!;
				if (madeFor.size !== now.size || [...now.keys()].some(id => !madeFor.has(id))) {
					this.setMadeFor(key, new Map([...now].map(([id, size]) => [id, madeFor.get(id) ?? size])));
				}
				return 'nothing';
			}
			case 'saved-first-seen':
				this.setMadeFor(key, now);
				return 'nothing';
			case 'back-to-saved':
				this.dropPicture(key);
				return 'redraw';
			case 'reorganise': return 'reorganise';
		}
	}
	/** A gesture turned the saved text `keyWas` into `key`. The places it
	 *  saved were made for the sizes the picture before was made for (`now`
	 *  when nothing was known of it), for the boxes `drawn` when it was
	 *  made: a box deleted earlier is forgotten, its id can be given to
	 *  another box. A text already known keeps what is known. */
	gestureSaved(keyWas: string, key: string, now: Sizes | null, drawn: ReadonlySet<string>): void {
		if (key === keyWas || this.known.has(key)) return;
		const was = this.known.get(keyWas);
		const madeFor = was?.picture?.sizes ?? was?.madeFor ?? now;
		if (madeFor) this.setMadeFor(key, new Map([...madeFor].filter(([id]) => drawn.has(id))));
	}
}

/** The picture the layout engine gave, for the boxes `drawn` when it was
 *  asked. A box the engine gave no place (it arrived while the engine
 *  worked) has none here either, so the picture is seen not to cover it
 *  (`choosePicture`) and nothing can save a place nobody chose for it. */
export function enginePicture(
	positions: ReadonlyMap<string, { x: number; y: number }>,
	groupSizes: ReadonlyMap<string, { width: number; height: number }>,
	drawn: Iterable<string>,
	sizes: Sizes,
): Reorganised {
	const places = new Map<string, { x: number; y: number }>();
	for (const id of drawn) {
		const at = positions.get(id);
		if (at) places.set(id, at);
	}
	return { places, groupSizes, sizes };
}

/** `layout` with the places of a picture saved in it: every box of
 *  `places` at its place. What a gesture made in a reorganised picture
 *  saves before its own change, so the person finds the picture they were
 *  looking at, and no other box moves. Only places are written. A size
 *  in the layout is one a person chose (a group resized by hand, which
 *  stays at least that big through every later layout), and so are a
 *  fold and a config strip: all three are kept as they are. */
export function savePicture(layout: string, places: ReadonlyMap<string, { x: number; y: number }>, verb: LayoutVerb): string {
	let next = layout;
	for (const [id, at] of places) {
		next = updateLayoutEntry(next, id, at.x, at.y, undefined, undefined, undefined, undefined, verb);
	}
	return next;
}

/** What a gesture's change to the layout becomes when it is made in a
 *  reorganised picture (`onScreen`): the picture is saved first, then the
 *  change, so the person keeps the picture they made it in. A gesture
 *  that changes nothing of this view's places (nothing at all, the view
 *  mode) saves no picture, unless it changes the boxes themselves
 *  (`changesBoxes`: one deleted, one moved to another group): a box
 *  deleted that had no saved place leaves the layout as it was, and the
 *  others must not move for it. */
export function inPicture(
	mutateLayout: (layout: string) => string,
	picture: Reorganised,
	onScreen: ReadonlyMap<string, { x: number; y: number }>,
	verb: LayoutVerb,
	changesBoxes = false,
): (layout: string) => string {
	return (layout) => {
		const next = mutateLayout(layout);
		if (!changesBoxes && pictureKey(next, verb) === pictureKey(layout, verb)) return next;
		// A box that has no place, in the picture or saved, is drawn at a
		// stopgap place until the view is laid out with it: nobody placed
		// it, so it is left out.
		const saved = parseLayoutCode(layout, verb);
		const placed = new Map([...onScreen].filter(([id]) => picture.places.has(id) || saved[id] !== undefined));
		return mutateLayout(savePicture(layout, placed, verb));
	};
}

/** What the screen shows, as far as the picture to draw depends on it:
 *  the saved places (`key`), the boxes drawn, and the size of each one
 *  the screen sizes. A box with no size of its own (an annotation, an
 *  open container) counts too: it can arrive without a saved place. */
export function screenState(key: string, drawn: readonly string[], sizes: Sizes): string {
	return `${key}\n${drawn.map(id => `${id} ${sizes.get(id) ?? ''}`).join('\n')}`;
}

/** When the editor looks at the screen (`PictureMemory.look`). It looks a
 *  moment after the screen last changed, so sizes have stopped moving. A
 *  look that came due and could not be done (a box was not measured, the
 *  pointer was held) stays due until it is done. And the layout engine is
 *  not asked twice about a screen it already left a box out of.
 *  States are `screenState`s, null while a box is not measured. */
export class LookSchedule {
	private settling: string | null = null;
	private looked: string | null = null;
	private overdue = false;
	private leftOutOf: string | null = null;

	/** The screen shows `state`. True when the wait before a look has to
	 *  start (again): the state is a new one, or a look is overdue and
	 *  the screen can be read again. Redrawing the same state (a run
	 *  does at every event) starts nothing. */
	shows(state: string | null): boolean {
		if (state === null) return false;
		if (state !== this.settling) {
			this.settling = state;
			this.overdue = false;
			return state !== this.looked;
		}
		if (!this.overdue) return false;
		this.overdue = false;
		return true;
	}
	/** The wait is over. True when the look can be done now. When it
	 *  cannot (`held`, or the screen is not measured), it stays due. */
	due(state: string | null, held: boolean): boolean {
		if (state !== null && !held) return true;
		this.overdue = true;
		return false;
	}
	/** The screen was looked at in `state`. */
	lookedAt(state: string): void {
		this.looked = state;
		this.overdue = false;
	}
	/** The layout engine, asked about `state`, gave no place to one of
	 *  its drawn boxes. */
	leftOut(state: string): void {
		this.leftOutOf = state;
	}
	/** Whether the layout engine may be asked about `state`: not when it
	 *  just left a box out of this very screen, which it would again. A
	 *  new box or another size is another state, and is asked about. */
	mayAsk(state: string): boolean {
		return state !== this.leftOutOf;
	}
}

/** The key a view's saved places are known by: its entries, as text, in
 *  the order of their ids (an undo can bring the lines of a file back in
 *  another order, and they are the same places). `drawnOpen` are the
 *  closed groups drawn open all the same (while a link is followed): what
 *  is drawn over the same saved text is then another picture, known by
 *  another key. */
export function pictureKeyOf(entries: Readonly<Record<string, LayoutEntry>>, verb: LayoutVerb, drawnOpen: Iterable<string> = []): string {
	const open = [...drawnOpen].sort();
	return `${verb}\n${Object.entries(entries).sort(([a], [b]) => (a < b ? -1 : a > b ? 1 : 0)).map(([id, e]) =>
		`${id} ${e.x} ${e.y} ${e.w ?? ''} ${e.h ?? ''} ${e.expanded ?? ''} ${e.configOpen ?? ''}`).join('\n')}${open.length > 0 ? `\nopen ${open.join(' ')}` : ''}`;
}
export function pictureKey(layout: string, verb: LayoutVerb, drawnOpen: Iterable<string> = []): string {
	return pictureKeyOf(parseLayoutCode(layout, verb), verb, drawnOpen);
}
