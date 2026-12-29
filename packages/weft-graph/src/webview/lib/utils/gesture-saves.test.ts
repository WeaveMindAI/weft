import { describe, expect, it } from 'vitest';
import { parseLayoutCode, type LayoutEntry } from '../layout';
import { planGesture, type DrawnBox, type Gesture, type ScopeMove } from './gesture-saves';

type Boxes = Record<string, DrawnBox>;
const picture = (boxes: Boxes) => new Map(Object.entries(boxes));
const node = (x: number, y: number, w = 200, h = 100, more: Partial<DrawnBox> = {}): DrawnBox => ({ x, y, w, h, ...more });
const group = (x: number, y: number, w: number, h: number, more: Partial<DrawnBox> = {}): DrawnBox =>
	({ x, y, w, h, container: true, open: true, ...more });

interface Case {
	name: string;
	/** The picture before the gesture. */
	before: Boxes;
	/** The saved layout. */
	layout: string;
	gesture: Gesture;
	/** The whole saved layout after, so a write nobody asked for fails. */
	saved: Record<string, LayoutEntry>;
	scopeMoves?: ScopeMove[];
	blocked?: string[];
}

const cases: Case[] = [
	// ── Drag ────────────────────────────────────────────────────────────
	{
		name: 'a drag saves the place, and keeps the size and the fold the layout had',
		before: { g: group(0, 0, 500, 400) },
		layout: 'g @layout 0 0 400x300 expanded\n',
		gesture: { kind: 'move', boxes: [{ id: 'g', at: { x: 50, y: 60 } }] },
		saved: { g: { x: 50, y: 60, w: 400, h: 300, expanded: true } },
	},
	{
		name: 'a drag of several boxes saves each place, and no other box',
		before: { a: node(0, 0), b: node(300, 0), c: node(600, 0) },
		layout: 'a @layout 0 0\nb @layout 300 0\nc @layout 600 0\n',
		gesture: { kind: 'move', boxes: [{ id: 'a', at: { x: 10, y: 200 } }, { id: 'b', at: { x: 310, y: 200 } }] },
		saved: { a: { x: 10, y: 200 }, b: { x: 310, y: 200 }, c: { x: 600, y: 0 } },
	},
	{
		name: 'finding 13: a box dropped exactly on its saved place saves nothing, though it was drawn elsewhere',
		// `b` is saved under `a` and drawn lower, in a reorganised picture.
		// Dropped back on its saved place there is nothing to save; the
		// screen draws it where it was (the component redraws after every
		// drag).
		before: { a: node(0, 0, 200, 250), b: node(0, 280) },
		layout: 'a @layout 0 0\nb @layout 0 150\n',
		gesture: { kind: 'move', boxes: [{ id: 'b', at: { x: 0, y: 150 } }] },
		saved: { a: { x: 0, y: 0 }, b: { x: 0, y: 150 } },
	},
	{
		name: 'a box dragged along with its container is not placed: it moved with it',
		before: { g: group(0, 0, 400, 300), 'g.a': node(40, 80, 200, 100, { parent: 'g' }) },
		layout: 'g @layout 0 0\ng.a @layout 40 80\n',
		gesture: { kind: 'move', boxes: [{ id: 'g', at: { x: 700, y: 0 } }, { id: 'g.a', at: { x: 40, y: 95 } }] },
		saved: { g: { x: 700, y: 0 }, 'g.a': { x: 40, y: 80 } },
	},
	// ── Into and out of a group ─────────────────────────────────────────
	{
		name: 'finding 2: a box whose centre lands in an open group goes into it, at its place counted from the group',
		// The centre is worked out from the size the picture had for the
		// box. A live node just rebuilt has no measured size; a guess of
		// its width put the centre of this 400 px box outside the group.
		before: { g: group(500, 0, 400, 300), a: node(0, 0, 400, 100) },
		layout: 'g @layout 500 0 400x300 expanded\na @layout 0 0\n',
		gesture: { kind: 'move', boxes: [{ id: 'a', at: { x: 320, y: 50 } }] },
		scopeMoves: [{ id: 'a', into: 'g' }],
		saved: { g: { x: 500, y: 0, w: 400, h: 300, expanded: true }, 'g.a': { x: -180, y: 50 } },
	},
	{
		name: 'finding 2: a box whose centre stays outside is only placed',
		before: { g: group(500, 0, 400, 300), a: node(0, 0, 400, 100) },
		layout: 'g @layout 500 0 400x300 expanded\na @layout 0 0\n',
		gesture: { kind: 'move', boxes: [{ id: 'a', at: { x: 280, y: 50 } }] },
		saved: { g: { x: 500, y: 0, w: 400, h: 300, expanded: true }, a: { x: 280, y: 50 } },
	},
	{
		name: 'the group is taken at the size it is drawn at, which can be more than its saved size',
		// Saved 400 wide, drawn 700 wide to hold a child. The box is dropped
		// on the part that is only there on screen.
		before: { g: group(500, 0, 700, 300), a: node(0, 0) },
		layout: 'g @layout 500 0 400x300 expanded\na @layout 0 0\n',
		gesture: { kind: 'move', boxes: [{ id: 'a', at: { x: 950, y: 50 } }] },
		scopeMoves: [{ id: 'a', into: 'g' }],
		saved: { g: { x: 500, y: 0, w: 400, h: 300, expanded: true }, 'g.a': { x: 450, y: 50 } },
	},
	{
		name: 'a box dragged out of its group goes to the top level, at its place on the canvas',
		before: { g: group(500, 100, 400, 300), 'g.a': node(40, 80, 200, 100, { parent: 'g' }) },
		layout: 'g @layout 500 100\ng.a @layout 40 80 300x200\n',
		gesture: { kind: 'move', boxes: [{ id: 'g.a', at: { x: -400, y: 80 } }] },
		scopeMoves: [{ id: 'g.a', into: undefined }],
		saved: { g: { x: 500, y: 100 }, a: { x: 100, y: 180, w: 300, h: 200 } },
	},
	{
		name: 'the deepest open group under the centre wins, and a closed group takes nothing',
		before: {
			g: group(0, 0, 800, 600),
			'g.inner': group(100, 100, 300, 300, { parent: 'g' }),
			shut: { x: 1000, y: 0, w: 200, h: 80, container: true },
			a: node(1000, 400),
			b: node(1000, 600),
		},
		layout: '',
		gesture: { kind: 'move', boxes: [{ id: 'a', at: { x: 150, y: 150 } }, { id: 'b', at: { x: 1000, y: 0 } }] },
		scopeMoves: [{ id: 'a', into: 'g.inner' }],
		saved: { 'g.inner.a': { x: 50, y: 50 }, b: { x: 1000, y: 0 } },
	},
	{
		name: 'a group is never dropped into itself or into a group inside it',
		before: { g: group(0, 0, 800, 600), 'g.inner': group(300, 200, 300, 300, { parent: 'g' }) },
		layout: 'g @layout 0 0\n',
		gesture: { kind: 'move', boxes: [{ id: 'g', at: { x: 20, y: 20 } }] },
		saved: { g: { x: 20, y: 20 } },
	},
	{
		name: 'a dragged open group takes in the top-level boxes it now covers, except one still wired there',
		before: { g: group(0, 0, 400, 300), n: node(600, 100, 100, 50), w: node(700, 200, 100, 50), far: node(2000, 0) },
		layout: 'g @layout 0 0\nn @layout 600 100\nw @layout 700 200\nfar @layout 2000 0\n',
		gesture: { kind: 'move', boxes: [{ id: 'g', at: { x: 500, y: 0 } }], wired: new Set(['w']) },
		scopeMoves: [{ id: 'n', into: 'g' }],
		blocked: ['w'],
		saved: { g: { x: 500, y: 0 }, 'g.n': { x: 100, y: 100 }, w: { x: 700, y: 200 }, far: { x: 2000, y: 0 } },
	},
	{
		name: 'a box dropped into a group that itself goes into another moves first, while the group still has its id',
		// `a` and `g` are dragged together onto `h`: `a` lands in `g`, `g` in `h`.
		before: { h: group(1000, 0, 900, 700), g: group(0, 0, 400, 300), a: node(0, 500, 100, 50) },
		layout: 'h @layout 1000 0\ng @layout 0 0\na @layout 0 500\n',
		gesture: { kind: 'move', boxes: [{ id: 'g', at: { x: 1100, y: 100 } }, { id: 'a', at: { x: 1200, y: 200 } }] },
		scopeMoves: [{ id: 'a', into: 'g' }, { id: 'g', into: 'h' }],
		saved: { h: { x: 1000, y: 0 }, 'h.g': { x: 100, y: 100 }, 'h.g.a': { x: 100, y: 100 } },
	},
	{
		name: 'round 5, finding 2: a box that is not in the picture is not placed, whatever the drag reports for it',
		// Ctrl+A selects what is inside a closed group too, and the drag
		// reports those boxes with the others. Nobody saw them move.
		before: { a: node(0, 0), shut: { x: 300, y: 0, w: 200, h: 80, container: true } },
		layout: 'a @layout 0 0\nshut @layout 300 0\nshut.in @layout 40 80\n',
		gesture: { kind: 'move', boxes: [
			{ id: 'a', at: { x: 0, y: 500 } }, { id: 'shut', at: { x: 300, y: 500 } },
			{ id: 'shut.in', at: { x: 40, y: 580 } }, { id: 'shut.new', at: { x: 9, y: 9 } },
		] },
		saved: { a: { x: 0, y: 500 }, shut: { x: 300, y: 500 }, 'shut.in': { x: 40, y: 80 } },
	},
	{
		name: 'round 5, finding 6: a box let go where it was drawn saves nothing, and so does not save where it was drawn',
		// `b` is saved under `a` and drawn lower, in a reorganised picture.
		// A press and release on it reports where it is drawn.
		before: { a: node(0, 0, 200, 250), b: node(0, 280), n: node(600, 0) },
		layout: 'a @layout 0 0\nb @layout 0 150\n',
		gesture: { kind: 'move', boxes: [{ id: 'b', at: { x: 0, y: 280.2 } }, { id: 'n', at: { x: 600, y: 0 } }] },
		saved: { a: { x: 0, y: 0 }, b: { x: 0, y: 150 } },
	},
	{
		name: 'a group dragged into another with a box it takes in: the box goes in first, then both are named under the outer one',
		before: { h: group(1000, 0, 900, 700), g: group(0, 0, 400, 300), a: node(0, 500, 100, 50) },
		layout: '',
		gesture: { kind: 'move', boxes: [{ id: 'g', at: { x: 1100, y: 100 } }, { id: 'a', at: { x: 1200, y: 200 } }] },
		scopeMoves: [{ id: 'a', into: 'g' }, { id: 'g', into: 'h' }],
		saved: { 'h.g': { x: 100, y: 100 }, 'h.g.a': { x: 100, y: 100 } },
	},
	// ── Resize ──────────────────────────────────────────────────────────
	{
		name: 'round 5, finding 6: a resize handle pressed and let go saves nothing',
		// The node sizes itself (320 by 240.6 on screen, 241 in the
		// picture). Saving what the handle reports would fix its height.
		before: { a: node(100, 100, 320, 241) },
		layout: 'a @layout 100 100\n',
		gesture: { kind: 'resize', id: 'a', at: { x: 100, y: 100 }, size: { w: 320, h: 240.6 } },
		saved: { a: { x: 100, y: 100 } },
	},
	{
		name: 'round 5, finding 6: the same on an open group drawn larger than its saved size',
		before: { g: group(0, 0, 700, 500) },
		layout: 'g @layout 0 0 400x300 expanded\n',
		gesture: { kind: 'resize', id: 'g', at: { x: 0, y: 0 }, size: { w: 700, h: 500 } },
		saved: { g: { x: 0, y: 0, w: 400, h: 300, expanded: true } },
	},
	{
		name: 'round 5, finding 9: a resize of a box that is no longer drawn saves nothing',
		before: { a: node(0, 0) },
		layout: 'a @layout 0 0\n',
		gesture: { kind: 'resize', id: 'gone', at: { x: 5, y: 5 }, size: { w: 300, h: 300 } },
		saved: { a: { x: 0, y: 0 } },
	},
	{
		name: 'round 5, finding 5: a group edge pulled past a box inside it saves the box on that edge, not outside',
		// The left edge went 100 to the right, past `g.a` at 40: counted
		// from the new corner it would be at -60. It is saved at 0, where
		// it is drawn, so pulling the edge back takes it from there.
		before: { g: group(100, 100, 400, 300), 'g.a': node(40, 80, 100, 50, { parent: 'g' }), 'g.b': node(250, 20, 100, 50, { parent: 'g' }) },
		layout: 'g @layout 100 100 400x300 expanded\ng.a @layout 40 80\ng.b @layout 250 20\n',
		gesture: { kind: 'resize', id: 'g', at: { x: 200, y: 150 }, size: { w: 300, h: 250 } },
		saved: { g: { x: 200, y: 150, w: 300, h: 250, expanded: true }, 'g.a': { x: 0, y: 30 }, 'g.b': { x: 150, y: 0 } },
	},
	{
		name: 'finding 1: a resize pulled from the top or the left saves the place the handle left the box at',
		// The place comes from what the handle reports. Read from the live
		// node, it was the old one: the node had been redrawn in between.
		before: { a: node(100, 100, 200, 100) },
		layout: 'a @layout 100 100\n',
		gesture: { kind: 'resize', id: 'a', at: { x: 60, y: 80 }, size: { w: 240, h: 120 } },
		saved: { a: { x: 60, y: 80, w: 240, h: 120 } },
	},
	{
		name: 'finding 5: an annotation pulled from the top or the left saves its place too',
		before: { note: node(400, 400, 250, 120) },
		layout: 'note @layout 400 400 250x120\n',
		gesture: { kind: 'resize', id: 'note', at: { x: 300, y: 350 }, size: { w: 350, h: 170 } },
		saved: { note: { x: 300, y: 350, w: 350, h: 170 } },
	},
	{
		name: 'a resize pulled from the right or the bottom saves the size and leaves the saved place alone',
		// `a` is saved at (100, 100) and drawn at (100, 300), clear of a
		// neighbour. The handle did not move it, so where it is drawn is
		// not saved.
		before: { a: node(100, 300, 200, 100) },
		layout: 'a @layout 100 100 expanded\n',
		gesture: { kind: 'resize', id: 'a', at: { x: 100, y: 300 }, size: { w: 260, h: 140 } },
		saved: { a: { x: 100, y: 100, w: 260, h: 140, expanded: true } },
	},
	{
		name: 'finding 6: an open group pulled from the top or the left saves the boxes inside it moved back by as much',
		// The group's corner moved 40 left and 30 up under its boxes, which
		// the screen kept in place. Their places are counted from that
		// corner, so each is 40 and 30 more. `g.b` has no saved place: it
		// is taken where it was drawn. What is inside `g.in` is counted
		// from `g.in`, which did not move.
		before: {
			g: group(100, 100, 400, 300),
			'g.a': node(40, 80, 100, 50, { parent: 'g' }),
			'g.b': node(40, 200, 100, 50, { parent: 'g' }),
			'g.in': group(200, 80, 150, 150, { parent: 'g' }),
			'g.in.c': node(10, 50, 50, 50, { parent: 'g.in' }),
			out: node(900, 0),
		},
		layout: 'g @layout 100 100 400x300 expanded\ng.a @layout 40 80\ng.in @layout 200 80\ng.in.c @layout 10 50\nout @layout 900 0\n',
		gesture: { kind: 'resize', id: 'g', at: { x: 60, y: 70 }, size: { w: 440, h: 330 } },
		saved: {
			g: { x: 60, y: 70, w: 440, h: 330, expanded: true },
			'g.a': { x: 80, y: 110 },
			'g.b': { x: 80, y: 230 },
			'g.in': { x: 240, y: 110 },
			'g.in.c': { x: 10, y: 50 },
			out: { x: 900, y: 0 },
		},
	},
	{
		name: 'an open group pulled from the right or the bottom leaves the boxes inside it alone',
		before: { g: group(100, 100, 400, 300), 'g.a': node(40, 80, 100, 50, { parent: 'g' }) },
		layout: 'g @layout 100 100 400x300 expanded\ng.a @layout 40 80\n',
		gesture: { kind: 'resize', id: 'g', at: { x: 100, y: 100 }, size: { w: 500, h: 380 } },
		saved: { g: { x: 100, y: 100, w: 500, h: 380, expanded: true }, 'g.a': { x: 40, y: 80 } },
	},
	// ── Fold, strip ─────────────────────────────────────────────────────
	{
		name: 'finding 11: closing a box saves the fold, and no size',
		// Drawn 320 by 240 because of what it shows; nobody chose that.
		before: { a: node(0, 0, 320, 240) },
		layout: 'a @layout 0 0 expanded\n',
		gesture: { kind: 'fold', id: 'a', expanded: false },
		saved: { a: { x: 0, y: 0, expanded: false } },
	},
	{
		name: 'a fold keeps the saved place and size of a box drawn somewhere else',
		before: { g: { x: 100, y: 400, w: 200, h: 80, container: true } },
		layout: 'g @layout 100 50 400x300 collapsed\n',
		gesture: { kind: 'fold', id: 'g', expanded: true },
		saved: { g: { x: 100, y: 50, w: 400, h: 300, expanded: true } },
	},
	{
		name: 'round 5, finding 3: a fold on a box that has neither a saved nor a drawn place saves nothing',
		// Hidden in a closed group nobody arranged. A place made up for it
		// (the corner of its group) would mark that level as arranged.
		before: { outer: { x: 0, y: 0, w: 200, h: 80, container: true } },
		layout: 'outer @layout 0 0\n',
		gesture: { kind: 'fold', id: 'outer.in', expanded: true },
		saved: { outer: { x: 0, y: 0 } },
	},
	{
		name: 'a group asked to be as it is drawn saves nothing',
		before: { g: group(0, 500, 400, 300) },
		layout: '',
		gesture: { kind: 'fold', id: 'g', expanded: true },
		saved: {},
	},
	{
		name: 'a fold on a box the layout has no place for saves it where it was drawn',
		before: { c: node(0, 500) },
		layout: '',
		gesture: { kind: 'fold', id: 'c', expanded: true },
		saved: { c: { x: 0, y: 500, expanded: true } },
	},
	{
		name: 'a loop\'s settings strip saves that it is open, and nothing else',
		before: { loop: group(100, 400, 600, 500) },
		layout: 'loop @layout 100 50 600x500 expanded\n',
		gesture: { kind: 'strip', id: 'loop', configOpen: true },
		saved: { loop: { x: 100, y: 50, w: 600, h: 500, expanded: true, configOpen: true } },
	},
	// ── Ungroup ─────────────────────────────────────────────────────────
	{
		name: 'finding 4: the boxes of a removed group nobody arranged are saved where they were drawn',
		before: { a: node(0, 0), g: group(300, 200, 400, 300), 'g.c': node(40, 80, 200, 100, { parent: 'g' }) },
		layout: 'a @layout 0 0\n',
		gesture: { kind: 'ungroup', removed: new Set(['g']), nodes: [{ id: 'a' }, { id: 'g' }, { id: 'g.c', parentId: 'g' }], dropped: ['g'] },
		saved: { a: { x: 0, y: 0 }, c: { x: 340, y: 280 } },
	},
	{
		name: 'round 5, finding 1: a box deleted with its group climbs nowhere',
		// `g` and `g.a` are deleted together; `g.c` stays and climbs out. A
		// move for `g.a` wrote a place under `a`, which is another box.
		before: { a: node(0, 0), g: group(300, 200, 400, 300), 'g.a': node(40, 80, 200, 100, { parent: 'g' }), 'g.c': node(40, 200, 200, 100, { parent: 'g' }) },
		layout: 'a @layout 0 0\ng @layout 300 200\ng.c @layout 40 200\n',
		gesture: {
			kind: 'ungroup', removed: new Set(['g']), dropped: ['g.a', 'g'],
			nodes: [{ id: 'a' }, { id: 'g' }, { id: 'g.a', parentId: 'g' }, { id: 'g.c', parentId: 'g' }],
		},
		saved: { a: { x: 0, y: 0 }, c: { x: 340, y: 400 } },
	},
	{
		name: 'a deleted node loses its line and moves no other',
		before: { a: node(0, 0), b: node(300, 0) },
		layout: 'a @layout 0 0\nb @layout 300 0\n',
		gesture: { kind: 'ungroup', removed: new Set(), nodes: [{ id: 'a' }, { id: 'b' }], dropped: ['a'] },
		saved: { b: { x: 300, y: 0 } },
	},
];

describe('what a finished gesture saves', () => {
	it.each(cases)('$name', (c) => {
		const plan = planGesture(picture(c.before), c.gesture, '@layout');
		expect(parseLayoutCode(plan.layout(c.layout))).toEqual(c.saved);
		expect(plan.scopeMoves).toEqual(c.scopeMoves ?? []);
		expect(plan.blocked).toEqual(c.blocked ?? []);
	});

	it('gives the same change each time it is run, on whatever layout it is run on', () => {
		// The engine runs it twice: once to see what it sets, once to record it.
		const plan = planGesture(picture({ a: node(0, 0) }), { kind: 'move', boxes: [{ id: 'a', at: { x: 5, y: 6 } }] }, '@layout');
		expect(plan.layout('')).toBe(plan.layout(''));
		expect(plan.layout(plan.layout(''))).toBe(plan.layout(''));
	});

	it('saves in the view on screen and leaves the other view alone', () => {
		const plan = planGesture(picture({ a: node(0, 0) }), { kind: 'move', boxes: [{ id: 'a', at: { x: 5, y: 6 } }] }, '@slayout');
		const after = plan.layout('a @layout 1 2\n');
		expect(parseLayoutCode(after)).toEqual({ a: { x: 1, y: 2 } });
		expect(parseLayoutCode(after, '@slayout')).toEqual({ a: { x: 5, y: 6 } });
	});
});
