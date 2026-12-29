import { describe, it, expect } from 'vitest';
import { parseLayoutCode, SIMPLIFIED_LAYOUT_VERB } from '../layout';
import { ungroupLayout } from './ungroup-layout';

const nodes = [
	{ id: 'a' },
	{ id: 'g' },
	{ id: 'g.c', parentId: 'g' },
	{ id: 'g.inner', parentId: 'g' },
	{ id: 'g.inner.d', parentId: 'g.inner' },
];

describe('ungroupLayout', () => {
	it('a child of a removed group keeps its place on the canvas under its new id', () => {
		const layout = 'a @layout 0 0\ng @layout 100 50 400x300\ng.c @layout 20 30\n';
		const after = parseLayoutCode(ungroupLayout(layout, new Set(['g']), nodes, ['g']));
		expect(after.g).toBeUndefined();
		expect(after['g.c']).toBeUndefined();
		expect(after.c).toEqual({ x: 120, y: 80 });
		expect(after.a).toEqual({ x: 0, y: 0 });
	});

	it('shifts by the saved place of the group, not by where it is drawn', () => {
		// `g` is saved at (100, 50) and drawn at (100, 600). What is saved
		// for `c` comes from the saved places.
		const layout = 'g @layout 100 50\ng.c @layout 20 30\n';
		const drawn = { verb: '@layout' as const, places: new Map([['g', { x: 100, y: 600 }], ['g.c', { x: 20, y: 30 }]]) };
		expect(parseLayoutCode(ungroupLayout(layout, new Set(['g']), nodes, ['g'], drawn)).c).toEqual({ x: 120, y: 80 });
	});

	it('finding 4: the boxes of a group nobody arranged stay where they were drawn', () => {
		// Nothing of `g` is saved: the editor laid it out and drew it at
		// (300, 200), `c` at (40, 80) inside it. Dissolving `g` used to
		// leave `c` with no place at all, to be laid out again from scratch.
		const layout = 'a @layout 0 0\n';
		const drawn = { verb: '@layout' as const, places: new Map([
			['a', { x: 0, y: 0 }], ['g', { x: 300, y: 200 }], ['g.c', { x: 40, y: 80 }],
			['g.inner', { x: 40, y: 220 }], ['g.inner.d', { x: 40, y: 80 }],
		]) };
		const after = parseLayoutCode(ungroupLayout(layout, new Set(['g']), nodes, ['g'], drawn));
		expect(after.c).toEqual({ x: 340, y: 280 });
		expect(after.inner).toEqual({ x: 340, y: 420 });
		// What is inside a group that stays is not this gesture's.
		expect(after['inner.d']).toBeUndefined();
		expect(after.a).toEqual({ x: 0, y: 0 });
	});

	it('finding 4: a saved box in a group that has no saved place is shifted by where the group is drawn', () => {
		const layout = 'g.c @layout 20 30\n';
		const drawn = { verb: '@layout' as const, places: new Map([['g', { x: 300, y: 200 }], ['g.c', { x: 20, y: 30 }]]) };
		expect(parseLayoutCode(ungroupLayout(layout, new Set(['g']), nodes, ['g'], drawn)).c).toEqual({ x: 320, y: 230 });
	});

	it('the view that is not on screen has no picture: only its saved places move', () => {
		const layout = 'g @slayout 10 5\ng.c @slayout 2 3\n';
		const drawn = { verb: '@layout' as const, places: new Map([['g', { x: 300, y: 200 }], ['g.c', { x: 40, y: 80 }]]) };
		const after = ungroupLayout(layout, new Set(['g']), nodes, ['g'], drawn);
		expect(parseLayoutCode(after, SIMPLIFIED_LAYOUT_VERB).c).toEqual({ x: 12, y: 8 });
		expect(parseLayoutCode(after).c).toEqual({ x: 340, y: 280 });
	});

	it('shifts each view by that view own group place', () => {
		const layout = 'g @layout 100 50\ng.c @layout 20 30\ng @slayout 10 5\ng.c @slayout 2 3\n';
		const after = ungroupLayout(layout, new Set(['g']), nodes, ['g']);
		expect(parseLayoutCode(after).c).toEqual({ x: 120, y: 80 });
		expect(parseLayoutCode(after, SIMPLIFIED_LAYOUT_VERB).c).toEqual({ x: 12, y: 8 });
		expect(parseLayoutCode(after, SIMPLIFIED_LAYOUT_VERB).g).toBeUndefined();
	});

	it('a surviving inner group climbs out with its own children still inside it', () => {
		const layout = 'g @layout 100 50\ng.inner @layout 10 10 200x200\ng.inner.d @layout 5 5\n';
		const after = parseLayoutCode(ungroupLayout(layout, new Set(['g']), nodes, ['g']));
		expect(after.inner).toEqual({ x: 110, y: 60, w: 200, h: 200 });
		expect(after['inner.d']).toEqual({ x: 5, y: 5 });
	});

	it('two nested groups removed at once: the child falls through both', () => {
		const layout = 'g @layout 100 50\ng.inner @layout 10 10\ng.inner.d @layout 5 5\n';
		const after = parseLayoutCode(ungroupLayout(layout, new Set(['g', 'g.inner']), nodes, ['g', 'g.inner']));
		expect(after.d).toEqual({ x: 115, y: 65 });
		expect(Object.keys(after)).toEqual(['d']);
	});

	it('round 5, finding 1: a box deleted together with its group moves no box and leaves no line', () => {
		// `g.c` is deleted with `g`. A box `c` lives at the top level: the
		// move worked out for `g.c` was written over it.
		const all = [...nodes, { id: 'c' }];
		const layout = 'c @layout 0 0\ng @layout 300 200\ng.c @layout 40 80\ng.inner @layout 10 10\n';
		const drawn = { verb: '@layout' as const, places: new Map([['c', { x: 0, y: 0 }], ['g', { x: 300, y: 200 }], ['g.c', { x: 40, y: 80 }]]) };
		const after = parseLayoutCode(ungroupLayout(layout, new Set(['g']), all, ['g.c', 'g'], drawn));
		expect(after).toEqual({ c: { x: 0, y: 0 }, inner: { x: 310, y: 210 } });
	});

	it('a deleted node loses its line in both views', () => {
		const layout = 'a @layout 0 0\na @slayout 1 1\ng @layout 5 5\n';
		const after = ungroupLayout(layout, new Set(), nodes, ['a']);
		expect(parseLayoutCode(after).a).toBeUndefined();
		expect(parseLayoutCode(after, SIMPLIFIED_LAYOUT_VERB).a).toBeUndefined();
		expect(parseLayoutCode(after).g).toEqual({ x: 5, y: 5 });
	});
});
