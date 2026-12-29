import { describe, it, expect } from 'vitest';
import {
	parseLayoutCode,
	updateLayoutEntry,
	serializeLayoutMap,
	renameLayoutSubtree,
	applyLayoutOps,
	diffLayoutOps,
	expandedOf,
	expandedToWrite,
	parseViewMode,
	setViewMode,
	removeLayoutEntry,
	removeLayoutEntryEveryView,
	SIMPLIFIED_LAYOUT_VERB,
	type LayoutOp,
} from './layout';

describe('view mode header', () => {
	it('defaults to builder when no header present', () => {
		expect(parseViewMode('')).toBe('builder');
		expect(parseViewMode('a @layout 10 20')).toBe('builder');
	});

	it('reads the simplified header regardless of position', () => {
		expect(parseViewMode('@view simplified')).toBe('simplified');
		expect(parseViewMode('a @layout 10 20\n@view simplified')).toBe('simplified');
	});

	it('setViewMode adds/removes the header without touching node entries', () => {
		const code = 'a @layout 10 20\nb @layout 0 0';
		const simplified = setViewMode(code, 'simplified');
		expect(parseViewMode(simplified)).toBe('simplified');
		expect(parseLayoutCode(simplified).a).toEqual({ x: 10, y: 20 });
		expect(parseLayoutCode(simplified).b).toEqual({ x: 0, y: 0 });
		const builder = setViewMode(simplified, 'builder');
		expect(parseViewMode(builder)).toBe('builder');
		expect(builder.includes('@view')).toBe(false);
		expect(parseLayoutCode(builder).a).toEqual({ x: 10, y: 20 });
	});

	it('setViewMode is idempotent (no duplicate headers)', () => {
		const once = setViewMode('a @layout 1 2', 'simplified');
		const twice = setViewMode(once, 'simplified');
		expect(twice.split('\n').filter((l) => l.trim() === '@view simplified').length).toBe(1);
	});

	it('view mode round-trips through the layout-op pipeline (apply + diff)', () => {
		const before = 'a @layout 10 20';
		// A toggle produces a setView op via diff, which applies to set the header.
		const ops = diffLayoutOps(before, setViewMode(before, 'simplified'));
		expect(ops).toContainEqual({ op: 'setView', mode: 'simplified' });
		const after = applyLayoutOps(before, ops);
		expect(parseViewMode(after)).toBe('simplified');
		expect(parseLayoutCode(after).a).toEqual({ x: 10, y: 20 });
		// The inverse op flips it back (undo).
		const undo = diffLayoutOps(after, before);
		expect(undo).toContainEqual({ op: 'setView', mode: 'builder' });
		expect(parseViewMode(applyLayoutOps(after, undo))).toBe('builder');
	});

	it('node ops preserve the view-mode header', () => {
		const code = setViewMode('a @layout 0 0', 'simplified');
		const moved = applyLayoutOps(code, [{ op: 'setEntry', id: 'a', entry: { x: 5, y: 5 } }]);
		expect(parseViewMode(moved)).toBe('simplified');
		const removed = applyLayoutOps(code, [{ op: 'removeEntry', id: 'a' }]);
		expect(parseViewMode(removed)).toBe('simplified');
	});

	it('renameLayoutSubtree preserves the view-mode header (move must not drop simplified)', () => {
		const code = setViewMode('G @layout 0 0 400x300 expanded\nG.a @layout 5 5', 'simplified');
		const renamed = renameLayoutSubtree(code, 'G', 'R');
		expect(parseViewMode(renamed)).toBe('simplified');
		expect(parseLayoutCode(renamed)['R.a']).toEqual({ x: 5, y: 5 });
	});
});

describe('simplified-view position block (@slayout)', () => {
	it('round-trips a @slayout line under the simplified verb', () => {
		const map = parseLayoutCode('a @slayout 12 34', SIMPLIFIED_LAYOUT_VERB);
		expect(map.a).toEqual({ x: 12, y: 34 });
	});

	it('a @slayout line is INVISIBLE to the builder parse and vice versa', () => {
		// The two verbs must never cross-match, or one view would read the other's
		// positions (a node is a wide box in builder, a small square in simplified).
		expect(parseLayoutCode('a @slayout 1 2', '@layout')).toEqual({});
		expect(parseLayoutCode('a @layout 1 2', SIMPLIFIED_LAYOUT_VERB)).toEqual({});
	});

	it('both blocks coexist in one file without clobbering', () => {
		const code = 'a @layout 1 2\na @slayout 9 9';
		expect(parseLayoutCode(code, '@layout').a).toEqual({ x: 1, y: 2 });
		expect(parseLayoutCode(code, SIMPLIFIED_LAYOUT_VERB).a).toEqual({ x: 9, y: 9 });
	});

	it('diffLayoutOps tags a simplified move with the verb and emits no builder op', () => {
		const ops = diffLayoutOps('a @slayout 1 2', 'a @slayout 5 5');
		expect(ops).toContainEqual({ op: 'setEntry', id: 'a', entry: { x: 5, y: 5 }, verb: SIMPLIFIED_LAYOUT_VERB });
		expect(ops.some(o => o.op === 'setEntry' && !('verb' in o))).toBe(false);
	});

	it('applyLayoutOps routes a simplified setEntry to the @slayout line, leaving @layout untouched', () => {
		const code = 'a @layout 1 2\na @slayout 9 9';
		const next = applyLayoutOps(code, [{ op: 'setEntry', id: 'a', entry: { x: 7, y: 7 }, verb: SIMPLIFIED_LAYOUT_VERB }]);
		expect(parseLayoutCode(next, '@layout').a).toEqual({ x: 1, y: 2 }); // builder untouched
		expect(parseLayoutCode(next, SIMPLIFIED_LAYOUT_VERB).a).toEqual({ x: 7, y: 7 });
	});

	it('removeLayoutEntry on one verb leaves the other view\'s line intact', () => {
		const code = 'a @layout 1 2\na @slayout 9 9';
		const next = removeLayoutEntry(code, 'a', SIMPLIFIED_LAYOUT_VERB);
		expect(parseLayoutCode(next, '@layout').a).toEqual({ x: 1, y: 2 });
		expect(parseLayoutCode(next, SIMPLIFIED_LAYOUT_VERB).a).toBeUndefined();
	});

	it('updateLayoutEntry under @slayout preserves size/collapse on a position-only move', () => {
		// A simplified drag writes only x/y; the node's saved WxH + collapsed state
		// must survive (the merge reads the prior entry under the SAME verb).
		const code = 'G @slayout 0 0 400x300 collapsed configOpen';
		const moved = updateLayoutEntry(code, 'G', 5, 5, undefined, undefined, undefined, undefined, SIMPLIFIED_LAYOUT_VERB);
		expect(parseLayoutCode(moved, SIMPLIFIED_LAYOUT_VERB).G).toEqual({ x: 5, y: 5, w: 400, h: 300, expanded: false, configOpen: true });
	});

	it('diffLayoutOps emits one op per verb when a node moves in BOTH blocks at once', () => {
		const from = 'a @layout 1 1\na @slayout 2 2';
		const to = 'a @layout 9 9\na @slayout 8 8';
		const ops = diffLayoutOps(from, to);
		expect(ops).toContainEqual({ op: 'setEntry', id: 'a', entry: { x: 9, y: 9 } }); // builder, untagged
		expect(ops).toContainEqual({ op: 'setEntry', id: 'a', entry: { x: 8, y: 8 }, verb: SIMPLIFIED_LAYOUT_VERB });
		// applying round-trips both blocks independently
		const after = applyLayoutOps(from, ops);
		expect(parseLayoutCode(after, '@layout').a).toEqual({ x: 9, y: 9 });
		expect(parseLayoutCode(after, SIMPLIFIED_LAYOUT_VERB).a).toEqual({ x: 8, y: 8 });
	});

	it('renameLayoutSubtree re-keys BOTH blocks and drops neither, header preserved', () => {
		const code = setViewMode('G @layout 0 0 400x300 expanded\nG @slayout 1 1\nG.a @layout 5 5\nG.a @slayout 6 6', 'simplified');
		const renamed = renameLayoutSubtree(code, 'G', 'R');
		expect(parseViewMode(renamed)).toBe('simplified');
		expect(parseLayoutCode(renamed, '@layout')['R.a']).toEqual({ x: 5, y: 5 });
		expect(parseLayoutCode(renamed, SIMPLIFIED_LAYOUT_VERB)['R.a']).toEqual({ x: 6, y: 6 });
		expect(parseLayoutCode(renamed, SIMPLIFIED_LAYOUT_VERB)['R']).toEqual({ x: 1, y: 1 });
		// old keys gone in both blocks
		expect(parseLayoutCode(renamed, '@layout')['G.a']).toBeUndefined();
		expect(parseLayoutCode(renamed, SIMPLIFIED_LAYOUT_VERB)['G.a']).toBeUndefined();
	});
});

describe('layout round-trips', () => {
	it('parse <-> serialize keeps every field, including configOpen', () => {
		const code = 'a @layout 10 20\nG @layout 0 0 400x300 expanded\nL @layout 5 5 600x500 collapsed configOpen';
		const map = parseLayoutCode(code);
		expect(map.L).toEqual({ x: 5, y: 5, w: 600, h: 500, expanded: false, configOpen: true });
		expect(parseLayoutCode(serializeLayoutMap(map))).toEqual(map);
	});

	it('renameLayoutSubtree re-keys the subtree without losing configOpen', () => {
		const code = 'G @layout 0 0 400x300 expanded\nG.L @layout 5 5 600x500 expanded configOpen';
		const renamed = parseLayoutCode(renameLayoutSubtree(code, 'G', 'R'));
		expect(renamed['R.L']).toEqual({ x: 5, y: 5, w: 600, h: 500, expanded: true, configOpen: true });
	});

	it('diff + apply round-trips, configOpen changes included', () => {
		const before = 'L @layout 5 5 600x500 expanded';
		const after = updateLayoutEntry(before, 'L', 5, 5, 600, 500, true, true);
		const undo = diffLayoutOps(after, before);
		expect(undo.length).toBeGreaterThan(0);
		expect(parseLayoutCode(applyLayoutOps(after, undo))).toEqual(parseLayoutCode(before));
	});

	it('every writer ends the file with exactly one newline', () => {
		// The terminator git and editors expect; a writer once stripped
		// it and every save showed a spurious last-line diff. One seeded
		// file through each content writer that rewrites it.
		// (`serializeLayoutMap` is deliberately absent: it returns a
		// block, not file content. A no-op passthrough, e.g. a rename
		// with no matching key, returns its input untouched and is not
		// a write.)
		const seed = 'a @layout 10 20\nb @layout 30 40';
		const writers: Array<[string, (code: string) => string]> = [
			['updateLayoutEntry', (c) => updateLayoutEntry(c, 'a', 1, 2)],
			['removeLayoutEntry', (c) => removeLayoutEntry(c, 'b')],
			['removeLayoutEntryEveryView', (c) => removeLayoutEntryEveryView(c, 'b')],
			['renameLayoutSubtree', (c) => renameLayoutSubtree(c, 'a', 'z')],
			['applyLayoutOps', (c) => applyLayoutOps(c, [{ op: 'removeEntry', id: 'b' }])],
			['setViewMode', (c) => setViewMode(c, 'simplified')],
		];
		for (const [name, write] of writers) {
			const written = write(seed);
			expect(written.endsWith('\n'), `${name} must terminate`).toBe(true);
			expect(written.endsWith('\n\n'), `${name} must not stack terminators`).toBe(false);
		}
		// Repeated writes never stack terminators, and the content
		// round-trips unchanged.
		const written = updateLayoutEntry(seed, 'a', 1, 2);
		const toggled = setViewMode(setViewMode(written, 'simplified'), 'builder');
		expect(toggled.endsWith('\n')).toBe(true);
		expect(toggled.endsWith('\n\n')).toBe(false);
		expect(parseLayoutCode(toggled)).toEqual(parseLayoutCode(written));
	});
});

describe('the one layout writer (parse-modify-serialize)', () => {
	it('diff + apply round-trips a CLEARED size (undo of a resize restores no-explicit-size)', () => {
		const before = 'L @layout 5 5 600x500';
		const after = 'L @layout 5 5';
		const applied = applyLayoutOps(before, diffLayoutOps(before, after));
		expect(parseLayoutCode(applied).L).toEqual({ x: 5, y: 5 });
	});

	it('diff + apply round-trips cleared expanded and configOpen flags', () => {
		const before = 'L @layout 5 5 600x500 expanded configOpen';
		const after = 'L @layout 5 5';
		const applied = applyLayoutOps(before, diffLayoutOps(before, after));
		expect(parseLayoutCode(applied).L).toEqual({ x: 5, y: 5 });
	});

	it('a write to a duplicated key collapses it to ONE line that the reader agrees with', () => {
		// parseLayoutCode is last-wins; the writer must land its update on the
		// line the reader honors, not silently update a shadowed line.
		const code = 'a @layout 1 1\na @layout 5 5';
		const updated = updateLayoutEntry(code, 'a', 9, 9);
		expect(parseLayoutCode(updated).a).toEqual({ x: 9, y: 9 });
		expect(updated.split('\n').filter((l) => l.startsWith('a ')).length).toBe(1);
	});

	it('updates preserve unrecognized lines and the other view block', () => {
		const code = '@view simplified\n# note\na @layout 1 1\na @slayout 2 2';
		const updated = updateLayoutEntry(code, 'a', 9, 9);
		expect(updated).toContain('@view simplified');
		expect(updated).toContain('# note');
		expect(parseLayoutCode(updated, SIMPLIFIED_LAYOUT_VERB).a).toEqual({ x: 2, y: 2 });
		expect(parseLayoutCode(updated).a).toEqual({ x: 9, y: 9 });
	});

	it('renameLayoutSubtree carries unrecognized lines through', () => {
		const renamed = renameLayoutSubtree('# my note\na @layout 1 1', 'a', 'b');
		expect(renamed).toContain('# my note');
		expect(parseLayoutCode(renamed).b).toEqual({ x: 1, y: 1 });
		expect(parseLayoutCode(renamed).a).toBeUndefined();
	});

	it('removeLayoutEntryEveryView strips a dead node from BOTH view blocks', () => {
		const code = 'a @layout 1 1\nb @layout 2 2\na @slayout 3 3\nb @slayout 4 4';
		const removed = removeLayoutEntryEveryView(code, 'a');
		expect(parseLayoutCode(removed).a).toBeUndefined();
		expect(parseLayoutCode(removed, SIMPLIFIED_LAYOUT_VERB).a).toBeUndefined();
		expect(parseLayoutCode(removed).b).toEqual({ x: 2, y: 2 });
		expect(parseLayoutCode(removed, SIMPLIFIED_LAYOUT_VERB).b).toEqual({ x: 4, y: 4 });
	});
});

describe('updateLayoutEntry size invariant', () => {
	it('refuses a half-set size loudly (a size is one fact)', () => {
		expect(() => updateLayoutEntry('a @layout 0 0', 'a', 0, 0, undefined, 348)).toThrow(
			'set or cleared together',
		);
	});
});

describe('expandedOf: whether a node draws open', () => {
	it("opens an included file's own group when nothing is written", () => {
		expect(expandedOf(undefined, { anonymous: true })).toBe(true);
	});

	it('leaves every named group closed, nested or in the entry file', () => {
		// Only an included file's top-level group can be anonymous; a nested
		// group and every group of the entry file carry a name.
		expect(expandedOf(undefined, { anonymous: false })).toBeUndefined();
		expect(expandedOf(undefined, {})).toBeUndefined();
	});

	it('keeps the written choice over the default, either way', () => {
		expect(expandedOf(false, { anonymous: true })).toBe(false);
		expect(expandedOf(true, { anonymous: true })).toBe(true);
		expect(expandedOf(true, {})).toBe(true);
		expect(expandedOf(false, {})).toBe(false);
	});
});

describe('expandedToWrite: what the layout entry keeps', () => {
	it("clears the flag when an included file's group is drawn open by default", () => {
		expect(expandedToWrite(true, { anonymous: true })).toBeNull();
	});

	it('writes a choice that differs from the default', () => {
		expect(expandedToWrite(false, { anonymous: true })).toBe(false);
		expect(expandedToWrite(true, {})).toBe(true);
		expect(expandedToWrite(false, {})).toBe(false);
	});

	it('leaves a never-toggled node alone', () => {
		expect(expandedToWrite(undefined, {})).toBeUndefined();
	});

	it('round-trips: a cleared default reads back open, a written choice reads back as itself', () => {
		const written = updateLayoutEntry('g @layout 0 0 collapsed', 'g', 0, 0, undefined, undefined, expandedToWrite(true, { anonymous: true }));
		const entry = parseLayoutCode(written).g;
		expect(entry.expanded).toBeUndefined();
		expect(expandedOf(entry.expanded, { anonymous: true })).toBe(true);
	});
});

describe('applyLayoutOps on a large batch', () => {
	const many = 300;
	const layout = Array.from({ length: many }, (_, i) => `n${i} @layout ${i * 10} ${i * 7} 200x100 expanded`).join('\n')
		+ '\n@view simplified\n'
		+ Array.from({ length: many }, (_, i) => `n${i} @slayout ${i} ${i}`).join('\n') + '\n';
	const ops: LayoutOp[] = [];
	for (let i = 0; i < many; i++) {
		ops.push({ op: 'setEntry', id: `n${i}`, entry: { x: i * 3, y: i * 5 } });
		if (i % 7 === 0) ops.push({ op: 'removeEntry', id: `n${i}`, verb: SIMPLIFIED_LAYOUT_VERB });
		if (i % 50 === 0) ops.push({ op: 'setView', mode: i % 100 === 0 ? 'builder' : 'simplified' });
		if (i % 11 === 0) ops.push({ op: 'setEntry', id: `new${i}`, entry: { x: 1, y: 2, w: 30, h: 40, configOpen: true }, verb: SIMPLIFIED_LAYOUT_VERB });
	}
	const oneAtATime = (code: string): string => ops.reduce((c, op) => applyLayoutOps(c, [op]), code);

	it('gives the text that applying the ops one at a time gives', () => {
		expect(applyLayoutOps(layout, ops)).toBe(oneAtATime(layout));
	});

	it('finding 6: parses the text once for a run of ops, not once per op', () => {
		// 300 placements in a row, the batch an arranged view carried: one
		// parse around 300 map writes. Compared against the same ops applied
		// one at a time on the same machine, so no clock is assumed.
		const run: LayoutOp[] = Array.from({ length: many }, (_, i) => ({ op: 'setEntry', id: `n${i}`, entry: { x: i, y: i } }));
		const time = (fn: () => void): number => {
			fn();
			const start = performance.now();
			for (let i = 0; i < 5; i++) fn();
			return (performance.now() - start) / 5;
		};
		const batched = time(() => applyLayoutOps(layout, run));
		const single = time(() => run.reduce((c, op) => applyLayoutOps(c, [op]), layout));
		console.log(`[applyLayoutOps cost, 300 ops on 300 nodes] one pass: ${batched.toFixed(2)} ms; one parse per op: ${single.toFixed(2)} ms`);
		expect(batched * 10).toBeLessThan(single);
	});

	it('refuses half a size, as the single write does', () => {
		expect(() => applyLayoutOps('', [{ op: 'setEntry', id: 'a', entry: { x: 0, y: 0, w: 10 } }])).toThrow(/set or cleared together/);
	});
});
