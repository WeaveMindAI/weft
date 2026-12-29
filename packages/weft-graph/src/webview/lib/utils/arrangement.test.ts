import { describe, expect, it } from 'vitest';
import { anyOverlap, arrange, pictureWithChrome, sameArrangement, type ArrangeBox, type Arranged, type ArrangeOptions } from './arrangement';

const OPTS: ArrangeOptions = {
	gap: 30,
	margin: { right: 40, bottom: 40 },
	first: { root: { x: 0, y: 0 }, inside: { x: 40, y: 80 } },
};
const box = (id: string, x: number, y: number, w: number, h: number, more: Partial<ArrangeBox> = {}): ArrangeBox =>
	({ id, x, y, w, h, ...more });
const at = (out: Map<string, Arranged>, id: string): [number, number] => [out.get(id)!.x, out.get(id)!.y];

/// Every box that sticks out of its container on the right or the bottom.
function faults(boxes: ArrangeBox[], out: Map<string, Arranged>): string[] {
	const found: string[] = [];
	for (const b of boxes) {
		if (b.parent === undefined) continue;
		const inner = out.get(b.id)!;
		const outer = out.get(b.parent)!;
		if (inner.x + inner.w > outer.w || inner.y + inner.h > outer.h) found.push(`${b.id} sticks out of ${b.parent}`);
	}
	return found;
}

/// A small deterministic generator, so a failing case can be run again.
function rng(seed: number): () => number {
	let s = seed >>> 0;
	return () => {
		s = (s + 0x6d2b79f5) >>> 0;
		let t = s;
		t = Math.imul(t ^ (t >>> 15), t | 1);
		t ^= t + Math.imul(t ^ (t >>> 7), t | 61);
		return ((t ^ (t >>> 14)) >>> 0) / 4294967296;
	};
}
/// Random boxes, crowded on purpose, in containers up to three deep. Some
/// have no place, some are annotations.
function randomBoxes(seed: number): ArrangeBox[] {
	const rand = rng(seed);
	const int = (n: number): number => Math.floor(rand() * n);
	const boxes: ArrangeBox[] = [];
	const open: Array<{ id: string; depth: number }> = [];
	const count = 2 + int(40);
	for (let i = 0; i < count; i++) {
		const inside = open.length > 0 && rand() < 0.6 ? open[int(open.length)] : undefined;
		const isOpen = rand() < 0.2 && (inside?.depth ?? 0) < 3;
		const placed = rand() < 0.85;
		const b: ArrangeBox = {
			id: `n${i}`,
			...(inside ? { parent: inside.id } : {}),
			...(placed ? { x: int(600) - (inside ? 0 : 100), y: int(600) - (inside ? 0 : 100) } : {}),
			w: 20 + int(300),
			h: 20 + int(300),
			...(isOpen ? { open: true, top: rand() < 0.5 ? 60 + int(100) : 0 } : {}),
			...(!isOpen && rand() < 0.05 ? { free: true } : {}),
		};
		boxes.push(b);
		if (isOpen) open.push({ id: b.id, depth: (inside?.depth ?? 0) + 1 });
	}
	return boxes;
}

describe('arrange: a box is drawn where it was given', () => {
	it('draws every box at its place', () => {
		const boxes = [box('a', 0, 0, 200, 100), box('b', 300, 0, 200, 100), box('c', 0, 200, 200, 100)];
		const out = arrange(boxes, OPTS);
		for (const b of boxes) expect(out.get(b.id)).toEqual({ x: b.x, y: b.y, w: b.w, h: b.h });
	});

	it('moves no box because of another: a box that grew over its neighbour leaves it where it is', () => {
		// `a` was 100 tall and is 250 now (a preview arrived). `b` sat
		// under it. Making room is a reorganisation of the whole view,
		// decided elsewhere (reorganised.ts), never a push here.
		const boxes = [box('a', 0, 0, 200, 250), box('b', 0, 150, 200, 100), box('c', 400, 150, 200, 100)];
		const out = arrange(boxes, OPTS);
		expect(at(out, 'a')).toEqual([0, 0]);
		expect(at(out, 'b')).toEqual([0, 150]);
		expect(at(out, 'c')).toEqual([400, 150]);
		expect(anyOverlap(boxes, out)).toBe(true);
	});

	it('an annotation is drawn where it was given, over anything', () => {
		const boxes = [box('note', 0, 0, 500, 500, { free: true }), box('a', 50, 50, 200, 100)];
		const out = arrange(boxes, OPTS);
		expect(at(out, 'note')).toEqual([0, 0]);
		expect(at(out, 'a')).toEqual([50, 50]);
		expect(anyOverlap(boxes, out)).toBe(false);
	});
});

describe('anyOverlap', () => {
	it('is false when the boxes of each level are clear of each other', () => {
		const boxes = [
			box('a', 0, 0, 200, 100), box('b', 300, 0, 200, 100),
			box('g', 0, 300, 400, 300, { open: true }), box('g.a', 40, 80, 100, 100, { parent: 'g' }),
		];
		expect(anyOverlap(boxes, arrange(boxes, OPTS))).toBe(false);
	});

	it('is true for two boxes of one level, at the top or inside a container', () => {
		const top = [box('a', 0, 0, 200, 100), box('b', 100, 50, 200, 100)];
		expect(anyOverlap(top, arrange(top, OPTS))).toBe(true);
		const inside = [
			box('g', 0, 0, 400, 300, { open: true }),
			box('g.a', 40, 80, 100, 100, { parent: 'g' }), box('g.b', 60, 100, 100, 100, { parent: 'g' }),
		];
		expect(anyOverlap(inside, arrange(inside, OPTS))).toBe(true);
	});

	it('does not count a box over its own container, or boxes of different levels', () => {
		const boxes = [
			box('g', 0, 0, 400, 300, { open: true }), box('g.a', 40, 80, 100, 100, { parent: 'g' }),
			box('h', 500, 0, 400, 300, { open: true }), box('h.a', 40, 80, 100, 100, { parent: 'h' }),
		];
		expect(anyOverlap(boxes, arrange(boxes, OPTS))).toBe(false);
	});
});

describe('arrange: containers', () => {
	it('an open container takes the size that holds what is inside it', () => {
		// `g.b` reaches down to 480: `g` grows to hold it with its margin.
		// `x`, which sat under `g`, stays where it is.
		const out = arrange([
			box('g', 0, 0, 300, 300, { open: true }),
			box('g.a', 40, 80, 200, 200, { parent: 'g' }),
			box('g.b', 40, 380, 200, 100, { parent: 'g' }),
			box('x', 0, 320, 200, 100),
		], OPTS);
		expect(at(out, 'g.a')).toEqual([40, 80]);
		expect(at(out, 'g.b')).toEqual([40, 380]);
		expect(out.get('g')).toEqual({ x: 0, y: 0, w: 300, h: 520 });
		expect(at(out, 'x')).toEqual([0, 320]);
	});

	it('findings 3 and 5: an open container is never drawn under its floor, whatever its saved size', () => {
		// The floor (its ports, its strip) comes in as the size given. It
		// used to live in a list of displacements that an undo or a redraw
		// of the saved places emptied, and the group came out too short.
		const out = arrange([box('g', 0, 0, 250, 380, { open: true })], OPTS);
		expect(out.get('g')).toEqual({ x: 0, y: 0, w: 250, h: 380 });
		const withChild = arrange([
			box('g', 0, 0, 250, 380, { open: true }), box('g.a', 40, 80, 100, 100, { parent: 'g' }),
		], OPTS);
		expect(withChild.get('g')!.h).toBe(380);
	});

	it('keeps the boxes inside a container below its config strip', () => {
		const out = arrange([
			box('g', 0, 0, 300, 200, { open: true, top: 150 }),
			box('g.a', 40, 80, 100, 100, { parent: 'g' }),
			box('g.b', 40, 200, 100, 100, { parent: 'g' }),
		], OPTS);
		expect(at(out, 'g.a')).toEqual([40, 150]);
		expect(at(out, 'g.b')).toEqual([40, 200]);
	});

	it('round 5, finding 5: a box saved left of its container, or above it, is drawn on its edge', () => {
		// A place can be saved negative (a group's edge pulled past the
		// box). Drawn there, the box hung out of its group.
		const out = arrange([
			box('g', 0, 0, 300, 200, { open: true }),
			box('g.a', -60, 40, 100, 50, { parent: 'g' }),
			box('g.b', 150, -30, 100, 50, { parent: 'g' }),
			box('g.note', -20, -20, 50, 50, { parent: 'g', free: true }),
			box('top', -500, -500, 100, 50),
		], OPTS);
		expect(at(out, 'g.a')).toEqual([0, 40]);
		expect(at(out, 'g.b')).toEqual([150, 0]);
		// An annotation is never moved, and the top level has no edge.
		expect(at(out, 'g.note')).toEqual([-20, -20]);
		expect(at(out, 'top')).toEqual([-500, -500]);
	});

	it('refuses a box inside something that is not an open container here', () => {
		expect(() => arrange([box('a', 0, 0, 10, 10), box('b', 0, 0, 10, 10, { parent: 'a' })], OPTS)).toThrow(/not an open container/);
		expect(() => arrange([box('b', 0, 0, 10, 10, { parent: 'gone' })], OPTS)).toThrow(/not an open container/);
	});
});

describe('arrange: a box with no place', () => {
	it('goes below the placed ones, in the order given, and moves none of them', () => {
		const out = arrange([
			box('a', 100, 0, 200, 100), box('b', 400, 50, 200, 300),
			{ id: 'new1', w: 200, h: 80 }, { id: 'new2', w: 200, h: 80 },
		], OPTS);
		expect(at(out, 'a')).toEqual([100, 0]);
		expect(at(out, 'b')).toEqual([400, 50]);
		expect(at(out, 'new1')).toEqual([100, 380]);
		expect(at(out, 'new2')).toEqual([100, 490]);
	});

	it('starts a level nobody placed anything on at its first place', () => {
		const out = arrange([
			{ id: 'a', w: 100, h: 50 },
			box('g', 500, 0, 250, 200, { open: true }),
			{ id: 'g.a', parent: 'g', w: 100, h: 50 },
		], OPTS);
		expect(at(out, 'g.a')).toEqual([40, 80]);
		expect(at(out, 'a')).toEqual([500, 230]);
	});
});

describe('pictureWithChrome', () => {
	// A container whose chrome is `strip(width)` tall: its children stay
	// below it, and it is at least that tall.
	const chromeOf = (strip: (width: number) => number) => (b: ArrangeBox, _i: number, width: number): ArrangeBox =>
		(b.open ? { ...b, h: Math.max(b.h, strip(width) + 50), top: strip(width) } : b);
	const boxes = [box('g', 0, 0, 200, 100, { open: true }), box('g.a', 40, 10, 400, 50, { parent: 'g' })];

	it('works the chrome out again at the width the container is drawn at', () => {
		// `g` is given 200 wide and drawn 480 wide (its child). A strip
		// that is shorter on a wide box is taken at the drawn width.
		const memo = pictureWithChrome(boxes, chromeOf(w => (w > 300 ? 60 : 200)), OPTS, null);
		expect(at(memo.picture, 'g.a')).toEqual([40, 60]);
		expect(memo.picture.get('g')!.w).toBe(480);
	});

	it('gives the last picture back when both passes start from the same boxes', () => {
		const strip = (w: number): number => (w > 300 ? 60 : 200);
		const memo = pictureWithChrome(boxes, chromeOf(strip), OPTS, null);
		expect(pictureWithChrome(boxes.map(b => ({ ...b })), chromeOf(strip), OPTS, memo)).toBe(memo);
	});

	it('finding 12: a chrome that changed only at the drawn width gives a new picture', () => {
		// The strip's text changed so that it is as tall as before on a
		// narrow box and taller on the wide box it is drawn in. The first
		// pass (at the box's own 200) sees the same boxes; the picture is
		// not the same.
		const memo = pictureWithChrome(boxes, chromeOf(w => (w > 300 ? 60 : 200)), OPTS, null);
		const next = pictureWithChrome(boxes, chromeOf(w => (w > 300 ? 90 : 200)), OPTS, memo);
		expect(at(next.picture, 'g.a')).toEqual([40, 90]);
	});
});

describe('pictureWithChrome: whatever the boxes', () => {
	it('round 5, finding 10: the same boxes give the same picture, with the last answer or without it', () => {
		// A chrome that gets shorter as the box gets wider, as a strip of
		// wrapped text does, so the second pass draws other widths than the
		// first. Each call is compared with a call that has no memory at
		// all: after a first answer, after its own answer, and after the
		// answer to other boxes.
		let other: ReturnType<typeof pictureWithChrome> | null = null;
		for (let seed = 1; seed <= 1500; seed++) {
			const boxes = randomBoxes(seed);
			const rand = rng(seed * 7919);
			const tall = 150 + Math.floor(rand() * 400);
			const per = 2 + Math.floor(rand() * 4);
			const chromeAt = (b: ArrangeBox, _i: number, width: number): ArrangeBox => {
				if (!b.open) return b;
				const top = Math.max(20, tall - Math.floor(width / per));
				return { ...b, h: Math.max(b.h, top + 40), top };
			};
			const fresh = pictureWithChrome(boxes, chromeAt, OPTS, null);
			const again = pictureWithChrome(boxes, chromeAt, OPTS, fresh);
			const third = pictureWithChrome(boxes, chromeAt, OPTS, again);
			const afterOther = pictureWithChrome(boxes, chromeAt, OPTS, other);
			for (const [name, got] of [['a second call', again], ['a third call', third], ['a call after other boxes', afterOther]] as const) {
				if (!sameArrangement(fresh.picture, got.picture)) throw new Error(`seed ${seed}: ${name} gave another picture`);
			}
			other = fresh;
		}
	});
});

describe('arrange: whatever the boxes', () => {
	it('draws every placed box where it was given, inside its container, and no box sticks out (2000 generated cases)', () => {
		for (let seed = 1; seed <= 2000; seed++) {
			const boxes = randomBoxes(seed);
			const out = arrange(boxes, OPTS);
			expect(out.size).toBe(boxes.length);
			const found = faults(boxes, out);
			for (const b of boxes) {
				if (b.x === undefined || b.y === undefined) continue;
				const drawn = out.get(b.id)!;
				const inside = b.parent !== undefined && !b.free;
				const top = inside ? boxes.find(p => p.id === b.parent)!.top ?? 0 : Number.NEGATIVE_INFINITY;
				const want = { x: inside ? Math.max(b.x, 0) : b.x, y: Math.max(b.y, top) };
				if (drawn.x !== want.x || drawn.y !== want.y) found.push(`${b.id} given (${b.x}, ${b.y}) is drawn at (${drawn.x}, ${drawn.y})`);
			}
			if (found.length > 0) throw new Error(`seed ${seed}: ${found.join('; ')}`);
		}
	});

	it('gives the same picture for the same boxes, in whatever order they are given', () => {
		for (let seed = 1; seed <= 300; seed++) {
			// Only boxes with a place (one without goes by the order given),
			// and none left inside a container that was dropped for it.
			let whole = randomBoxes(seed).filter(b => b.x !== undefined);
			for (;;) {
				const kept = new Set(whole.map(b => b.id));
				const next = whole.filter(b => b.parent === undefined || kept.has(b.parent));
				if (next.length === whole.length) break;
				whole = next;
			}
			const first = arrange(whole, OPTS);
			expect(sameArrangement(first, arrange(whole, OPTS))).toBe(true);
			expect(sameArrangement(first, arrange([...whole].reverse(), OPTS))).toBe(true);
		}
	});

	it('the picture, given back as places, is its own picture', () => {
		for (let seed = 1; seed <= 300; seed++) {
			const boxes = randomBoxes(seed);
			const out = arrange(boxes, OPTS);
			const again = boxes.map(b => ({ ...b, x: out.get(b.id)!.x, y: out.get(b.id)!.y }));
			if (!sameArrangement(out, arrange(again, OPTS))) throw new Error(`seed ${seed}: a picture given back as places changed`);
		}
	});
});
